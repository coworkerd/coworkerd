#include "terms.h"
#include "json.h"
#include "support.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <set>
#include <stdexcept>

namespace coworkerd::data {
namespace {
using Json = json::Json::Reader;
using json::quote;
using Ids = std::set<std::string>;

// JsonValue represents numbers as doubles. Epochs use decimal strings.
constexpr uint64_t MAX_EXACT = (uint64_t{1} << 53) - 1;

void require(bool ok) {
  if (!ok) throw std::invalid_argument("invalid shard term record");
}

void validate(Quorum q) {
  require(q.confirmations <= q.partners && (q.partners == 0 || q.confirmations > 0));
}

void validate(const Member& member) {
  require(nodeIdName(member.nodeId) && member.nodeEpoch);
}

void validate(const TermRecord& term) {
  key(EpochKey{term.shard, term.number, EpochKey::TERM});
  validate(term.owner);
  require(!term.instance.empty() && term.instance.find('\0') == std::string::npos &&
      term.reason.find('\0') == std::string::npos && term.acquiredAtUnixMs <= MAX_EXACT);
  require(term.nonce.size() == 32 && term.nonce.find_first_not_of("0123456789abcdef") == std::string::npos);
  require(term.previousTerm == term.number - 1 && term.previousOwner.has_value() == (term.previousTerm != 0));
  if (term.previousOwner) validate(*term.previousOwner);
  require(term.partners.size() <= UINT32_MAX);
  validate(Quorum{static_cast<uint32_t>(term.partners.size()), term.confirmations});
  Ids seen{term.owner.nodeId};
  for (auto& id : term.partners) require(nodeIdName(id) && seen.insert(id).second);
}

std::string header(uint64_t format) {
  require(format > 0 && format <= MAX_EXACT);
  return "{\"format\":" + std::to_string(format);
}

std::string identity(uint64_t number, const Member& owner) {
  return "\"epoch\":\"" + std::to_string(number) + "\",\"nodeId\":" + quote(owner.nodeId) +
      ",\"nodeEpoch\":\"" + std::to_string(owner.nodeEpoch) + "\"";
}

std::string location(const Shard& shard) {
  return ",\"namespaceId\":" + quote(shard.namespaceId) + ",\"shard\":" + std::to_string(shard.number) + ",";
}

uint64_t number(Json obj, const char* name, uint64_t max) {
  auto value = json::field(obj, name);
  require(value.isNumber());
  auto n = value.getNumber();
  require(n >= 0 && n <= max && n == std::floor(n));
  return static_cast<uint64_t>(n);
}

std::string stringValue(Json value) {
  require(value.isString());
  auto s = value.getString();
  return {s.begin(), s.size()};
}

uint64_t epoch(Json obj, const char* field) {
  auto text = stringValue(json::field(obj, field));
  uint64_t n;
  auto end = text.data() + text.size();
  auto parsed = std::from_chars(text.data(), end, n);
  require(parsed.ec == std::errc{} && parsed.ptr == end && text.front() != '0');
  return n;
}

Member member(Json obj) {
  return {stringValue(json::field(obj, "nodeId")), epoch(obj, "nodeEpoch")};
}

Shard shardOfRecord(Json obj) {
  return {stringValue(json::field(obj, "namespaceId")), static_cast<uint32_t>(number(obj, "shard", UINT32_MAX))};
}

void checkObject(Json obj) {
  require(obj.isObject());
  std::set<std::string_view> names;
  for (auto entry : obj.getObject()) {
    auto name = entry.getName();
    require(names.emplace(name.begin(), name.size()).second);
  }
}

template <class T, class Parse>
std::optional<T> decode(std::string_view bytes, uint64_t format, Parse parse) {
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), value);
    auto obj = value.asReader();
    checkObject(obj);
    require(format && number(obj, "format", MAX_EXACT) == format);
    return parse(obj);
  } catch (const kj::Exception&) {
    return std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}
}  // namespace

std::string encodeTerm(const TermRecord& term, uint64_t format) {
  validate(term);
  auto out = header(format) + location(term.shard) + identity(term.number, term.owner) +
      ",\"acquiredAtUnixMs\":" + std::to_string(term.acquiredAtUnixMs) + ",\"reason\":" + quote(term.reason);
  if (term.previousOwner) out += ",\"previous\":{" + identity(term.previousTerm, *term.previousOwner) + "}";
  out += ",\"instance\":" + quote(term.instance) + ",\"nonce\":" + quote(term.nonce) + ",\"partners\":[";
  for (auto& id : term.partners) {
    if (out.back() != '[') out += ',';
    out += quote(id);
  }
  return out + "],\"confirmations\":" + std::to_string(term.confirmations) + "}";
}

std::string encodeStart(Start start, uint64_t format) {
  require(start == Start::OPEN || start == Start::VOID);
  return header(format) + (start == Start::OPEN ? ",\"start\":\"open\"}" : ",\"start\":\"void\"}");
}

std::string encodeRelease(const Release& release, uint64_t format) {
  key(EpochKey{release.shard, release.number, EpochKey::RELEASED});
  validate(release.owner);
  return header(format) + location(release.shard) + identity(release.number, release.owner) + "}";
}

std::optional<TermRecord> decodeTerm(std::string_view bytes, uint64_t format) {
  return decode<TermRecord>(bytes, format, [](Json obj) {
    TermRecord record{shardOfRecord(obj), epoch(obj, "epoch"), member(obj),
        stringValue(json::field(obj, "instance")), stringValue(json::field(obj, "nonce")),
        stringValue(json::field(obj, "reason")), number(obj, "acquiredAtUnixMs", MAX_EXACT),
        {}, 0, {}, static_cast<uint32_t>(number(obj, "confirmations", UINT32_MAX))};
    auto previous = json::field(obj, "previous");
    if (!previous.isNull()) {
      checkObject(previous);
      record.previousTerm = epoch(previous, "epoch");
      record.previousOwner = member(previous);
    }
    auto partners = json::field(obj, "partners");
    require(partners.isArray());
    for (auto id : partners.getArray()) record.partners.push_back(stringValue(id));
    validate(record);
    return record;
  });
}

std::optional<Start> decodeStart(std::string_view bytes, uint64_t format) {
  return decode<Start>(bytes, format, [](Json obj) {
    auto value = stringValue(json::field(obj, "start"));
    require(value == "open" || value == "void");
    return value == "open" ? Start::OPEN : Start::VOID;
  });
}

std::optional<Release> decodeRelease(std::string_view bytes, uint64_t format) {
  return decode<Release>(bytes, format, [](Json obj) {
    Release result{shardOfRecord(obj), epoch(obj, "epoch"), member(obj)};
    key(EpochKey{result.shard, result.number, EpochKey::RELEASED});
    validate(result.owner);
    return result;
  });
}

Quorum quorum(uint32_t members, std::optional<uint32_t> partners, std::optional<uint32_t> confirmations) {
  require(members > 0);
  auto count = std::min(members - 1, partners.value_or(3));
  Quorum result{count, confirmations.value_or(count / 2 + count % 2)};
  validate(result);
  return result;
}

uint32_t answersNeeded(Quorum q) {
  validate(q);
  return q.partners ? q.partners - q.confirmations + 1 : 0;
}

namespace {
bool present(std::span<const Member> members, std::string_view id) {
  return std::ranges::find(members, id, &Member::nodeId) != members.end();
}

bool up(const Connection& link) {
  return link.reachable && !link.announcedStop;
}
}  // namespace

std::vector<std::string> choosePartners(std::span<const Member> members, std::string_view owner,
    std::span<const Connection> links, uint32_t count) {
  std::vector<std::string> result;
  Ids seen;
  for (auto& member : members) {
    if (result.size() == count) break;
    if (member.nodeId == owner || !seen.insert(member.nodeId).second) continue;
    auto link = std::ranges::find(links, member.nodeId, &Connection::nodeId);
    if (link == links.end() || up(*link)) result.push_back(member.nodeId);
  }
  return result;
}

std::optional<Member> successor(std::span<const std::string> order, std::string_view lost,
    std::span<const Member> members) {
  auto at = std::ranges::find(order, lost);
  if (at == order.end()) return {};
  auto it = at;
  for (;;) {
    if (++it == order.end()) it = order.begin();
    if (it == at) return {};
    auto member = std::ranges::find(members, *it, &Member::nodeId);
    if (member != members.end()) return *member;
  }
}

PartnerChange partnerChange(const TermRecord& term, std::span<const Member> members,
    std::span<const Connection> links, bool writesPending, uint64_t lossMs,
    std::optional<uint32_t> configuredPartners) {
  Ids current(term.partners.begin(), term.partners.end());
  size_t unavailable = 0;
  size_t expired = 0;
  bool announced = false;
  for (auto& id : current) {
    auto link = std::ranges::find(links, id, &Connection::nodeId);
    bool dropped = !present(members, id);
    if (!dropped && (link == links.end() || up(*link))) continue;
    ++unavailable;
    if (link != links.end() && link->announcedStop) announced = true;
    if (dropped || link->unchangedMs > lossMs) ++expired;
  }
  // A planned stop that breaks quorum takes effect even on an idle
  // shard. An unannounced interruption must outlast the loss interval.
  if (current.size() - unavailable < term.confirmations &&
      (announced || (writesPending && current.size() - expired < term.confirmations))) {
    return PartnerChange::REPLACE;
  }
  if (unavailable || members.empty()) return PartnerChange::KEEP;

  // A previously excluded, higher-ranked partner can displace a spare.
  // A flapping link never qualifies, even if there is a vacant slot.
  auto count = quorum(members.size(), configuredPartners).partners;
  for (auto& id : choosePartners(members, term.owner.nodeId, links, count)) {
    if (current.contains(id)) continue;
    auto link = std::ranges::find(links, id, &Connection::nodeId);
    if (link != links.end() && link->unchangedMs >= lossMs) return PartnerChange::READMIT;
  }
  return PartnerChange::KEEP;
}

kj::Promise<std::vector<std::string>> PagedTermPartners::finish(
    TermRecord old, TermRecord successor, DatabaseSink markDue) {
  std::vector<std::string> answered;
  const Term previous{WRITE_GENERATION, old.number};
  const Term next{WRITE_GENERATION, successor.number};
  for (auto& id : old.partners) {
    std::string cursor;
    for (;;) {
      auto page = co_await finishPage(id, old.shard, previous, next, cursor);
      if (!page || page->nodeId != id || page->shard != old.shard || page->term != previous) break;
      if (!page->next.empty() && page->next == cursor) break;
      for (auto& db : page->databases) {
        KJ_REQUIRE(db.object.namespaceId == old.shard.namespaceId, "wrong namespace in takeover reply");
      }
      co_await markDue(old.shard, next, std::move(page->databases));
      cursor = std::move(page->next);
      if (cursor.empty()) {
        answered.push_back(id);
        break;
      }
    }
  }
  co_return answered;
}

namespace {
bool follows(const TermRecord& next, const TermRecord& old) {
  return next.shard == old.shard && next.previousTerm == old.number && next.previousOwner == old.owner;
}

kj::Promise<std::optional<Takeover::Status>> claim(TermStore& store, const TermRecord& next) {
  co_await store.checkMarker();
  if (!(co_await store.active(next.shard))) co_return Takeover::NAMESPACE_GONE;
  if (!(co_await store.createTerm(next))) co_return Takeover::SUPERSEDED;
  if (!(co_await store.active(next.shard))) co_return Takeover::NAMESPACE_GONE;
  co_return std::nullopt;
}

// Term files never disappear while the namespace is live. A gap or a
// different predecessor is therefore a failed read, never a fresh shard.
kj::Promise<std::optional<TermRecord>> lastOpened(TermStore& store, TermRecord cursor) {
  while (cursor.previousTerm) {
    auto old = co_await store.previous(cursor.shard, cursor.number);
    KJ_REQUIRE(old.has_value() && follows(cursor, *old), "missing or inconsistent shard term");
    validate(*old);
    auto winner = co_await store.createStart(cursor.shard, old->number, Start::VOID);
    if (winner == Start::OPEN) co_return old;
    cursor = std::move(*old);
  }
  co_return std::nullopt;
}

kj::Promise<void> recover(TermStore& store, TermPartners& partners, const TermRecord& next,
    const TermRecord& old, DatabaseSink markDue, std::optional<uint64_t> uploadedSoleTerm,
    Takeover& result) {
  result.lastOpen = old.number;
  if (co_await store.released(old.shard, old.number)) co_return;
  if (old.partners.empty()) {
    // The returning sole holder can reopen its own highest term after
    // uploading. With a later term its answer must go through the bucket.
    if (uploadedSoleTerm == old.number && follows(next, old) &&
        old.owner.nodeId == next.owner.nodeId && old.owner.nodeEpoch < next.owner.nodeEpoch) co_return;
    result.required = 1;
    if (co_await store.declaredLost(old.owner.nodeId)) ++result.received;
    else result.waitingFor.push_back(old.owner.nodeId);
    co_return;
  }

  result.required = answersNeeded({static_cast<uint32_t>(old.partners.size()), old.confirmations});
  auto replies = co_await partners.finish(old, next, std::move(markDue));
  // Iterate the immutable list, never the replies. An extra id, a repeated
  // answer and a local reply followed by retirement cannot add a vote.
  for (auto& id : old.partners) {
    if (std::ranges::find(replies, id) != replies.end() || (co_await store.declaredLost(id))) {
      ++result.received;
    } else {
      result.waitingFor.push_back(id);
    }
  }
}

// A wait may have spanned namespace deletion or another takeover. Do not
// publish stale waiting status or return authority for a replaced term.
kj::Promise<Takeover> finishClaim(TermStore& store, const TermRecord& next, Takeover result) {
  if (result.received < result.required) {
    result.status = Takeover::WAITING;
  } else {
    auto winner = co_await store.createStart(next.shard, next.number, Start::OPEN);
    result.status = winner == Start::OPEN ? Takeover::OPEN : Takeover::SUPERSEDED;
  }
  if (result.status == Takeover::OPEN || result.status == Takeover::WAITING) {
    if ((co_await store.latest(next.shard)) != next) result.status = Takeover::SUPERSEDED;
  }
  if (result.status != Takeover::WAITING) result.waitingFor.clear();
  co_return result;
}
}  // namespace

kj::Promise<Takeover> takeOver(TermStore& store, TermPartners& partners, TermRecord next,
    std::vector<Member> members, DatabaseSink markDue, std::optional<uint64_t> uploadedSoleTerm) {
  validate(next);
  Takeover result{Takeover::INELIGIBLE, next.number, 0, 0, 0, {}};
  if (std::ranges::find(members, next.owner) == members.end()) co_return result;
  auto latest = co_await store.latest(next.shard);
  if (latest == next) {
    // Resume only the exact proposal. The store checks the original
    // bytes again on the conditional create, including the nonce.
    if (co_await store.released(next.shard, next.number)) co_return result;
  } else if (latest) {
    if (!follows(next, *latest)) {
      result.status = Takeover::SUPERSEDED;
      co_return result;
    }
    bool returning = next.owner.nodeId == latest->owner.nodeId && next.owner.nodeEpoch > latest->owner.nodeEpoch;
    if (!returning && present(members, latest->owner.nodeId) &&
        !(co_await store.released(next.shard, latest->number))) co_return result;
  } else if (next.previousTerm) {
    result.status = Takeover::SUPERSEDED;
    co_return result;
  }

  if (auto failure = co_await claim(store, next)) {
    result.status = *failure;
    co_return result;
  }
  if (auto old = co_await lastOpened(store, next)) {
    co_await recover(store, partners, next, *old, std::move(markDue), uploadedSoleTerm, result);
  }
  if (next.previousTerm && !(co_await store.active(next.shard))) {
    result.status = Takeover::NAMESPACE_GONE;
    result.waitingFor.clear();
    co_return result;
  }
  co_return co_await finishClaim(store, next, std::move(result));
}

kj::Promise<Takeover> changePartners(TermStore& store, OwnerDrain& owner, TermRecord old, TermRecord next) {
  validate(old);
  validate(next);
  Takeover result{Takeover::SUPERSEDED, next.number, old.number, 0, 0, {}};
  if (!follows(next, old) || next.owner != old.owner || next.instance != old.instance) co_return result;
  owner.stopConfirming(old);
  co_await owner.uploadAll(old);
  auto latest = co_await store.latest(old.shard);
  if (latest != old && latest != next) co_return result;
  if (co_await store.released(old.shard, latest->number)) co_return result;
  if (auto failure = co_await claim(store, next)) {
    result.status = *failure;
    co_return result;
  }
  co_return co_await finishClaim(store, next, std::move(result));
}

}  // namespace coworkerd::data
