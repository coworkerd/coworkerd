#include "terms.h"
#include "json.h"
#include "state/number-tokens.h"
#include "support.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <kj/vector.h>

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
  require(format > 0);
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

// JsonValue stores doubles. Use the parsed field order and decoded names
// to locate only the known integer tokens in the original JSON. A value
// such as 7.0000000000000001 has already rounded to 7 in the parsed tree.
void checkIntegers(std::string_view bytes, Json object, std::initializer_list<std::string_view> fields) {
  auto entries = object.getObject();
  size_t depth = 0, index = 0;
  bool quoted = false;
  for (size_t i = 0; i < bytes.size(); ++i) {
    char c = bytes[i];
    if (quoted && c == '\\') {
      ++i;
    } else if (c == '"') {
      quoted = !quoted;
    } else if (!quoted) {
      if (c == '{' || c == '[') ++depth;
      if (c == '}' || c == ']') --depth;
      if (c != ':' || depth != 1) continue;
      require(index < entries.size());
      auto name = entries[index++].getName();
      std::string_view field(name.begin(), name.size());
      if (std::ranges::find(fields, field) == fields.end()) continue;
      auto first = bytes.find_first_not_of(" \t\r\n", i + 1);
      require(first != bytes.npos);
      auto end = bytes.find_first_not_of("0123456789", first);
      require(end > first && end != bytes.npos &&
          (bytes[first] != '0' || end == first + 1) &&
          std::string_view(" \t\r\n,}").find(bytes[end]) != bytes.npos);
    }
  }
  require(index == entries.size());
}

template <class T, class Parse>
std::optional<T> decode(std::string_view bytes, uint64_t format, std::initializer_list<std::string_view> fields,
    Parse parse) {
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), value);
    auto obj = value.asReader();
    checkObject(obj);
    checkIntegers(bytes, obj, fields);
    // The format matches the marker's token exactly, even above 2^53.
    require(format && state::exactInteger(state::NumberTokens(bytes, obj)(json::field(obj, "format"))) == format);
    return parse(obj);
  } catch (const kj::Exception&) {
    return std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}
}  // namespace

std::string encodeEnd(const EndMark& mark, uint64_t format) {
  key(TermKey{mark.shard, mark.number, TermKey::END});
  validate(mark.writer);
  const char* kind;
  switch (mark.kind) {
    case EndMark::RELEASED: kind = "released"; break;
    case EndMark::CONTINUED: kind = "continued"; break;
    case EndMark::TAKEN: kind = "taken"; break;
    default: throw std::invalid_argument("invalid end kind");
  }
  return header(format) + location(mark.shard) + "\"term\":" + std::to_string(mark.number) +
      ",\"nodeId\":" + quote(mark.writer.nodeId) + ",\"nodeEpoch\":\"" +
      std::to_string(mark.writer.nodeEpoch) + "\",\"kind\":" + quote(kind) + "}";
}

std::optional<EndMark> decodeEnd(std::string_view bytes, uint64_t format) {
  return decode<EndMark>(bytes, format, {"format", "shard", "term"}, [](Json obj) {
    auto kind = stringValue(json::field(obj, "kind"));
    require(kind == "released" || kind == "continued" || kind == "taken");
    EndMark result{shardOfRecord(obj), number(obj, "term", UINT32_MAX), member(obj),
        kind == "released" ? EndMark::RELEASED : kind == "continued" ? EndMark::CONTINUED : EndMark::TAKEN};
    key(TermKey{result.shard, result.number, TermKey::END});
    validate(result.writer);
    return result;
  });
}

EndProof endProof(const TermRecord& term, const EndMark& mark) {
  if (mark.shard != term.shard || mark.number != term.number) return EndProof::INVALID;
  bool same = mark.writer.nodeId == term.owner.nodeId;
  bool later = mark.writer.nodeEpoch > term.owner.nodeEpoch;
  if (mark.kind == EndMark::TAKEN) {
    if (term.partners.empty()) return same ? EndProof::INVALID : EndProof::RETIREMENT_REQUIRED;
    return !same || later ? EndProof::PARTNERS : EndProof::INVALID;
  }
  if (mark.kind != EndMark::RELEASED && mark.kind != EndMark::CONTINUED) return EndProof::INVALID;
  return mark.writer == term.owner || (same && later && term.partners.empty())
      ? EndProof::OWNER : EndProof::INVALID;
}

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
  return decode<TermRecord>(bytes, format, {"format", "shard", "confirmations", "acquiredAtUnixMs"}, [](Json obj) {
    TermRecord record{shardOfRecord(obj), epoch(obj, "epoch"), member(obj),
        stringValue(json::field(obj, "instance")), stringValue(json::field(obj, "nonce")),
        stringValue(json::field(obj, "reason")), number(obj, "acquiredAtUnixMs", MAX_EXACT),
        {}, 0, {}, static_cast<uint32_t>(number(obj, "confirmations", UINT32_MAX))};
    auto previous = json::field(obj, "previous");
    if (previous.isNull()) {
      for (auto field : obj.getObject()) require(field.getName() != "previous");
    } else {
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
  return decode<Start>(bytes, format, {"format"}, [](Json obj) {
    auto value = stringValue(json::field(obj, "start"));
    require(value == "open" || value == "void");
    return value == "open" ? Start::OPEN : Start::VOID;
  });
}

std::optional<Release> decodeRelease(std::string_view bytes, uint64_t format) {
  return decode<Release>(bytes, format, {"format", "shard"}, [](Json obj) {
    Release result{shardOfRecord(obj), epoch(obj, "epoch"), member(obj)};
    key(EpochKey{result.shard, result.number, EpochKey::RELEASED});
    validate(result.owner);
    return result;
  });
}

Quorum quorum(uint32_t members, std::optional<uint32_t> partners, std::optional<uint32_t> confirmations) {
  require(members > 0);
  require(!partners || *partners >= std::min(members - 1, 3u));
  auto count = std::min(members - 1, partners.value_or(3));
  auto minimum = count / 2 + count % 2;
  Quorum result{count, confirmations.value_or(minimum)};
  // Only new proposals use this policy. Decoding and recovery honor the
  // threshold recorded by the writer, even if it was lower.
  require(result.confirmations >= minimum);
  validate(result);
  return result;
}

uint32_t answersNeeded(Quorum q, uint32_t retired) {
  validate(q);
  require(retired <= q.partners);
  return std::min(q.partners - q.confirmations + 1, q.partners - retired);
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
  auto at = std::ranges::find(members, owner, &Member::nodeId);
  if (at == members.end()) return result;
  Ids seen;
  auto it = at;
  while (result.size() < count) {
    if (++it == members.end()) it = members.begin();
    if (it == at) break;
    if (it->nodeId == owner || !seen.insert(it->nodeId).second) continue;
    auto link = std::ranges::find(links, it->nodeId, &Connection::nodeId);
    if (link == links.end() || up(*link)) result.push_back(it->nodeId);
  }
  return result;
}

std::optional<Member> successor(std::span<const std::string> order, std::string_view lost,
    std::span<const Member> members) {
  auto at = std::ranges::find(order, lost);
  if (at == order.end()) return {};
  // The walk wraps once and ends at the owner itself (§6.2).
  auto it = at;
  for (;;) {
    if (++it == order.end()) it = order.begin();
    auto member = std::ranges::find(members, *it, &Member::nodeId);
    if (member != members.end()) return *member;
    if (it == at) return {};
  }
}

void PartnerView::rememberStops(const TermRecord& open) {
  // Classify before any policy check or store read that can fail.
  auto available = std::ranges::count_if(open.partners, [&](const auto& id) {
    auto link = std::ranges::find(links, id, &Connection::nodeId);
    return present(members, id) && (link == links.end() || up(*link));
  });
  using Notice = Connection::Notice;
  for (auto& link : links) {
    if (!link.announcedStop) {
      // Registration alone cannot end a required change (§6.4).
      if (link.notice != Notice::REQUIRED || link.reachable || available >= open.confirmations) {
        link.notice = Notice::FRESH;
      }
    } else if (std::ranges::find(open.partners, link.nodeId) == open.partners.end()) {
      // An OPEN may already be visible to a new partner while its
      // reply is still pending here. Wait for the winning list.
      continue;
    } else if (available >= open.confirmations) {
      link.notice = Notice::DISPENSABLE;
    } else if (link.notice == Notice::FRESH) {
      link.notice = Notice::REQUIRED;
    }
  }
}

namespace {
PartnerPlan plan(const TermRecord& term, std::span<const Member> members, std::span<const Connection> links,
    bool writesPending, uint64_t lossMs, PartnerPolicy policy,
    const std::optional<PartnerFence>& fence = {}) {
  Ids current(term.partners.begin(), term.partners.end());
  Ids retained, silent, vacated;
  if (fence) vacated.insert(fence->vacated.begin(), fence->vacated.end());
  for (auto& link : links) {
    if (link.vacated) vacated.insert(link.nodeId);
  }
  auto qualified = [&](const Connection& link) {
    return (link.newToShard && !vacated.contains(link.nodeId)) || link.unchangedMs >= lossMs;
  };
  size_t excluded = 0, unavailable = 0;
  bool decisiveStop = false;
  for (auto& id : current) {
    auto link = std::ranges::find(links, id, &Connection::nodeId);
    bool dropped = !present(members, id);
    // A brief flap preserves a held slot. A returning id cannot regain
    // a relinquished slot by disconnecting again.
    bool incumbent = !dropped && !vacated.contains(id);
    if (!dropped && (link == links.end() || up(*link))) {
      if (incumbent) retained.insert(id);
      continue;
    }
    ++unavailable;
    if (incumbent) silent.insert(id);
    // A new epoch can retire the announcement without restoring a
    // connection. The decision survives that gap before fencing (§6.4).
    if (link != links.end() && (link->announcedStop || link->notice == Connection::Notice::REQUIRED)) {
      bool alreadyRemoved = fence &&
          std::ranges::find(fence->vacated, id) != fence->vacated.end();
      decisiveStop |= !alreadyRemoved && link->notice != Connection::Notice::DISPENSABLE;
      ++excluded;
    } else if (dropped || (!up(*link) && link->unchangedMs > lossMs)) {
      // A membership drop excludes the partner whatever its connection
      // reports: an expired lease can leave the connection up.
      ++excluded;
    }
  }
  // A competing attempt cannot use an earlier pending write to
  // invent vacancies. A new stop can still break quorum during upload.
  bool replace = (decisiveStop && current.size() - unavailable < term.confirmations) ||
      (!fence && writesPending && current.size() - excluded < term.confirmations);
  PartnerPlan keep{PartnerChange::KEEP, term.partners, term.confirmations};
  if (members.empty()) return keep;
  auto count = quorum(members.size(), policy.partners).partners;

  // Reserve the existing slots first, then emit the whole list in
  // shard order. An earlier addition cannot displace a healthy partner.
  if (!replace) retained.insert(silent.begin(), silent.end());
  if (!replace && !fence && retained.size() >= count) return keep;
  size_t spare = count - std::min<size_t>(count, retained.size());
  bool returning = false;
  std::vector<std::string> selected;
  for (auto& id : choosePartners(members, term.owner.nodeId, {}, UINT32_MAX)) {
    if (retained.contains(id)) {
      selected.push_back(id);
      continue;
    }
    if (!spare) continue;
    auto link = std::ranges::find(links, id, &Connection::nodeId);
    if (link == links.end() || !up(*link) || !qualified(*link)) continue;
    // A qualified id already in the term does not itself require a
    // change. It can still take a vacancy when finishing a drain.
    if (!current.contains(id) && !link->newToShard) returning = true;
    selected.push_back(id);
    --spare;
  }
  bool grow = current.size() < quorum(members.size()).partners && selected.size() > current.size();
  if (!replace && !returning && !fence && !grow) return keep;
  // The limit was applied when filling slots. An interrupted drain can
  // retain more silent partners than a reduced limit would select.
  // Validate the confirmation policy against every id we will record.
  auto q = quorum(selected.size() + 1, selected.size(), policy.confirmations);
  auto action = PartnerChange::RESUME;
  if (replace) action = PartnerChange::REPLACE;
  else if (returning) action = PartnerChange::READMIT;
  else if (grow) action = PartnerChange::GROW;
  return {action, std::move(selected), q.confirmations};
}

bool eligible(const TermRecord& next, std::span<const Member> members) {
  Ids seen;
  for (auto& m : members) {
    validate(m);
    if (!seen.insert(m.nodeId).second) return false;
  }
  return std::ranges::find(members, next.owner) != members.end();
}

void fencePartners(TermStore& store, OwnerDrain& owner, const TermRecord& old, const PartnerPlan& accepted) {
  PartnerFence fence;
  for (auto& id : old.partners) {
    if (std::ranges::find(accepted.partners, id) == accepted.partners.end()) fence.vacated.push_back(id);
  }
  owner.beginPartnerDrain(old, fence);
  KJ_REQUIRE(owner.partnerFence(old) == fence && store.fenced(old), "missing shared partner fence");
}
}  // namespace

PartnerPlan planPartners(const TermRecord& term, const PartnerView& view, const std::optional<PartnerFence>& fence) {
  return plan(term, view.members, view.links, view.writesPending, view.membershipLossMs, view.policy, fence);
}

PartnerGrowth checkPartnerGrowth(TermStore& store, OwnerDrain& owner, const TermRecord& open,
    const PartnerView& view) {
  validate(open);
  auto recorded = static_cast<uint32_t>(open.partners.size());
  auto target = quorum(view.members.size()).partners;
  PartnerGrowth result{PartnerGrowth::FULL, recorded, target, false, {}};
  if (recorded >= target) {
    result.localOnly = !recorded && eligible(open, view.members) && !store.fenced(open);
    return result;
  }
  if (owner.draining(open)) {
    result.state = PartnerGrowth::DRAINING;
    return result;
  }
  if (!eligible(open, view.members) || store.fenced(open)) {
    result.state = PartnerGrowth::FENCED;
    return result;
  }
  result.localOnly = recorded == 0;
  result.state = PartnerGrowth::NO_INCREASE;
  try {
    auto plan = planPartners(open, view);
    if (plan.partners.size() <= recorded) return result;
    result.increase = std::move(plan);
  } catch (const std::invalid_argument&) {
    result.state = PartnerGrowth::INVALID_POLICY;
    return result;
  }

  // Do not yield to a confirmation between detecting a valid increase
  // and fencing the old term. Even an idle shard starts the drain now.
  fencePartners(store, owner, open, *result.increase);
  result.state = PartnerGrowth::DRAINING;
  result.localOnly = false;
  return result;
}

PartnerChange partnerChange(const TermRecord& term, std::span<const Member> members,
    std::span<const Connection> links, bool writesPending, uint64_t lossMs,
    std::optional<uint32_t> configuredPartners) {
  return plan(term, members, links, writesPending, lossMs, {configuredPartners, {}}).change;
}

kj::Promise<bool> PagedTermPartners::finishOne(const std::string& id, const Shard& shard,
    Term previous, Term next, const DatabaseSink& markDue) {
  std::string cursor, checkpoint;
  size_t distance = 0, interval = 1;
  for (;;) {
    auto page = co_await finishPage(id, shard, previous, next, cursor);
    if (!page || page->nodeId != id || page->shard != shard || page->term != previous) co_return false;
    // Brent's cycle detector needs one saved continuation regardless of
    // page count. Never hold a second page while writing the first.
    if (!page->next.empty() && (page->next == cursor || page->next == checkpoint)) co_return false;
    for (auto& db : page->databases) {
      if (db.object.namespaceId != shard.namespaceId || !placedOn(db.object, shard)) co_return false;
    }
    co_await markDue(shard, next, std::move(page->databases));
    cursor = std::move(page->next);
    if (cursor.empty()) co_return true;
    if (++distance == interval) {
      checkpoint = cursor;
      distance = 0;
      interval *= 2;
    }
    co_await kj::evalLater([] {});
  }
}

kj::Promise<void> PagedTermPartners::finish(TermRecord old, TermRecord successor,
    DatabaseSink markDue, Answer answer) {
  kj::Vector<kj::Promise<void>> requests;
  for (auto& id : old.partners) {
    requests.add(finishOne(id, old.shard, {WRITE_GENERATION, old.number},
        {WRITE_GENERATION, successor.number}, markDue).then([&answer, id](bool complete) {
      answer(id, complete);
    }));
  }
  co_await kj::joinPromisesFailFast(requests.releaseAsArray());
}

namespace {
bool follows(const TermRecord& next, const TermRecord& old) {
  return next.shard == old.shard && next.previousTerm == old.number && next.previousOwner == old.owner;
}

// Only bucket evidence closes a number across membership epochs. Seeing
// term N rules out service through N-1, even if this attempt is refused.
kj::Promise<std::optional<TermRecord>> readLatest(TermStore& store, Shard shard, Takeover& result) {
  auto latest = co_await store.latest(shard);
  if (latest) {
    KJ_REQUIRE(latest->number > 0, "invalid latest term");
    result.closedThrough = std::max(result.closedThrough, latest->number - 1);
  }
  co_return latest;
}

kj::Promise<bool> released(TermStore& store, const TermRecord& term, Takeover& result) {
  auto record = co_await store.release(term.shard, term.number);
  if (!record) co_return false;
  KJ_REQUIRE(record->shard == term.shard && record->number == term.number && record->owner == term.owner,
      "release does not match its term");
  result.closedThrough = std::max(result.closedThrough, term.number);
  co_return true;
}

kj::Promise<std::optional<Takeover::Status>> claim(TermStore& store, const TermRecord& next, Takeover& result,
    std::span<const Member> members, bool retry, TermStore::CheckPartners checkPartners = {}) {
  co_await store.checkMarker();
  if (!(co_await store.active(next.shard))) co_return Takeover::NAMESPACE_GONE;
  // The earlier eligibility check may predate a slow marker check or
  // drain. No intervening await between the fresh snapshot and dispatch.
  const bool current = retry || (co_await store.membershipCurrent(next.shard, members));
  if (store.fenced(next)) co_return Takeover::SUPERSEDED;
  if (!current) co_return Takeover::INELIGIBLE;
  if (checkPartners && !checkPartners()) co_return Takeover::INELIGIBLE;
  auto created = co_await store.createTerm(next, retry ? std::nullopt : std::optional(members),
      std::move(checkPartners));
  if (created == TermStore::Creation::MATCH) result.closedThrough = next.number - 1;
  if (store.fenced(next)) co_return Takeover::SUPERSEDED;
  if (created == TermStore::Creation::STALE_MEMBERSHIP ||
      created == TermStore::Creation::STALE_PARTNERS) co_return Takeover::INELIGIBLE;
  if (created != TermStore::Creation::MATCH) co_return Takeover::SUPERSEDED;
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
    KJ_REQUIRE(winner.has_value(), "undecided VOID");
    if (winner == Start::OPEN) co_return old;
    cursor = std::move(*old);
  }
  co_return std::nullopt;
}

kj::Promise<void> recover(TermStore& store, TermPartners& partners, const TermRecord& next,
    const TermRecord& old, DatabaseSink markDue, std::optional<uint64_t> uploadedSoleTerm,
    Takeover& result) {
  result.lastOpen = old.number;
  if (co_await released(store, old, result)) co_return;
  if (old.partners.empty()) {
    if (uploadedSoleTerm == old.number && follows(next, old) &&
        old.owner.nodeId == next.owner.nodeId && old.owner.nodeEpoch < next.owner.nodeEpoch) co_return;
    result.required = 1;
    if (!(co_await store.declaredLost(old.owner.nodeId))) result.waitingFor.push_back(old.owner.nodeId);
    else if (next.owner.nodeId == old.owner.nodeId) result.status = Takeover::SUPERSEDED;
    else ++result.received;
    co_return;
  }

  const Quorum original{static_cast<uint32_t>(old.partners.size()), old.confirmations};
  result.required = answersNeeded(original);
  // A completed finish or a verified retirement resolves a pending id.
  // Only non-retired partners outside pending have a vote, in either order.
  Ids pending(old.partners.begin(), old.partners.end());
  Ids peers = pending, lookups = pending;
  auto done = kj::newPromiseAndFulfiller<void>();
  auto resolve = [&](const std::string& id, bool retired) {
    if (retired) {
      if (id == next.owner.nodeId) result.status = Takeover::SUPERSEDED;
      result.retiredPartners.insert(id);
      result.required = answersNeeded(original, static_cast<uint32_t>(result.retiredPartners.size()));
    }
    pending.erase(id);
    peers.erase(id);
    lookups.erase(id);
    result.received = original.partners - static_cast<uint32_t>(result.retiredPartners.size() + pending.size());
  };
  auto refresh = [&] {
    for (auto& id : old.partners) {
      if (store.retirementSeen(id) && !result.retiredPartners.contains(id)) resolve(id, true);
    }
  };
  auto finished = [&] {
    return result.status == Takeover::SUPERSEDED || result.received >= result.required ||
        (peers.empty() && lookups.empty());
  };
  auto report = [&](const std::string& id, bool complete, bool retirement) {
    if (complete) resolve(id, retirement);
    else (retirement ? lookups : peers).erase(id);
    // Another attempt may have invalidated one of our earlier answers.
    // Keep outstanding finish requests alive if we now need another.
    // A new live answer may also suffice after other partners retired.
    if ((finished() || (complete && !retirement)) && done.fulfiller->isWaiting()) {
      refresh();
      if (finished()) done.fulfiller->fulfill();
    }
  };
  refresh();
  if (finished()) co_return;
  kj::Vector<kj::Promise<void>> requests;
  for (auto& id : old.partners) {
    requests.add(store.declaredLost(id).then([&report, id](bool retired) {
      report(id, retired, true);
    }));
  }
  auto answer = [&](const std::string& id, bool complete) { report(id, complete, false); };
  requests.add(partners.finish(old, next, std::move(markDue), answer).then([&] {
    for (auto& id : old.partners) answer(id, false);
  }));
  co_await kj::joinPromisesFailFast(requests.releaseAsArray()).exclusiveJoin(kj::mv(done.promise));
  if (result.status == Takeover::SUPERSEDED) co_return;
  for (auto& id : old.partners) if (pending.contains(id)) result.waitingFor.push_back(id);
}

// A delayed OPEN can land after deletion. It conveys no authority unless
// this is still the live, unreleased highest term. A local drain can race
// even the last store read, so the synchronous fence is checked last.
kj::Promise<Takeover> finishClaim(TermStore& store, const TermRecord& next, Takeover result,
    std::optional<Start> existing, const TermRecord* previous = nullptr) {
  // The final active read and the adapter's locator check can each yield
  // to another attempt. Filter the original answers again before dispatch.
  auto refreshAnswers = [&] {
    if (previous && !previous->partners.empty() && result.required) {
      for (const auto& id : previous->partners) {
        if (store.retirementSeen(id)) result.retiredPartners.insert(id);
      }
      std::erase_if(result.waitingFor, [&](const auto& id) { return result.retiredPartners.contains(id); });
      auto count = static_cast<uint32_t>(previous->partners.size());
      auto retired = static_cast<uint32_t>(result.retiredPartners.size());
      result.required = answersNeeded({count, previous->confirmations}, retired);
      result.received = count - retired - static_cast<uint32_t>(result.waitingFor.size());
    }
  };
  auto checkOpen = [&] {
    refreshAnswers();
    return result.received >= result.required && !store.fenced(next);
  };
  if (!existing && checkOpen()) {
    existing = co_await store.createStart(next.shard, next.number, Start::OPEN, checkOpen);
  }
  // A simultaneous attempt can finish the same proposal during our wait.
  if (!existing && result.received < result.required) existing = co_await store.start(next.shard, next.number);
  if (existing == Start::VOID) result.closedThrough = next.number;
  if (existing == Start::VOID || (co_await readLatest(store, next.shard, result)) != next ||
      (co_await released(store, next, result))) {
    result.status = Takeover::SUPERSEDED;
  } else if (!(co_await store.active(next.shard))) {
    result.status = Takeover::NAMESPACE_GONE;
  } else if (store.fenced(next)) {
    result.status = Takeover::SUPERSEDED;
  } else {
    result.status = existing == Start::OPEN ? Takeover::OPEN : Takeover::WAITING;
  }
  if (result.status == Takeover::WAITING) refreshAnswers();
  else result.waitingFor.clear();
  co_return result;
}
}  // namespace

kj::Promise<Takeover> takeOver(TermStore& store, TermPartners& partners, TermRecord next,
    std::vector<Member> members, DatabaseSink markDue, std::optional<uint64_t> uploadedSoleTerm,
    PartnerPolicy policy) {
  validate(next);
  Takeover result{Takeover::INELIGIBLE, next.number, 0, 0, 0, {}, next.owner.nodeEpoch};
  // A local fence already revokes authority, just as it does in claim().
  if (store.fenced(next)) {
    result.status = Takeover::SUPERSEDED;
    co_return result;
  }
  if (!eligible(next, members)) co_return result;
  auto latest = co_await readLatest(store, next.shard, result);
  bool retry = latest == next;
  if (retry) {
    if (co_await released(store, next, result)) {
      result.status = Takeover::SUPERSEDED;
      co_return result;
    }
  } else {
    if (latest ? !follows(next, *latest) : next.previousTerm != 0) {
      result.status = Takeover::SUPERSEDED;
      co_return result;
    }
    if (latest) {
      if (next.owner.nodeId == latest->owner.nodeId) {
        // The release is read before the member count, so a failed read
        // stops a protected return before any term exists (§6.4). A
        // released owner back at a higher epoch is its own successor
        // only when no other member comes before it (§6.2). eligible()
        // has checked that the owner is a member and ids are distinct.
        if (next.owner.nodeEpoch <= latest->owner.nodeEpoch) co_return result;
        if ((co_await released(store, *latest, result)) && members.size() > 1) co_return result;
      } else if (present(members, latest->owner.nodeId) && !(co_await released(store, *latest, result))) {
        co_return result;
      }
    }
    // Only a fresh create uses today's policy and membership. A retry
    // must preserve the original proposal even after a membership change.
    auto q = quorum(members.size(), policy.partners, policy.confirmations);
    if (next.confirmations != q.confirmations ||
        next.partners != choosePartners(members, next.owner.nodeId, {}, q.partners)) co_return result;
  }

  if (auto failure = co_await claim(store, next, result, members, retry)) {
    result.status = *failure;
    co_return result;
  }
  // Another attempt can open the identical term between latest() and
  // our conditional create, even on an apparent first attempt.
  if (auto start = co_await store.start(next.shard, next.number)) {
    co_return co_await finishClaim(store, next, std::move(result), start);
  }
  auto old = co_await lastOpened(store, next);
  if (old) {
    co_await recover(store, partners, next, *old, std::move(markDue), uploadedSoleTerm, result);
    if (result.status == Takeover::SUPERSEDED) co_return result;
  }
  if (next.previousTerm && !(co_await store.active(next.shard))) {
    result.status = Takeover::NAMESPACE_GONE;
    result.waitingFor.clear();
    co_return result;
  }
  co_return co_await finishClaim(store, next, std::move(result), {}, old ? &*old : nullptr);
}

kj::Promise<Takeover> changePartners(TermStore& store, OwnerDrain& owner, TermRecord old, TermRecord next,
    PartnerView view) {
  validate(old);
  validate(next);
  Takeover result{Takeover::SUPERSEDED, next.number, old.number, 0, 0, {}, next.owner.nodeEpoch};
  if (!follows(next, old) || next.owner != old.owner || next.instance != old.instance ||
      !eligible(next, view.members) || store.fenced(next)) co_return result;
  auto latest = co_await readLatest(store, old.shard, result);
  if (latest != old && latest != next) co_return result;
  if ((co_await store.start(old.shard, old.number)) != Start::OPEN || (co_await released(store, old, result))) {
    co_return result;
  }

  bool retry = latest == next;
  if (retry) {
    if (co_await released(store, next, result)) co_return result;
  } else {
    // Coverage or another attempt's fence may have won during the reads.
    auto current = owner.refreshPartners(old, view);
    if (current.members != view.members) {
      // Member loss can coincide with bucket coverage before the first
      // fence. Refusing that plan leaves the old term serving.
      if (!owner.partnerFence(old) && !store.fenced(old)) result.lastOpen = 0;
      result.status = Takeover::INELIGIBLE;
      co_return result;
    }
    view = std::move(current);
    auto fence = owner.partnerFence(old);
    if (!fence && store.fenced(old)) co_return result;
    // The old term is still this owner's open, unreleased latest term.
    // A plan that no longer asks for this proposal loses nothing, but a
    // drain already begun keeps the old term fenced (§6.2).
    auto unchanged = [&] {
      result.status = fence ? Takeover::DRAINING : Takeover::UNCHANGED;
      return result;
    };
    auto expected = planPartners(old, view, fence);
    if (expected.change == PartnerChange::KEEP) {
      // A deliberate change of the confirmation policy alone also needs
      // a new term. Never copy a stale list across a membership change.
      if (!view.policy.confirmations || *view.policy.confirmations == old.confirmations) co_return unchanged();
      expected = planPartners(old, view, PartnerFence{});
      if (expected.partners != old.partners) co_return unchanged();
    }
    if (expected.partners != next.partners || expected.confirmations != next.confirmations) co_return unchanged();
    if (!fence) fencePartners(store, owner, old, expected);
    KJ_REQUIRE(store.fenced(old), "old term must remain fenced");
    co_await owner.uploadAll(old);
    if ((co_await readLatest(store, old.shard, result)) != old || (co_await released(store, old, result))) co_return result;
  }
  TermStore::CheckPartners check;
  if (!retry) {
    check = [&] {
      auto current = owner.refreshPartners(old, view);
      if (current.members != view.members) return false;
      auto fence = owner.partnerFence(old);
      if (!fence || !store.fenced(old)) return false;
      auto plan = planPartners(old, current, fence);
      return plan.partners == next.partners && plan.confirmations == next.confirmations;
    };
  }
  if (auto failure = co_await claim(store, next, result, view.members, retry, std::move(check))) {
    result.status = *failure;
    co_return result;
  }
  auto start = co_await store.start(next.shard, next.number);
  co_return co_await finishClaim(store, next, std::move(result), start);
}

}  // namespace coworkerd::data
