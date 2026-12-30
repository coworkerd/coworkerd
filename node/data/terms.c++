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


void require(bool ok) {
  if (!ok) throw std::invalid_argument("invalid shard term record");
}

void validate(Quorum q) {
  require(q.confirmations <= q.partners && (q.partners == 0 || q.confirmations > 0));
}

void validate(const Member& member) {
  require(nodeIdName(member.nodeId) && validMemberEpoch(member.nodeEpoch));
}

void validate(const TermRecord& term) {
  key(TermKey{term.shard, term.number, TermKey::TERM});
  validate(term.owner);
  require(!term.instance.empty() && term.instance.find('\0') == std::string::npos);
  require(term.nonce.size() == 32 && term.nonce.find_first_not_of("0123456789abcdef") == std::string::npos);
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
  return "\"term\":" + std::to_string(number) + ",\"nodeId\":" + quote(owner.nodeId) +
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

kj::Promise<void> authorizePartnerTerm(TermStore& store, TermRecord term, Member sender,
    std::string instance, std::string localId, bool notice) {
  KJ_REQUIRE(term.owner == sender &&
      term.instance == instance && std::ranges::find(term.partners, localId) != term.partners.end(),
      "unrelated partner term");
  KJ_REQUIRE(!(co_await store.declaredLost(sender.nodeId)) && !(co_await store.declaredLost(localId)) &&
      (co_await store.active(term.shard)), "unavailable partner term");
  if (!notice) {
    auto tip = co_await store.tip(term.shard);
    KJ_REQUIRE(!tip.damaged && !tip.end && tip.term == term, "superseded partner term");
  }
}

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
  return header(format) + location(mark.shard) + identity(mark.number, mark.writer) +
      ",\"kind\":" + quote(kind) + "}";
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
  auto out = header(format) + location(term.shard) + identity(term.number, term.owner);
  out += ",\"instance\":" + quote(term.instance) + ",\"nonce\":" + quote(term.nonce) + ",\"partners\":[";
  for (auto& id : term.partners) {
    if (out.back() != '[') out += ',';
    out += quote(id);
  }
  return out + "],\"confirmations\":" + std::to_string(term.confirmations) + "}";
}

std::optional<TermRecord> decodeTerm(std::string_view bytes, uint64_t format) {
  return decode<TermRecord>(bytes, format, {"format", "shard", "term", "confirmations"}, [](Json obj) {
    TermRecord record{shardOfRecord(obj), number(obj, "term", UINT32_MAX), member(obj),
        stringValue(json::field(obj, "instance")), stringValue(json::field(obj, "nonce")),
        {}, static_cast<uint32_t>(number(obj, "confirmations", UINT32_MAX))};
    auto partners = json::field(obj, "partners");
    require(partners.isArray());
    for (auto id : partners.getArray()) record.partners.push_back(stringValue(id));
    validate(record);
    return record;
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

FreshPartners freshPartners(std::span<const Member> members, std::span<const Member> leaving,
    std::string_view owner, std::optional<uint32_t> partners, std::optional<uint32_t> confirmations) {
  std::vector<Member> staying;
  for (auto& member : members) {
    if (member.nodeId == owner || !present(leaving, member.nodeId)) staying.push_back(member);
  }
  auto all = quorum(members.size(), partners, confirmations);
  if (staying.size() <= all.confirmations) {
    auto rest = quorum(staying.size(), partners, confirmations);
    return {choosePartners(staying, owner, {}, rest.partners), rest.confirmations};
  }
  auto first = choosePartners(staying, owner, {}, all.partners);
  Ids chosen(first.begin(), first.end());
  auto order = choosePartners(members, owner, {}, UINT32_MAX);
  for (auto& id : order) if (chosen.size() < all.partners) chosen.insert(id);
  std::erase_if(order, [&](auto& id) { return !chosen.contains(id); });
  return {std::move(order), all.confirmations};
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

PartnerGrowth checkPartnerGrowth(const TermStore& store, const OwnerDrain& owner, const TermRecord& open,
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

  // The open term goes on until it is the shard's turn. The change itself
  // stops confirmations, right before it uploads what is left.
  result.state = PartnerGrowth::READY;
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
    requests.add(finishOne(id, old.shard, old.number,
        successor.number, markDue).then([&answer, id](bool complete) {
      answer(id, complete);
    }));
  }
  co_await kj::joinPromisesFailFast(requests.releaseAsArray());
}

namespace {
kj::Promise<void> recover(TermStore& store, TermPartners& partners, const TermRecord& next,
    const TermRecord& old, DatabaseSink markDue, Takeover& result) {
  const Quorum original{static_cast<uint32_t>(old.partners.size()), old.confirmations};
  result.required = answersNeeded(original);
  // A completed finish or a verified retirement resolves a pending id.
  // Only non-retired partners outside pending have a vote, in either order.
  Ids pending(old.partners.begin(), old.partners.end());
  Ids peers = pending, lookups = pending;
  auto done = kj::newPromiseAndFulfiller<void>();
  auto everybody = kj::newPromiseAndFulfiller<void>();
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
    if (peers.empty() && everybody.fulfiller->isWaiting()) everybody.fulfiller->fulfill();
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
  // One that lost its power right after an answer can lack a write that a
  // slower one still has. So the others get a moment too.
  co_await kj::joinPromisesFailFast(requests.releaseAsArray()).exclusiveJoin(done.promise.then([&] {
    if (result.status == Takeover::SUPERSEDED) return kj::Promise<void>(kj::READY_NOW);
    return everybody.promise.exclusiveJoin(partners.rest());
  }));
  if (result.status == Takeover::SUPERSEDED) co_return;
  for (auto& id : old.partners) if (pending.contains(id)) result.waitingFor.push_back(id);
}

// Recount the same answers after the last asynchronous dispatch guard.
// A simultaneous retirement both invalidates a vote and changes R.
kj::Promise<Takeover> claim(TermStore& store, const TermRecord& next, Takeover result,
    std::span<const Member> members, const TermRecord* previous, bool retry,
    TermStore::CheckPartners eligible = {}) {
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
  auto ready = [&] {
    refreshAnswers();
    return result.received >= result.required && !store.fenced(next) && (!eligible || eligible());
  };
  if (!retry && !ready()) {
    result.status = result.received < result.required ? Takeover::WAITING : Takeover::INELIGIBLE;
    co_return result;
  }
  if (!co_await store.active(next.shard)) {
    result.status = Takeover::NAMESPACE_GONE;
    co_return result;
  }
  co_await store.checkMarker();
  auto created = co_await store.createTerm(next, retry ? std::nullopt : std::optional(members), ready);
  if (created == TermStore::Creation::STALE_MEMBERSHIP || created == TermStore::Creation::STALE_PARTNERS) {
    result.status = result.received < result.required ? Takeover::WAITING : Takeover::INELIGIBLE;
    co_return result;
  }
  result.status = Takeover::SUPERSEDED;
  if (created != TermStore::Creation::MATCH || store.fenced(next)) co_return result;
  result.closedThrough = next.number - 1;
  if (!co_await store.active(next.shard)) result.status = Takeover::NAMESPACE_GONE;
  else if (co_await store.confirm(next) && !store.fenced(next)) result.status = Takeover::OPEN;
  result.waitingFor.clear();
  co_return result;
}
}  // namespace

kj::Promise<Takeover> takeOver(TermStore& store, TermPartners& partners, TermRecord next,
    std::vector<Member> members, DatabaseSink markDue, std::optional<uint64_t> uploadedSoleTerm,
    PartnerPolicy policy, std::vector<Member> leaving) {
  Takeover result{Takeover::INELIGIBLE, next.number, 0, 0, 0, {}, next.owner.nodeEpoch};
  if (next.number > UINT32_MAX) co_return result;
  validate(next);
  if (store.fenced(next)) {
    result.status = Takeover::SUPERSEDED;
    co_return result;
  }
  if (!co_await store.active(next.shard)) {
    result.status = Takeover::NAMESPACE_GONE;
    co_return result;
  }
  auto tip = co_await store.tip(next.shard);
  if (tip.damaged) co_return result;
  if (tip.term) result.closedThrough = tip.term->number - !tip.end;
  if (store.dispatched(next)) {
    co_return co_await claim(store, next, std::move(result), members, nullptr, true);
  }
  if (!eligible(next, members)) co_return result;
  if (tip.term ? next.number != tip.term->number + 1 : next.number != 1) {
    result.status = Takeover::SUPERSEDED;
    co_return result;
  }
  auto fresh = freshPartners(members, leaving, next.owner.nodeId, policy.partners, policy.confirmations);
  if (next.confirmations != fresh.confirmations || next.partners != fresh.ids) co_return result;

  auto old = tip.term;
  if (!old) co_return co_await claim(store, next, std::move(result), members, nullptr, false);
  result.lastOpen = old->number;
  if (!tip.end) {
    bool same = old->owner.nodeId == next.owner.nodeId;
    if (same && next.owner.nodeEpoch <= old->owner.nodeEpoch) co_return result;
    bool sole = old->partners.empty();
    bool published = same && sole && uploadedSoleTerm == old->number;
    if (sole && !published && (same || !co_await store.declaredLost(old->owner.nodeId))) {
      result.status = Takeover::WAITING;
      result.required = 1;
      result.waitingFor.push_back(old->owner.nodeId);
      co_return result;
    }
    if (!same && present(members, old->owner.nodeId)) co_return result;
    tip = co_await store.end(*old, published ? EndMark::CONTINUED : EndMark::TAKEN, published);
    if (tip.damaged || tip.term != old || !tip.end || tip.end->writer != next.owner) co_return result;
  }
  result.closedThrough = old->number;
  if (tip.end->kind == EndMark::TAKEN && !old->partners.empty()) {
    co_await recover(store, partners, next, *old, std::move(markDue), result);
    if (result.status == Takeover::SUPERSEDED) co_return result;
  }
  co_return co_await claim(store, next, std::move(result), members, &*old, false);
}

kj::Promise<Takeover> changePartners(TermStore& store, OwnerDrain& owner, TermRecord old, TermRecord next,
    PartnerView view) {
  validate(old);
  validate(next);
  Takeover result{Takeover::SUPERSEDED, next.number, old.number, 0, 0, {}, next.owner.nodeEpoch};
  if (next.shard != old.shard || next.number != old.number + 1 || next.owner != old.owner || next.instance != old.instance ||
      !eligible(next, view.members) || store.fenced(next)) co_return result;
  auto tip = co_await store.tip(old.shard);
  if (tip.damaged || (tip.term != old && tip.term != next)) co_return result;
  bool retry = store.dispatched(next);
  const EndMark continued{old.shard, old.number, old.owner, EndMark::CONTINUED};
  if (tip.term == next) {
    if (!retry || tip.end || !owner.partnerFence(old)) co_return result;
  } else if (tip.end) {
    if (tip.end != continued || !owner.partnerFence(old)) co_return result;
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
    if (store.fenced(next)) co_return result;
    tip = co_await store.end(old, EndMark::CONTINUED, true);
    if (tip.damaged || tip.term != old || tip.end != continued) co_return result;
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
  owner.openingSuccessor();
  result.closedThrough = old.number;
  co_return co_await claim(store, next, std::move(result), view.members, nullptr, retry, std::move(check));
}

}  // namespace coworkerd::data
