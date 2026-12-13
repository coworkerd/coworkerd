#include "change-list.h"

#include "json.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <kj/encoding.h>
#include <openssl/rand.h>

#include <algorithm>
#include <charconv>
#include <deque>
#include <exception>
#include <set>
#include <stdexcept>
#include <utility>

namespace coworkerd::state {
namespace {
using json::Json;

void validate(const Change& change) {
  for (auto& [tenant, revision] : change.revisions) key(ManifestKey{tenant, revision});
  for (auto& id : change.deletedNamespaces) key(NamespaceKey{id, true});
  for (auto& host : change.claimedHostnames) hostnamePrefix(host);
}

std::string array(const std::vector<std::string>& strings) {
  std::string out = "[";
  for (auto& s : strings) {
    if (out.size() > 1) out += ',';
    out += json::quote(s);
  }
  return out + ']';
}

std::string string(Json::Reader value) {
  KJ_REQUIRE(value.isString());
  auto text = value.getString();
  return {text.begin(), text.size()};
}

std::vector<std::string> strings(Json::Reader value) {
  KJ_REQUIRE(value.isArray());
  std::vector<std::string> result;
  for (auto entry : value.getArray()) result.push_back(string(entry));
  return result;
}

std::optional<ChangeKey> position(const std::string& name) {
  auto parsed = parseKey(name);
  if (parsed) {
    if (auto k = std::get_if<ChangeKey>(&*parsed)) return *k;
  }
  return std::nullopt;
}
}  // namespace

std::string encodeChange(const Change& change) {
  validate(change);
  std::string out = R"({"format":1,"revisions":{)";
  for (auto& [tenant, revision] : change.revisions) {
    if (out.back() != '{') out += ',';
    out += json::quote(tenant) + ":\"" + std::to_string(revision) + '"';
  }
  return out + R"(},"deletedNamespaces":)" + array(change.deletedNamespaces) +
      R"(,"claimedHostnames":)" + array(change.claimedHostnames) + '}';
}

std::optional<Change> decodeChange(std::string_view bytes) {
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    auto object = root.asReader();
    if (!object.isObject()) return std::nullopt;
    std::set<std::string> names;
    for (auto field : object.getObject()) {
      auto name = field.getName();
      if (!names.emplace(name.begin(), name.size()).second) return std::nullopt;
    }
    auto format = json::field(object, "format");
    auto revisions = json::field(object, "revisions");
    if (!format.isNumber() || format.getNumber() != 1 || !revisions.isObject()) return std::nullopt;
    Change result;
    for (auto item : revisions.getObject()) {
      if (!item.getValue().isString()) return std::nullopt;
      auto id = item.getName();
      auto digits = item.getValue().getString();
      uint64_t revision;
      auto parsed = std::from_chars(digits.begin(), digits.end(), revision);
      if (parsed.ec != std::errc{} || parsed.ptr != digits.end() || digits[0] == '0' ||
          !result.revisions.emplace(std::string(id.begin(), id.size()), revision).second)
        return std::nullopt;
    }
    result.deletedNamespaces = strings(json::field(object, "deletedNamespaces"));
    result.claimedHostnames = strings(json::field(object, "claimedHostnames"));
    validate(result);
    return result;
  } catch (const kj::Exception&) {
    return std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}

PagedChangeStore::PagedChangeStore(ChangeBucket& bucket, uint32_t pageSize)
    : bucket(bucket), pageSize(pageSize) {
  KJ_REQUIRE(pageSize > 0);
}

kj::Promise<bool> PagedChangeStore::createOnce(ChangeKey at, Change change) {
  return bucket.createOnce(key(at), encodeChange(change));
}

kj::Promise<std::optional<Change>> PagedChangeStore::read(ChangeKey at) {
  auto bytes = co_await bucket.read(key(at));
  if (!bytes) co_return std::nullopt;
  auto result = decodeChange(*bytes);
  KJ_REQUIRE(result.has_value(), "invalid change-list entry");
  co_return result;
}

kj::Promise<ChangeWindow> PagedChangeStore::discover() {
  ChangeWindow window;
  std::string token;
  do {
    auto page = co_await bucket.listPage(changesPrefix(), pageSize, token);
    for (auto& item : page.objects) {
      if (auto at = position(item.key)) {
        window.first.try_emplace(at->writer, at->sequence);
        window.heads[at->writer] = at->sequence;
      }
    }
    KJ_REQUIRE(page.nextToken.empty() || page.nextToken != token, "stalled change listing");
    token = std::move(page.nextToken);
  } while (!token.empty());
  co_return window;
}

kj::Promise<Cursor> PagedChangeStore::heads() {
  co_return (co_await discover()).heads;
}

kj::Promise<Cursor> PagedChangeStore::firstKept() {
  co_return (co_await discover()).first;
}

kj::Promise<void> PagedChangeStore::prune(uint64_t keepMs) {
  std::string token, retained;
  do {
    auto page = co_await bucket.listPage(changesPrefix(), pageSize, token);
    for (auto& item : page.objects) {
      auto at = position(item.key);
      if (!at || at->writer == retained) continue;
      auto now = item.pageDateUnixMs ? item.pageDateUnixMs : page.dateUnixMs;
      auto then = item.lastModifiedUnixMs;
      if (!then || now < then || now - then < keepMs) {
        retained = at->writer;
        continue;
      }
      co_await bucket.remove(item.key);
    }
    KJ_REQUIRE(page.nextToken.empty() || page.nextToken != token, "stalled change pruning");
    token = std::move(page.nextToken);
  } while (!token.empty());
}

ChangeKey newChangeWriter() {
  kj::byte bytes[8];
  KJ_REQUIRE(RAND_bytes(bytes, sizeof(bytes)) == 1, "cannot draw change writer");
  return {kj::encodeHex(bytes).cStr(), 1};
}

kj::Promise<void> appendChange(ChangeStore& store, ChangeKey at, Change change) {
  key(at);
  validate(change);
  try {
    if (co_await store.createOnce(at, change)) co_return;
  } catch (const kj::Exception&) {
    // Even a missing object on read-back cannot rule out a late create.
    // The caller keeps this exact position and content until confirmed.
  }
  auto found = co_await store.read(at);
  KJ_REQUIRE(found.has_value(), "change append unresolved");
  KJ_REQUIRE(*found == change, "change position has different content");
}

ChangeWriter::ChangeWriter(ChangeStore& store): store(store), next(newChangeWriter()) {}

kj::Promise<ChangeKey> ChangeWriter::append(Change change) {
  KJ_REQUIRE(!busy && next.sequence != 0, "writer busy or exhausted");
  validate(change);
  if (!pending) pending = std::move(change);
  else KJ_REQUIRE(*pending == change, "previous change unresolved");
  busy = true;
  KJ_DEFER(busy = false);
  co_await appendChange(store, next, *pending);
  pending.reset();
  auto written = next;
  ++next.sequence;
  co_return written;
}

kj::Promise<ChangeKey> ChangeWriter::announceClaim(std::string hostname, kj::Promise<bool> confirmed) {
  KJ_REQUIRE(co_await confirmed, "hostname claim not confirmed");
  Change change;
  change.claimedHostnames.push_back(std::move(hostname));
  co_return co_await append(std::move(change));
}

kj::Promise<Cursor> startAtHeads(ChangeStore& store) {
  return store.heads();
}

namespace {
// Record the recovery boundary *before* asking the catalog to recheck.
// A concurrent append after that boundary is still the next named read.
kj::Promise<Changes> follow(ChangeStore& store, Cursor cursor, uint32_t limit,
    bool discover, ChangeWindow& window, std::string& lastWriter,
    const std::map<std::string, Changes>& outstanding, std::set<std::string>& gaps) {
  KJ_REQUIRE(limit > 0, "empty change batch limit");
  Changes result{std::move(cursor), {}, false};
  if (discover) {
    auto fresh = co_await store.discover();
    // If an entire writer disappeared, a missing final entry leaves no
    // successor to expose the gap. Recheck on that transition as well.
    for (auto& [writer, head] : window.heads) {
      if (!fresh.heads.contains(writer)) {
        gaps.insert(writer);
        result.through.erase(writer);
      }
    }
    result.observedHeads = fresh.heads;
    window = std::move(fresh);
  }

  // A newly discovered writer's first - 1 is a read offset only. It
  // must not appear in reported progress if the batch ends before it.
  Cursor offsets = result.through;
  for (auto& [writer, first] : window.first) {
    if (outstanding.contains(writer)) continue;
    KJ_REQUIRE(first > 0);
    auto [it, added] = offsets.try_emplace(writer, first - 1);
    if (!added && it->second < first - 1) {
      gaps.insert(writer);
      auto head = window.heads.find(writer);
      if (head != window.heads.end() && head->second > it->second)
        result.through[writer] = it->second = head->second;
    }
  }

  // One read per writer per round. Rotate the starting point across
  // bounded batches so even a constantly busy first writer yields.
  std::deque<Cursor::iterator> ready;
  auto start = offsets.upper_bound(lastWriter);
  for (auto it = start; it != offsets.end(); ++it) ready.push_back(it);
  for (auto it = offsets.begin(); it != start; ++it) ready.push_back(it);
  while (!ready.empty() && result.entries.size() < limit) {
    auto it = ready.front();
    ready.pop_front();
    auto& [writer, through] = *it;
    if (through == UINT64_MAX || outstanding.contains(writer)) continue;
    ChangeKey next{writer, through + 1};
    auto change = co_await store.read(next);
    if (change) {
      if (through && !result.through.contains(writer)) gaps.insert(writer);
      result.entryKeys.push_back(next);
      result.entries.push_back(std::move(*change));
      result.through[writer] = ++through;
      lastWriter = writer;
      ready.push_back(it);
    } else if (auto head = window.heads.find(writer); head != window.heads.end() && through < head->second) {
      // An interior hole, or pruning between LIST and GET. A later
      // sequence can also overtake an append whose reply was delayed.
      gaps.insert(writer);
      result.through[writer] = head->second;
    }
  }
  result.recheckLoaded = !gaps.empty();
  co_return result;
}
}  // namespace

kj::Promise<Changes> advance(ChangeStore& store, Cursor cursor, uint32_t maxEntries) {
  ChangeWindow window;
  window.heads = cursor;
  std::string last;
  const std::map<std::string, Changes> empty;
  std::set<std::string> gaps;
  co_return co_await follow(store, std::move(cursor), maxEntries, true, window, last, empty, gaps);
}

ChangeReader::ChangeReader(ChangeStore& store, Cursor start, Refresh refresh)
    : store(store), cursor(std::move(start)), refresh(std::move(refresh)), known{{}, cursor} {}

kj::Promise<void> ChangeReader::load(std::string tenantId, Stage stage) {
  auto [it, inserted] = loading.try_emplace(tenantId);
  KJ_REQUIRE(inserted, "share the pending tenant load");
  KJ_DEFER(loading.erase(it));
  auto& load = it->second;
  for (;;) {
    load.dirty = false;
    auto before = cursor;
    auto staged = co_await stage(std::move(before));
    if (load.dirty) continue;
    KJ_REQUIRE(!staged.revision || *staged.revision >= load.floor, "stale tenant read");
    staged.publish();
    break;
  }
  if (load.done) load.done->fulfill();
}

kj::Promise<void> ChangeReader::apply(Changes part) {
  std::vector<kj::Promise<void>> waits;
  for (auto& [id, load] : loading) {
    bool affected = part.recheckLoaded;
    for (auto& change : part.entries) {
      if (auto revision = change.revisions.find(id); revision != change.revisions.end()) {
        load.floor = std::max(load.floor, revision->second);
        affected = true;
      }
      // A first read may still be computing its hostname and namespace
      // dependencies. There is no published manifest to consult yet.
      if (!change.claimedHostnames.empty() || !change.deletedNamespaces.empty()) affected = true;
    }
    if (affected) {
      load.dirty = true;
      auto pair = kj::newPromiseAndFulfiller<void>();
      load.done = kj::mv(pair.fulfiller);
      waits.push_back(kj::mv(pair.promise));
    }
  }
  if (part.recheckLoaded || !part.entries.empty()) co_await refresh(std::move(part));
  for (auto& wait : waits) co_await wait;
}

namespace {
void includeEntries(Changes& result, const Changes& part) {
  result.entries.insert(result.entries.end(), part.entries.begin(), part.entries.end());
  result.entryKeys.insert(result.entryKeys.end(), part.entryKeys.begin(), part.entryKeys.end());
}
}  // namespace

std::optional<Changes> ChangeReader::pending() const {
  if (outstanding.empty() && !recheckPending) return std::nullopt;
  Changes result{{}, {}, recheckPending};
  if (recheckHasDiscovery) result.observedHeads = known.heads;
  for (auto& [writer, part] : outstanding) {
    result.through.insert(part.through.begin(), part.through.end());
    includeEntries(result, part);
  }
  return result;
}

kj::Promise<void> ChangeReader::poll(uint32_t maxEntries, bool discover, bool recheck) {
  KJ_REQUIRE(!polling, "overlapping change polls");
  polling = true;
  KJ_DEFER(polling = false);

  // Retain newly discovered writers even if this batch filled up first.
  // Do not forget a vanished writer on a failed or cancelled GET.
  auto window = known;
  std::set<std::string> gaps, ready;
  auto batch = co_await follow(store, cursor, maxEntries, discover, window, lastWriter, outstanding, gaps);
  known = std::move(window);
  // One unacknowledged batch at most per live writer. A failed
  // writer occupies no slots in the next bounded round of new reads.
  for (size_t i = 0; i < batch.entries.size(); ++i) {
    auto& at = batch.entryKeys[i];
    auto& part = outstanding[at.writer];
    part.through[at.writer] = at.sequence;
    part.entries.push_back(std::move(batch.entries[i]));
    part.entryKeys.push_back(at);
    ready.insert(at.writer);
  }
  for (auto& writer : gaps) {
    auto& part = outstanding[writer];
    part.recheckLoaded = true;
    if (auto it = batch.through.find(writer); it != batch.through.end())
      part.through[writer] = it->second;
    ready.erase(writer);
  }
  bool idle = ready.empty();
  bool full = batch.recheckLoaded || recheck || (idle && recheckPending);
  recheckPending |= full;
  if (recheckPending && batch.observedHeads) recheckHasDiscovery = true;
  if (idle || recheck) {
    for (auto& [writer, part] : outstanding) {
      if (!part.recheckLoaded) ready.insert(writer);
    }
  }

  // Report each success immediately, even if a sibling has failed.
  // Rethrow the first failure after draining the rest.
  std::exception_ptr failure;
  for (auto& writer : ready) {
    auto& part = outstanding.at(writer);
    try {
      auto delivery = part;
      if (!recheckPending) delivery.observedHeads = batch.observedHeads;
      co_await apply(std::move(delivery));
      cursor[writer] = part.through.at(writer);
      outstanding.erase(writer);
    } catch (...) {
      if (!failure) failure = std::current_exception();
    }
  }
  if (full) {
    // Include only the positions that require a complete recheck. A
    // failed recheck keeps those boundaries, without rolling back healthy
    // writers or blocking their next independent batch.
    Changes recovery{cursor, {}, true};
    // A timer alone knows nothing about writer membership. If a failed
    // recheck had a listing, a retry uses the latest complete one. In
    // particular a reappearing writer keeps its old position, never its
    // newly observed (and possibly unread) head.
    if (recheckHasDiscovery) recovery.observedHeads = known.heads;
    for (auto& [writer, part] : outstanding) {
      if (!part.recheckLoaded) continue;
      if (recovery.observedHeads && !recovery.observedHeads->contains(writer))
        recovery.through.erase(writer);
      else if (!part.through.empty()) recovery.through[writer] = part.through.at(writer);
      includeEntries(recovery, part);
    }
    co_await apply(recovery);
    cursor = std::move(recovery.through);
    std::erase_if(outstanding, [](auto& item) { return item.second.recheckLoaded; });
    recheckPending = recheckHasDiscovery = false;
  }
  if (failure) std::rethrow_exception(failure);
}

}  // namespace coworkerd::state
