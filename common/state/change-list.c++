#include "change-list.h"

#include "json.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <kj/encoding.h>
#include <openssl/rand.h>

#include <algorithm>
#include <charconv>
#include <deque>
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
  auto text = value.getString();
  return {text.begin(), text.size()};
}

std::vector<std::string> strings(Json::Reader value) {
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
    std::set<std::string> names;
    for (auto field : object.getObject()) {
      auto name = field.getName();
      if (!names.emplace(name.begin(), name.size()).second) return std::nullopt;
    }
    if (json::field(object, "format").getNumber() != 1) return std::nullopt;
    Change result;
    for (auto item : json::field(object, "revisions").getObject()) {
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
    bool discover, std::string& lastWriter) {
  KJ_REQUIRE(limit > 0, "empty change batch limit");
  Changes result{std::move(cursor), {}, false};
  ChangeWindow window;
  if (discover) window = co_await store.discover();

  // A newly discovered writer's first - 1 is a read offset only. It
  // must not appear in reported progress if the batch ends before it.
  Cursor offsets = result.through;
  for (auto& [writer, first] : window.first) {
    KJ_REQUIRE(first > 0);
    auto [it, added] = offsets.try_emplace(writer, first - 1);
    if (added) {
      if (first > 1) result.recheckLoaded = true;
    } else if (it->second < first - 1) {
      result.recheckLoaded = true;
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
    if (through == UINT64_MAX) continue;
    ChangeKey next{writer, through + 1};
    auto change = co_await store.read(next);
    if (change) {
      result.entries.push_back(std::move(*change));
      result.through[writer] = ++through;
      lastWriter = writer;
      ready.push_back(it);
    } else if (auto head = window.heads.find(writer); head != window.heads.end() && through < head->second) {
      // An interior hole, or pruning between LIST and GET. A later
      // sequence can also overtake an append whose reply was delayed.
      result.recheckLoaded = true;
      result.through[writer] = head->second;
    }
  }
  co_return result;
}
}  // namespace

kj::Promise<Changes> advance(ChangeStore& store, Cursor cursor, uint32_t maxEntries) {
  std::string last;
  co_return co_await follow(store, std::move(cursor), maxEntries, true, last);
}

ChangeReader::ChangeReader(ChangeStore& store, Cursor start, Refresh refresh)
    : store(store), cursor(std::move(start)), refresh(std::move(refresh)) {}

kj::Promise<void> ChangeReader::load(std::string tenantId, Stage stage) {
  auto [it, inserted] = loading.try_emplace(tenantId);
  KJ_REQUIRE(inserted, "share the pending tenant load");
  KJ_DEFER(loading.erase(it));
  auto& load = it->second;
  do {
    load.dirty = false;
    auto before = cursor;
    co_await stage(std::move(before));
  } while (load.dirty);
  if (load.done) load.done->fulfill();
}

kj::Promise<void> ChangeReader::poll(uint32_t maxEntries, bool discover, bool recheck) {
  KJ_REQUIRE(!polling, "overlapping change polls");
  polling = true;
  KJ_DEFER(polling = false);
  // Keep the actual batch until application succeeds. Its entries can
  // disappear from the bucket during a failed refresh or cancellation.
  if (!batch) batch = co_await follow(store, cursor, maxEntries, discover, lastWriter);
  batch->recheckLoaded |= recheck;
  std::vector<kj::Promise<void>> waits;
  for (auto& [id, load] : loading) {
    if (batch->recheckLoaded || std::ranges::any_of(batch->entries,
        [&](auto& change) { return change.revisions.contains(id); })) {
      load.dirty = true;
      auto pair = kj::newPromiseAndFulfiller<void>();
      load.done = kj::mv(pair.fulfiller);
      waits.push_back(kj::mv(pair.promise));
    }
  }
  if (batch->recheckLoaded || !batch->entries.empty()) co_await refresh(*batch);
  for (auto& wait : waits) co_await wait;
  cursor = std::move(batch->through);
  batch.reset();
}

}  // namespace coworkerd::state
