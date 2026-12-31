#include "change-list.h"

#include "json.h"
#include "number-tokens.h"
#include "support.h"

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

void validateNames(const Change& change) {
  for (auto& [tenant, revision] : change.revisions) key(ManifestKey{tenant, revision});
  for (auto& id : change.deletedNamespaces) key(NamespaceKey{id, true});
  for (auto& host : change.claimedHostnames) hostnamePrefix(host);
}

void validate(const Change& change) {
  KJ_REQUIRE(change.revisions.size() + change.deletedNamespaces.size() +
      change.claimedHostnames.size() <= MAX_CHANGE_ITEMS, "too many change items");
  validateNames(change);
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
  std::string out = R"({"format":2,"revisions":{)";
  for (auto& [tenant, revision] : change.revisions) {
    if (out.back() != '{') out += ',';
    out += json::quote(tenant) + ":\"" + std::to_string(revision) + '"';
  }
  out += R"(},"deletedNamespaces":)" + array(change.deletedNamespaces) +
      R"(,"claimedHostnames":)" + array(change.claimedHostnames) + '}';
  KJ_REQUIRE(out.size() <= MAX_CHANGE_BYTES, "oversized change");
  return out;
}

namespace {
// The token of the one top-level "format" member when the text is a JSON
// object, read without a depth bound and without building a tree.
std::optional<std::string_view> versionToken(std::string_view text) {
  size_t i = 0;
  auto skip = [&] {
    while (i < text.size() && (text[i] == ' ' || text[i] == '\t' || text[i] == '\n' || text[i] == '\r')) ++i;
  };
  // Reads the string at i and tells whether its text is exactly "format".
  auto string = [&](bool& format) {
    if (i == text.size() || text[i] != '"') return false;
    std::string head;  // up to seven characters, escapes decoded
    for (++i; i < text.size(); ++i) {
      auto c = static_cast<unsigned char>(text[i]);
      if (c == '"') {
        ++i;
        format = head == "format";
        return true;
      }
      if (c < 0x20) return false;
      if (c == '\\') {
        if (++i == text.size()) return false;
        if (text[i] == 'u') {
          auto digits = text.substr(i + 1, 4);
          unsigned code;
          auto parsed = std::from_chars(digits.data(), digits.data() + digits.size(), code, 16);
          if (digits.size() != 4 || parsed.ptr != digits.data() + 4) return false;
          c = code < 0x80 ? code : 0x80;
          i += 4;
        } else {
          auto at = std::string_view("\"\\/bfnrt").find(text[i]);
          if (at == std::string_view::npos) return false;
          c = "\"\\/\b\f\n\r\t"[at];
        }
      }
      if (head.size() < 7) head += static_cast<char>(c);
    }
    return false;
  };
  std::string open;  // the enclosing objects and arrays
  std::optional<std::string_view> version;
  unsigned formats = 0;
  bool member = false;  // the next value belongs to a top-level "format"
  auto key = [&] {
    bool format = false;
    skip();
    if (!string(format)) return false;
    skip();
    if (i == text.size() || text[i] != ':') return false;
    ++i;
    member = format && open.size() == 1;
    return true;
  };
  skip();
  if (i == text.size() || text[i] != '{') return std::nullopt;
  for (;;) {
    skip();
    if (i == text.size()) return std::nullopt;
    bool top = std::exchange(member, false);
    if (top) {
      ++formats;
      version.reset();
    }
    char c = text[i];
    if (c == '{' || c == '[') {
      open += c;
      ++i;
      skip();
      if (i == text.size() || text[i] != (c == '{' ? '}' : ']')) {
        if (c == '{' && !key()) return std::nullopt;
        continue;
      }
      ++i;
      open.pop_back();
    } else if (c == '"') {
      bool ignored;
      if (!string(ignored)) return std::nullopt;
    } else if (c == '-' || (c >= '0' && c <= '9')) {
      auto end = std::min(text.find_first_not_of("+-.0123456789eE", i), text.size());
      auto token = text.substr(i, end - i);
      if (!jsonNumber(token)) return std::nullopt;
      if (top) version = token;
      i = end;
    } else if (text.substr(i).starts_with("true") || text.substr(i).starts_with("null")) {
      i += 4;
    } else if (text.substr(i).starts_with("false")) {
      i += 5;
    } else {
      return std::nullopt;
    }
    // After a value comes a separator or the end of its container.
    for (;;) {
      skip();
      if (open.empty()) {
        if (i != text.size() || formats != 1) return std::nullopt;
        return version;
      }
      if (i == text.size()) return std::nullopt;
      if (text[i] == ',') {
        ++i;
        if (open.back() == '{' && !key()) return std::nullopt;
        break;
      }
      if (text[i] != (open.back() == '{' ? '}' : ']')) return std::nullopt;
      ++i;
      open.pop_back();
    }
  }
}

std::optional<Change> decode(std::string_view bytes, bool& unsupported, bool& damaged) {
  // A later version may use any JSON, nested deeper than this reader
  // decodes. Read the version first, whatever the size. Unless it is
  // exactly 2, discard the body unread and recover the position. A
  // version that is not a positive integer also marks the entry as
  // damaged (§7.1), independently of the size policy below.
  auto token = versionToken(bytes);
  if (token && exactInteger(*token) != 2) {
    unsupported = true;
    damaged = !positiveInteger(*token);
    return std::nullopt;
  }
  // Section 13 permits changing policy without rewriting retained
  // objects. A hint outside this reader's limits needs a fact recheck.
  if (bytes.size() > MAX_CHANGE_BYTES) {
    unsupported = true;
    return std::nullopt;
  }
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    auto object = root.asReader();
    if (!object.isObject()) return std::nullopt;
    auto format = json::field(object, "format");
    if (!format.isNumber()) return std::nullopt;
    // Compare the token, not the rounded value: 2.00000000000000001 is not
    // version 2. Any other positive integer, however large, is a version
    // this reader does not know. A token outside the JSON grammar, such as
    // "01", leaves an entry that does not decode (§7.1).
    auto token = NumberTokens(bytes, object)(format);
    auto version = exactInteger(token);
    std::set<std::string> names;
    for (auto field : object.getObject()) {
      auto name = field.getName();
      if (name == "format" || (version == 2 && (name == "revisions" || name == "deletedNamespaces" ||
          name == "claimedHostnames"))) {
        if (!names.emplace(name.begin(), name.size()).second) return std::nullopt;
      }
    }
    if (version != 2) {
      if (jsonNumber(token)) {
        unsupported = true;
        damaged = !positiveInteger(token);
      }
      return std::nullopt;
    }
    auto revisions = json::field(object, "revisions");
    if (!revisions.isObject()) return std::nullopt;
    auto deleted = json::field(object, "deletedNamespaces");
    auto claimed = json::field(object, "claimedHostnames");
    // Bound the aggregate before copying any of these collections.
    if (!deleted.isArray() || !claimed.isArray()) return std::nullopt;
    if (revisions.getObject().size() + deleted.getArray().size() + claimed.getArray().size() > MAX_CHANGE_ITEMS) {
      unsupported = true;
      return std::nullopt;
    }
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
    result.deletedNamespaces = strings(deleted);
    result.claimedHostnames = strings(claimed);
    validateNames(result);
    return result;
  } catch (const kj::Exception&) {
    return std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}

}  // namespace

std::optional<Change> decodeChange(std::string_view bytes) {
  bool unsupported = false, damaged = false;
  return decode(bytes, unsupported, damaged);
}

namespace {
// A continuation is scoped to its own listing. Once an ordered key
// gives us a boundary, start a new listing strictly after it. Never
// discard token history on a page or poll boundary alone.
struct ListingRange {
  ListingProgress progress{ListingProgress::Scope::INCREMENTAL};
  std::string token, after;
  uint32_t pages = 0;

  bool done() const { return token.empty() && after.empty(); }

  void startAfter(std::string name) {
    after = std::move(name);
    token.clear();
    progress = ListingProgress{ListingProgress::Scope::INCREMENTAL};
    pages = 0;
  }

  kj::Promise<ObjectListingPage> next(ChangeBucket& bucket, std::string prefix, uint32_t size) {
    auto page = co_await bucket.listPage(std::move(prefix), size, std::move(token), std::move(after));
    progress.advance(page.nextToken);
    token = std::move(page.nextToken);
    after.clear();
    if (++pages >= 4096 && !token.empty() && !page.objects.empty())
      startAfter(page.objects.back().key);
    co_return std::move(page);
  }
};

// A continuation can always have a new successor if a writer keeps
// appending. Bound each run of pages ending in the same writer. Seek
// past its entire key range before continuing with the next writer.
struct Walk {
  ListingRange range;
  std::string writer;
  unsigned run = 0;
  bool searchTail = false;

  kj::Promise<ObjectListingPage> next(ChangeBucket& bucket, uint32_t pageSize, std::string prefix = changesPrefix()) {
    auto page = co_await range.next(bucket, std::move(prefix), pageSize);
    if (!range.done() && !page.objects.empty()) {
      if (auto last = position(page.objects.back().key)) {
        if (writer != last->writer) {
          writer = last->writer;
          run = 0;
        }
        if (++run == 8) {
          range.startAfter(key(ChangeKey{writer, MAX_COUNTER}));
          searchTail = last->sequence != MAX_COUNTER;
        }
      }
    }
    co_return std::move(page);
  }
};
}  // namespace

struct PagedChangeStore::Scan {
  std::string prefix = changesPrefix();
  Walk walk;
  ChangeWindow window;
  std::optional<ListingRange> seek;
  uint64_t high = MAX_COUNTER;
};

PagedChangeStore::PagedChangeStore(ChangeBucket& bucket, uint32_t pageSize, uint32_t pagesPerPoll)
    : bucket(bucket), pageSize(pageSize), pagesPerPoll(pagesPerPoll) {
  KJ_REQUIRE(pageSize > 0 && pageSize <= 1000 && pagesPerPoll > 0);
}
PagedChangeStore::~PagedChangeStore() = default;

kj::Promise<bool> PagedChangeStore::createOnce(ChangeKey at, Change change) {
  return bucket.createOnce(key(at), encodeChange(change));
}

kj::Promise<std::optional<Change>> PagedChangeStore::read(ChangeKey at) {
  auto hint = co_await lookup(std::move(at));
  KJ_REQUIRE(!hint.unsupported, "unsupported change-list entry");
  co_return std::move(hint.change);
}

kj::Promise<ChangeStore::Hint> PagedChangeStore::lookup(ChangeKey at) {
  Hint result;
  auto name = key(at);
  result.bytes = co_await bucket.read(name);
  if (result.bytes) {
    result.change = decode(*result.bytes, result.unsupported, result.damaged);
    KJ_REQUIRE(result.unsupported || result.change.has_value(), "invalid change-list entry");
    if (result.damaged) {
      // Recover past a faulty writer's entry, but make it visible.
      ++damaged;
      KJ_LOG(ERROR, "damaged change-list entry", name.c_str());
    }
  }
  co_return std::move(result);
}

kj::Promise<bool> PagedChangeStore::nextPage(Scan& scan) {
  auto& walk = scan.walk;
  if (walk.searchTail) {
    // Find the largest observed position without enumerating the tail.
    // A nonempty answer raises the lower bound to an actual key. An
    // empty range lowers the upper bound. Even with concurrent writes
    // this takes at most 34 binary decisions, including sparse histories.
    auto& low = scan.window.heads.at(walk.writer);
    auto mid = low + (scan.high - low) / 2;
    if (!scan.seek) scan.seek.emplace().startAfter(key(ChangeKey{walk.writer, mid}));
    auto page = co_await scan.seek->next(bucket, writerPrefix(walk.writer), 1);
    auto hit = page.objects.empty() ? std::nullopt : position(page.objects.front().key);
    if (hit) {
      requireStorage(hit->writer == walk.writer && hit->sequence > mid, "invalid writer tail");
      low = hit->sequence;
    } else if (scan.seek->done()) {
      scan.high = mid;
    } else {
      // Empty pages and unknown names do not establish an upper bound.
      co_return false;
    }
    scan.seek.reset();
    walk.searchTail = low < scan.high;
    co_return false;
  }

  auto page = co_await walk.next(bucket, pageSize, scan.prefix);
  for (auto& item : page.objects) {
    if (auto at = position(item.key)) {
      scan.window.first.try_emplace(at->writer, at->sequence);
      scan.window.heads[at->writer] = at->sequence;
    }
  }
  if (walk.searchTail) scan.high = MAX_COUNTER;
  co_return walk.range.done();
}

kj::Promise<ChangeWindow> PagedChangeStore::discover() {
  Scan walk;
  while (!(co_await nextPage(walk))) {}
  co_return std::move(walk.window);
}

kj::Promise<std::optional<ChangeWindow>> PagedChangeStore::discoverStep() {
  // Cancellation and errors discard this walk, including its continuation.
  auto walk = std::move(scan);
  if (!walk) walk = std::make_unique<Scan>();
  for (uint32_t i = 0; i < pagesPerPoll; ++i) {
    if (co_await nextPage(*walk)) co_return std::move(walk->window);
  }
  scan = std::move(walk);
  co_return std::nullopt;
}

kj::Promise<Cursor> PagedChangeStore::heads() {
  scan.reset();
  co_return (co_await discover()).heads;
}

kj::Promise<Cursor> PagedChangeStore::firstKept() {
  co_return (co_await discover()).first;
}

kj::Promise<void> PagedChangeStore::prune(uint64_t keepMs) {
  Walk walk;
  std::string retained;
  do {
    auto page = co_await walk.next(bucket, pageSize);
    for (auto& item : page.objects) {
      auto at = position(item.key);
      if (!at || at->writer == retained) continue;
      auto now = item.pageDateUnixMs ? item.pageDateUnixMs : page.dateUnixMs;
      auto then = item.lastModifiedUnixMs;
      if (!then || now < then || now - then < keepMs) {
        retained = at->writer;
        continue;
      }
      // A retry at this expired position has the same immutable
      // contents. It cannot reverse a delete already sent.
      co_await bucket.remove(item.key);
    }
  } while (!walk.range.done());
}

// Publishers and readers can search the tail in several pages. Before
// a search finishes its earliest observation can already be pruned. A
// recent final page alone does not establish a usable lower bound.
static constexpr uint64_t MIN_RETENTION_MS = 60ull * 60 * 1000;

kj::Promise<Cursor> PagedChangeStore::streamHeads(std::string prefix, std::string after, uint64_t* sampled) {
  for (unsigned attempt = 0; attempt < 2; ++attempt) {
    Scan scan;
    scan.prefix = prefix;
    if (!after.empty()) scan.walk.range.startAfter(after);
    uint64_t first = 0, previous = 0;
    bool dated = true;
    for (;;) {
      bool done = co_await nextPage(scan);
      auto date = bucket.storeTime();
      if (!date) {
        dated = false;
      } else {
        if (!first) first = date;
        if (date < previous || date - first >= MIN_RETENTION_MS) break;
        previous = date;
      }
      if (done) {
        // Include the whole walk in the age checked after the PUT. An
        // undated page requires a separate confirmation of the tail.
        if (sampled) *sampled = dated ? first : 0;
        co_return std::move(scan.window.heads);
      }
    }
    after.clear();
  }
  failStorage("change tail search outlived retention");
}

kj::Promise<Cursor> GlobalChangeLog::heads() {
  return streamHeads(writerPrefix(GLOBAL_WRITER), {});
}

kj::Promise<void> GlobalChangeLog::publish(ChangeKey& at, Change change) {
  if (locallyConfirmed(at)) co_return;
  try {
    co_await append(at, encodeChange(change));
  } catch (kj::Exception& error) {
    // The fact already exists. Even a definite failure to append cannot
    // be reported as a rejected edit or safely undo the visible fact.
    markWriteOutcomeUnknown(error);
    throw;
  }
}

kj::Promise<void> GlobalChangeLog::append(ChangeKey& at, std::string bytes) {
  uint64_t confirmed = 0;
  for (unsigned attempt = 0; attempt < 64; ++attempt) {
    const bool freshlyRead = !tail;
    if (freshlyRead) {
      // On a collision list only the suffix after our last known position.
      // A 409 alone cannot prove that the conflicting create succeeded.
      auto current = co_await streamHeads(writerPrefix(GLOBAL_WRITER),
          confirmed ? key(ChangeKey{GLOBAL_WRITER, confirmed}) : std::string{}, &sampled);
      tail = std::max(confirmed, current[GLOBAL_WRITER]);
    }
    requireStorage(*tail < MAX_COUNTER, "global change sequence exhausted");
    confirmed = *tail;
    ChangeKey candidate{GLOBAL_WRITER, confirmed + 1};
    // Cancellation, a lost reply and a conflict all force a fresh search.
    // No sequence is reserved before the object itself exists.
    tail.reset();
    bool created = false;
    std::optional<kj::Exception> lost;
    try {
      created = co_await io.createOnce(key(candidate), bytes);
    } catch (kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
      lost.emplace(kj::mv(error));
    }
    if (lost) {
      auto found = co_await io.read(key(candidate));
      if (!found) kj::throwFatalException(kj::mv(*lost));
      // Another publisher can have the very same payload. Only a fresh
      // tail observation after our facts can certify such a receipt.
      created = *found == bytes && freshlyRead;
    }
    if (!created) continue;
    const auto now = io.storeTime();
    // A sleeping writer can recreate a key below the retained prefix.
    // Such a write cannot wake readers. Append again at the real tail.
    if (!sampled || now < sampled || now - sampled >= MIN_RETENTION_MS) {
      auto current = co_await heads();
      requireStorage(current.contains(GLOBAL_WRITER), "missing published change");
      if (current.at(GLOBAL_WRITER) != candidate.sequence) continue;
    }
    sampled = now;
    tail = candidate.sequence;
    at = std::move(candidate);
    if (published) co_await published();
    co_return;
  }
  failStorage("global change publication contention");
}

kj::Promise<void> GlobalChangeLog::prune(uint64_t keepMs) {
  // Delete only after seeing a successor. Even an idle bucket retains
  // its highest sequence forever. Stop at the first unexpired object.
  ListingRange range;
  std::optional<std::string> expired;
  do {
    auto page = co_await range.next(io, writerPrefix(GLOBAL_WRITER), 1000);
    for (auto& item: page.objects) {
      auto at = position(item.key);
      if (!at || at->writer != GLOBAL_WRITER) continue;
      if (expired) co_await io.remove(std::move(*expired));
      auto now = item.pageDateUnixMs ? item.pageDateUnixMs : page.dateUnixMs;
      if (!item.lastModifiedUnixMs || now < item.lastModifiedUnixMs ||
          now - item.lastModifiedUnixMs < keepMs) co_return;
      expired = std::move(item.key);
    }
  } while (!range.done());
}

kj::Promise<GlobalChangeLog::Batch> GlobalChangeLog::readBatch(Cursor cursor, uint32_t limit) {
  KJ_REQUIRE(limit > 0);
  Batch result;
  auto& part = result.changes;
  part.through = std::move(cursor);
  uint64_t last = part.through.empty() ? 0 : part.through.at(GLOBAL_WRITER);
  size_t bytes = 0;
  while (part.entries.size() < std::min(limit, 128u) && bytes < MAX_CHANGE_BYTES) {
    if (last == MAX_COUNTER) {
      result.caughtUp = true;  // No representable successor. Publishers refuse to wrap.
      break;
    }
    ChangeKey at{GLOBAL_WRITER, last + 1};
    Hint hint;
    try {
      hint = co_await lookup(at);
    } catch (const kj::Exception& error) {
      // Deliver a confirmed prefix before surfacing the failed GET.
      if (part.entries.empty()) throw;
      result.failure.emplace(error.clone());
      break;
    }
    if (hint.unsupported) {
      part.recheckLoaded = true;
      part.through[GLOBAL_WRITER] = at.sequence;
      break;
    }
    if (!hint.change) {
      result.caughtUp = true;
      break;
    }
    if (hint.bytes) bytes += hint.bytes->size();
    part.through[GLOBAL_WRITER] = ++last;
    part.entries.push_back(std::move(*hint.change));
    part.entryKeys.push_back(std::move(at));
  }
  co_return std::move(result);
}

kj::Promise<void> ChangeReader::consume(GlobalChangeLog& log, uint32_t maxEntries) {
  reached = {};
  do {
    auto batch = co_await log.readBatch(cursor, maxEntries);
    auto& part = batch.changes;
    if (part.recheckLoaded) {
      reached.missed = true;
      invalidate(nullptr);
    }
    if (part.recheckLoaded || !part.entries.empty()) {
      auto next = part.through;
      co_await apply(std::move(part));
      cursor = std::move(next);
    }
    if (batch.failure) kj::throwFatalException(kj::mv(*batch.failure));
    if (batch.caughtUp) break;
  } while (true);
  reached.ended = true;
  reached.complete = !reached.missed;
}

kj::Promise<void> ChangeReader::reset(Cursor heads) {
  reached = {true, false, true};
  invalidate(nullptr);
  co_await apply(Changes{heads, {}, true});
  cursor = std::move(heads);
}

ChangeKey newChangeWriter() {
  kj::byte bytes[8];
  KJ_REQUIRE(RAND_bytes(bytes, sizeof(bytes)) == 1, "cannot draw change writer");
  std::string id = kj::encodeHex(bytes).cStr();
  if (id == GLOBAL_WRITER) id.back() = '1';
  return {std::move(id), 1};
}

ChangeKey takeChangePosition(ChangeKey& next) {
  KJ_REQUIRE(next.sequence && next.sequence <= MAX_COUNTER, "invalid change sequence");
  auto at = next;
  if (next.sequence == MAX_COUNTER) next = newChangeWriter();
  else ++next.sequence;
  return at;
}

kj::Promise<void> ChangeStore::publish(ChangeKey& at, Change change) {
  return appendChange(*this, at, std::move(change));
}

kj::Promise<void> appendChange(ChangeStore& store, ChangeKey at, Change change) {
  key(at);
  auto bytes = encodeChange(change);
  // A position may be dispatched only after its facts exist. Every
  // earlier position must have reached this point too. A reader that
  // sees a successor can therefore recover all predecessors by recheck.
  auto digest = sha256Hex(bytes);
  auto& writer = store.dispatched[at.writer];
  if (at.sequence > writer.high) {
    KJ_REQUIRE(at.sequence - writer.high == 1, "change dispatched out of order");
    writer.unresolved[at.sequence].digest = digest;
    writer.confirmedDigest.clear();
    writer.high = at.sequence;
  }
  auto it = writer.unresolved.find(at.sequence);
  if (it == writer.unresolved.end()) {
    co_await store.dispatch(std::move(at), std::move(change), std::move(bytes));
    co_return;
  }
  auto& attempt = it->second;
  KJ_REQUIRE(attempt.digest == digest, "changed bytes on retry");
  // A result belongs to the caller group. Cancellation of one waiter
  // leaves its siblings attached. Cancelling all waiters releases the
  // operation but preserves the uncertainty of an interrupted dispatch.
  auto flight = attempt.active.lock();
  if (!flight) {
    auto task = kj::evalLater([&store, at = std::move(at), change = std::move(change),
                                  bytes = std::move(bytes)]() mutable {
      return store.dispatch(std::move(at), std::move(change), std::move(bytes));
    });
    flight = std::make_shared<kj::ForkedPromise<void>>(task.fork());
    attempt.active = flight;
  }
  co_await flight->addBranch();
}

void ChangeStore::Publications::confirm(uint64_t sequence) {
  auto it = unresolved.find(sequence);
  if (it == unresolved.end()) return;
  if (sequence == high) confirmedDigest = std::move(it->second.digest);
  unresolved.erase(it);
}

kj::Promise<void> ChangeStore::dispatch(ChangeKey at, Change change, std::string bytes) {
  auto& writer = dispatched.at(at.writer);
  std::optional<kj::Exception> lost;
  if (auto it = writer.unresolved.find(at.sequence); it != writer.unresolved.end()) {
    auto& attempt = it->second;
    bool prior = std::exchange(attempt.possiblySent, true);
    try {
      if (co_await createOnce(at, change)) {
        writer.confirm(at.sequence);
        if (published) co_await published();
        co_return;
      }
    } catch (kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) {
        attempt.possiblySent = prior;
        if (prior) markWriteOutcomeUnknown(error);
      }
      lost.emplace(kj::mv(error));
    }
  }
  // A settled position can be verified, never reused after expiration.
  ChangeStore::Hint found;
  try {
    found = co_await lookup(at);
  } catch (kj::Exception& error) {
    if (!lost || isWriteOutcomeUnknown(*lost)) markWriteOutcomeUnknown(error);
    throw;
  }
  if (!found.change && !found.unsupported) {
    if (lost) kj::throwFatalException(kj::mv(*lost));
    auto unresolved = storageFailure(kj::Exception::Type::FAILED, kj::str("change append unresolved"));
    markWriteOutcomeUnknown(unresolved);
    kj::throwFatalException(kj::mv(unresolved));
  }
  KJ_REQUIRE(found.change == change && (!found.bytes || *found.bytes == bytes),
      "change position has different content");
  writer.confirm(at.sequence);
  if (published) co_await published();
}

ChangeWriter::ChangeWriter(ChangeStore& store): store(store), next(newChangeWriter()) {}

kj::Promise<ChangeKey> ChangeWriter::finish() {
  auto it = store.dispatched.find(next.writer);
  // Do not depend on a GET of a possibly pruned key when consuming a
  // confirmed publication whose delivery to this writer was cancelled.
  if (it == store.dispatched.end() || it->second.high != next.sequence ||
      it->second.confirmedDigest.empty() || it->second.confirmedDigest != sha256Hex(encodeChange(*pending))) {
    auto position = next;
    co_await store.publish(position, *pending);
    if (position.writer == GLOBAL_WRITER) {
      pending.reset();
      co_return position;
    }
  }
  auto written = takeChangePosition(next);
  pending.reset();
  co_return written;
}

kj::Promise<ChangeKey> ChangeWriter::retryPending() {
  KJ_REQUIRE(!busy && pending.has_value(), "no pending change available");
  busy = true;
  KJ_DEFER(busy = false);
  co_return co_await finish();
}

kj::Promise<ChangeKey> ChangeWriter::append(Change change) {
  KJ_REQUIRE(!busy, "writer busy");
  validate(change);
  busy = true;
  KJ_DEFER(busy = false);
  if (pending) co_await finish();
  pending = std::move(change);
  co_return co_await finish();
}

kj::Promise<ChangeKey> ChangeWriter::announceClaim(std::string hostname, kj::Promise<bool> confirmed) {
  KJ_REQUIRE(co_await confirmed, "hostname claim not confirmed");
  Change change;
  change.claimedHostnames.push_back(std::move(hostname));
  co_return co_await append(std::move(change));
}

kj::Promise<Cursor> startAtHeads(ChangeStore& store) {
  auto heads = co_await store.heads();
  store.previous = {{}, heads};
  store.lastProbe.clear();
  co_return std::move(heads);
}

namespace {
struct Round {
  Changes changes;
  std::set<std::string> gaps;
  std::exception_ptr failure;
  bool listFailed = false;
};

// The first observation of a sequence is independent of the positions
// already acknowledged. Keep unread tails until a full recheck covers
// them, even if a delayed duplicate makes a writer look present again.
kj::Promise<Round> follow(ChangeStore& store, Cursor cursor, uint32_t limit,
    bool discover, ChangeWindow& window, std::string& lastWriter,
    const std::map<std::string, Changes>& outstanding, std::function<void(const Change*)> invalidate) {
  KJ_REQUIRE(limit > 0, "empty change batch limit");
  Round round;
  auto& result = round.changes;
  auto& gaps = round.gaps;
  result.through = std::move(cursor);
  if (discover) {
    std::optional<ChangeWindow> fresh;
    try {
      fresh = co_await store.discoverStep();
    } catch (const kj::Exception& error) {
      if (!isStorageFailure(error)) throw;
      round.listFailed = true;
      round.failure = std::current_exception();
      co_return round;
    }
    if (fresh) {
      for (auto& [writer, head] : window.heads) {
        auto now = fresh->heads.find(writer);
        if (now == fresh->heads.end()) {
          gaps.insert(writer);
          result.through.erase(writer);
        } else if (now->second < head &&
            (!result.through.contains(writer) || result.through.at(writer) < head)) {
          gaps.insert(writer);
          result.through[writer] = head;
        }
      }
      result.observedHeads = fresh->heads;
      window = std::move(*fresh);
    }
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

  if (!gaps.empty() && invalidate) invalidate(nullptr);

  // One read per writer per round. Rotate the starting point across
  // bounded batches so even a constantly busy first writer yields.
  std::deque<Cursor::iterator> ready;
  auto start = offsets.upper_bound(lastWriter);
  for (auto it = start; it != offsets.end(); ++it) ready.push_back(it);
  for (auto it = offsets.begin(); it != start; ++it) ready.push_back(it);
  // Even an empty poll has a finite request budget. Rotate on misses
  // and errors too, so an idle prefix cannot hide later writers.
  auto probes = std::max(limit, 8u);
  while (!ready.empty() && result.entries.size() < limit && probes) {
    auto it = ready.front();
    ready.pop_front();
    auto& [writer, through] = *it;
    if (through == MAX_COUNTER || outstanding.contains(writer)) continue;
    ChangeKey next{writer, through + 1};
    --probes;
    lastWriter = writer;
    ChangeStore::Hint hint;
    try {
      hint = co_await store.lookup(next);
    } catch (const kj::Exception& error) {
      // Bucket compatibility errors stop the reader. A failed storage
      // request leaves just this writer behind for the next tick.
      if (!isStorageFailure(error)) throw;
      if (!round.failure) round.failure = std::current_exception();
      continue;
    }
    auto& change = hint.change;
    if (hint.unsupported) {
      gaps.insert(writer);
      result.through[writer] = next.sequence;
      if (invalidate) invalidate(nullptr);
    } else if (change) {
      bool gap = through && !result.through.contains(writer);
      if (gap) gaps.insert(writer);
      if (gap && invalidate) invalidate(nullptr);
      if (invalidate) invalidate(&*change);
      result.entryKeys.push_back(next);
      result.entries.push_back(std::move(*change));
      result.through[writer] = ++through;
      ready.push_back(it);
    } else if (auto head = window.heads.find(writer); head != window.heads.end() && through < head->second) {
      // An interior hole, or pruning between LIST and GET. A later
      // sequence can also overtake an append whose reply was delayed.
      gaps.insert(writer);
      if (invalidate) invalidate(nullptr);
      result.through[writer] = head->second;
    }
  }
  result.recheckLoaded = !gaps.empty();
  co_return round;
}
}  // namespace

kj::Promise<Changes> advance(ChangeStore& store, Cursor cursor, uint32_t maxEntries) {
  auto window = store.previous;
  if (window.heads.empty()) window.heads = cursor;
  const std::map<std::string, Changes> empty;
  auto round = co_await follow(store, std::move(cursor), maxEntries, true, window, store.lastProbe, empty, {});
  if (round.failure) std::rethrow_exception(round.failure);
  store.previous = std::move(window);
  co_return std::move(round.changes);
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

// Invalidate immediately after the GET, before the next I/O. In
// particular a slow refresh for A must not allow a stale B to publish.
void ChangeReader::invalidate(const Change* hint) {
  for (auto& [id, load] : loading) {
    if (!hint) {
      load.dirty = true;
      continue;
    }
    auto& change = *hint;
    if (auto revision = change.revisions.find(id); revision != change.revisions.end()) {
      load.floor = std::max(load.floor, revision->second);
      load.dirty = true;
    }
    if (!change.claimedHostnames.empty() || !change.deletedNamespaces.empty()) load.dirty = true;
  }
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
  reached = {};

  auto window = known;
  Round round;
  try {
    round = co_await follow(store, cursor, maxEntries, discover, window, lastWriter, outstanding,
        [this](const Change* change) { invalidate(change); });
  } catch (...) {
    reached.missed = true;  // an entry that cannot be read, not a request that failed
    throw;
  }
  if (round.listFailed) {
    reached.ended = true;  // a failed page discards the whole walk
    // Never commit a partial walk or use it to retire a writer. An
    // independent timer can still reconcile the existing residents.
    if (recheck) {
      bool pending = recheckPending;
      recheckPending = true;
      co_await apply(Changes{cursor, {}, true});
      recheckPending = pending;
    }
    std::rethrow_exception(round.failure);
  }
  auto& batch = round.changes;
  auto& gaps = round.gaps;
  auto& failure = round.failure;
  // Without a result the walk continues in the next poll.
  reached.ended = batch.observedHeads.has_value();
  reached.missed = !gaps.empty();
  std::set<std::string> ready;
  if (batch.observedHeads && recheckPending) {
    // Two complete discoveries without a writer are enough to forget
    // its individual records. The full recheck obligation stays until it
    // succeeds, regardless of how many writers restart in the meantime.
    auto expired = [&](auto& item) {
      return !known.heads.contains(item.first) && !window.heads.contains(item.first);
    };
    std::erase_if(cursor, expired);
    std::erase_if(outstanding, expired);
  }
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
    auto it = outstanding.upper_bound(lastRetry);
    auto retries = maxEntries;
    for (size_t left = outstanding.size(); left && retries; --left) {
      if (it == outstanding.end()) it = outstanding.begin();
      if (!it->second.recheckLoaded && ready.insert(it->first).second) {
        --retries;
        lastRetry = it->first;
      }
      ++it;
    }
  }

  // Report each success immediately, even if a sibling has failed.
  // Rethrow the first failure after draining the rest.
  if (full) invalidate(nullptr);
  for (auto& writer : ready) {
    auto& part = outstanding.at(writer);
    try {
      auto delivery = part;
      // Deliver the complete writer set at most once, not one copy
      // per writer. A full recheck carries it when one is due.
      if (!recheckPending) delivery.observedHeads = std::exchange(batch.observedHeads, std::nullopt);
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
  reached.complete = reached.ended && !failure && gaps.empty() && outstanding.empty() && !recheckPending &&
      std::ranges::all_of(known.heads, [this](const auto& head) {
    auto it = cursor.find(head.first);
    return it != cursor.end() && it->second >= head.second;
  });
  if (failure) std::rethrow_exception(failure);
}

}  // namespace coworkerd::state
