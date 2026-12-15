#include "data/commit-guard.h"
#include "json.h"
#include "object-store.h"
#include "storage-format-probe.h"

#include <kj/debug.h>
#include <openssl/rand.h>

#include <algorithm>
#include <chrono>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <thread>

namespace coworkerd {
// The object-store behaviours the 0.7 data format relies on (docs/durable-data-format.md section 12), checked through
// the client the format's modules use (common/object-store.h) and its shared listing guard (ListingProgress). Each check
// prints one JSON line of facts, which the storage acceptance judges again (tests/cluster/storage/format-probe.mjs),
// and returns whether it held. Every check works below its own prefix and removes what it made.
namespace {
using Query = std::vector<std::pair<std::string, std::string>>;

std::string quote(const std::string& value) { return json::quote(value); }
const char* boolean(bool value) { return value ? "true" : "false"; }

// The description of a failure, cut short and on one line; never a request (the client's own words only).
std::string describe(const kj::Exception& error) {
  auto text = std::string(error.getDescription().cStr()).substr(0, 200);
  for (auto& c : text) if (c == '\n') c = ' ';
  return text;
}

// The store's answer to a refused request: its HTTP status and S3 code, or 0 when there was none (a transport failure,
// or the client's own guard).
struct Refusal {
  uint status = 0;
  std::string code, error;
  std::string json() const {
    return "{\"status\":" + std::to_string(status) + ",\"code\":" + quote(code) + ",\"error\":" + quote(error) + "}";
  }
};
Refusal refusal(const kj::Exception& error) {
  auto failure = describeObjectCreateFailure(error);
  return {failure.status, failure.code, describe(error)};
}

// Bytes that neither compress nor repeat, the same for a seed every time.
std::string pattern(size_t size, uint64_t seed) {
  std::string bytes(size, '\0');
  uint64_t state = seed * 0x9e3779b97f4a7c15ull + 1;
  for (size_t at = 0; at < size; at += 8) {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    for (size_t i = 0; i < 8 && at + i < size; ++i) bytes[at + i] = static_cast<char>(state >> (8 * i));
  }
  return bytes;
}

std::string randomHex(size_t bytes) {
  std::string random(bytes, '\0');
  KJ_REQUIRE(RAND_bytes(reinterpret_cast<unsigned char*>(random.data()), random.size()) == 1, "no random bytes");
  std::string text;
  for (unsigned char byte : random) { text += "0123456789abcdef"[byte >> 4]; text += "0123456789abcdef"[byte & 15]; }
  return text;
}

std::string list(const std::vector<std::string>& values) {
  std::string text = "[";
  for (const auto& value : values) text += (text.size() > 1 ? "," : "") + quote(value);
  return text + "]";
}

// Every object below a prefix, page after page, under one guard.
std::vector<ListedObject> listAll(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix,
    uint32_t pageSize = 1000, std::string startAfter = {}, uint32_t* pages = nullptr) {
  ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
  std::vector<ListedObject> objects;
  std::string token;
  do {
    auto page = store.listPage(prefix, pageSize, token, {}, token.empty() ? startAfter : std::string()).wait(wait);
    progress.advance(page.nextToken);
    if (pages != nullptr) ++*pages;
    for (auto& object : page.objects) objects.push_back(std::move(object));
    token = std::move(page.nextToken);
    startAfter.clear();
  } while (!token.empty());
  return objects;
}

std::vector<MultipartUpload> listUploads(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
  std::vector<MultipartUpload> uploads;
  std::string key, id;
  do {
    auto page = store.listMultipartPage(prefix, key, id).wait(wait);
    progress.advance(page.nextKey, page.nextUploadId);
    for (auto& upload : page.uploads) uploads.push_back(std::move(upload));
    key = std::move(page.nextKey);
    id = std::move(page.nextUploadId);
  } while (!key.empty());
  return uploads;
}

// Every upload a check started, so that it is discarded even where the store's listing of unfinished uploads fails.
std::vector<std::pair<std::string, std::string>> startedUploads;

std::string begin(ObjectStore& store, kj::WaitScope& wait, const std::string& key) {
  auto id = store.beginMultipart(key).wait(wait);
  startedUploads.emplace_back(key, id);
  return id;
}

// Removes what a check left behind: the uploads it started, unfinished uploads and objects below its prefix.
void sweep(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  for (const auto& [key, id] : startedUploads) {
    try {
      store.abortMultipart(key, id).wait(wait);
    } catch (const kj::Exception&) {}
  }
  startedUploads.clear();
  try {
    for (const auto& upload : listUploads(store, wait, prefix)) store.abortMultipart(upload.key, upload.uploadId).wait(wait);
  } catch (const kj::Exception&) {}
  try {
    for (const auto& object : listAll(store, wait, prefix)) store.remove(object.key).wait(wait);
  } catch (const kj::Exception&) {}
}

constexpr uint64_t MiB = 1024 * 1024;

// 1. A create-if-absent of the largest encoded small log in one request, refused the second time without a change.
bool largeCreate(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  const uint64_t size = data::DEFAULT_ENCODED_SMALL_LOG_LIMIT;
  const auto key = prefix + "large";
  std::string facts = "{\"check\":\"largeCreate\",\"bytes\":" + std::to_string(size);
  bool ok = false;
  try {
    const auto original = pattern(size, 1);
    auto first = store.createOnce(key, original).wait(wait);
    facts += ",\"first\":{\"status\":" + std::to_string(first.status) + ",\"created\":" + boolean(first.created) + "}";
    auto before = store.headObject(key).wait(wait);
    auto second = store.createOnce(key, pattern(size, 2)).wait(wait);
    facts += ",\"second\":{\"status\":" + std::to_string(second.status) + ",\"created\":" + boolean(second.created) + "}";
    auto after = store.headObject(key).wait(wait);
    const bool etagUnchanged = before && after && before->etag == after->etag;
    facts += ",\"lengthBefore\":" + std::to_string(before ? before->size : 0) + ",\"lengthAfter\":" +
        std::to_string(after ? after->size : 0) + ",\"etagUnchanged\":" + boolean(etagUnchanged);
    // A read answers at most 64 MiB: the bytes come back in ranges pinned to the first ETag.
    bool match = before.has_value();
    uint32_t ranges = 0;
    for (uint64_t offset = 0; match && offset < size; offset += 64 * MiB, ++ranges) {
      const auto length = std::min<uint64_t>(64 * MiB, size - offset);
      auto range = store.getRange(key, offset, length, before->etag).wait(wait);
      match = range.bytes.size() == length && std::equal(range.bytes.begin(), range.bytes.end(), original.begin() + offset);
    }
    facts += ",\"readBack\":{\"ranges\":" + std::to_string(ranges) + ",\"bytesMatch\":" + boolean(match) + "}";
    ok = first.created && first.status == 200 && !second.created && (second.status == 409 || second.status == 412) &&
        before && after && before->size == size && after->size == size && etagUnchanged && match;
  } catch (const kj::Exception& error) {
    facts += ",\"error\":" + refusal(error).json();
  }
  sweep(store, wait, key);
  std::cout << facts << ",\"ok\":" << boolean(ok) << "}" << std::endl;
  return ok;
}

// 2. A ranged read with If-Match is refused once the object changed, never answered with the new bytes.
bool rangeIfMatch(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  const auto key = prefix + "range";
  const auto oldBytes = pattern(2 * MiB, 3), newBytes = pattern(2 * MiB, 4);
  std::string facts = "{\"check\":\"rangeIfMatch\"";
  bool ok = false;
  try {
    store.put(key, oldBytes).wait(wait);
    auto head = store.headObject(key).wait(wait);
    KJ_REQUIRE(head.has_value(), "the object written for the range check is missing");
    const auto first = *head;
    auto range = store.getRange(key, 0, MiB, first.etag).wait(wait);
    const bool firstMatch = range.bytes == oldBytes.substr(0, MiB);
    facts += ",\"firstRange\":{\"status\":" + std::to_string(range.status) + ",\"bytesMatch\":" + boolean(firstMatch) + "}";
    store.put(key, newBytes).wait(wait);
    auto replaced = store.headObject(key).wait(wait);
    const bool changed = replaced && replaced->etag != first.etag;
    facts += ",\"etagChanged\":" + std::string(boolean(changed));
    uint status = 206;
    std::string served = "none", code;
    try {
      auto next = store.getRange(key, MiB, MiB, first.etag).wait(wait);
      served = next.bytes == newBytes.substr(MiB, MiB) ? "new" : next.bytes == oldBytes.substr(MiB, MiB) ? "old" : "other";
    } catch (const kj::Exception& error) {
      auto refused = refusal(error);
      status = refused.status;
      code = refused.code;
      // The client's own check after a 206 whose validator or length differs: the store served bytes.
      if (status == 0 && refused.error.find("object changed or range incomplete") != std::string::npos) served = "changed";
      if (served == "changed") status = 206;
    }
    facts += ",\"secondRange\":{\"status\":" + std::to_string(status) + ",\"code\":" + quote(code) + ",\"servedBytes\":" +
        quote(served) + "}";
    ok = firstMatch && changed && status == 412 && served == "none";
  } catch (const kj::Exception& error) {
    facts += ",\"error\":" + refusal(error).json();
  }
  sweep(store, wait, key);
  std::cout << facts << ",\"ok\":" << boolean(ok) << "}" << std::endl;
  return ok;
}

std::vector<std::string> sendParts(ObjectStore& store, kj::WaitScope& wait, const std::string& key,
    const std::string& id, const std::vector<std::string>& parts) {
  std::vector<std::string> etags;
  for (size_t i = 0; i < parts.size(); ++i)
    etags.push_back(store.uploadPart(key, id, static_cast<uint32_t>(i + 1), parts[i]).wait(wait));
  return etags;
}

// 3. An upload discarded with AbortMultipartUpload cannot be completed afterwards and leaves no object.
bool abortedUpload(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  const auto directory = prefix + "aborted/", key = directory + "file";
  std::string facts = "{\"check\":\"abortedUpload\"";
  bool ok = false;
  try {
    const auto id = begin(store, wait, key);
    auto etags = sendParts(store, wait, key, id, {pattern(5 * MiB, 5), pattern(1024, 6)});
    const bool aborted = store.abortMultipart(key, id).wait(wait);
    facts += ",\"parts\":" + std::to_string(etags.size()) + ",\"abort\":" + quote(aborted ? "aborted" : "NoSuchUpload");
    bool refused = false;
    Refusal answer;
    try {
      store.completeMultipart(key, id, etags).wait(wait);
      answer.status = 200;
    } catch (const kj::Exception& error) {
      answer = refusal(error);
      refused = answer.status >= 400 && answer.status < 500;
    }
    facts += ",\"complete\":{\"refused\":" + std::string(boolean(refused)) + ",\"status\":" + std::to_string(answer.status) +
        ",\"code\":" + quote(answer.code) + "}";
    const bool exists = store.headObject(key).wait(wait).has_value();
    facts += ",\"keyExists\":" + std::string(boolean(exists));
    ok = aborted && refused && !exists;
  } catch (const kj::Exception& error) {
    facts += ",\"error\":" + refusal(error).json();
  }
  sweep(store, wait, directory);
  std::cout << facts << ",\"ok\":" << boolean(ok) << "}" << std::endl;
  return ok;
}

// 4. Unfinished uploads can be listed by prefix, one per page, and the returned marker pair continues by order after
// the named upload completed or was discarded (decision 41): every later upload outstanding throughout is listed,
// the second id of the same key included. An explicit refusal of that continuation is recorded, and allowed.
std::string uploadListingRun(ObjectStore& store, kj::WaitScope& wait, const std::string& directory, bool complete,
    bool& ok) {
  std::map<std::pair<std::string, std::string>, std::string> labels;
  std::map<std::string, std::pair<std::string, std::vector<std::string>>> uploads;  // label -> key, part ETags
  std::vector<std::string> order;
  auto start = [&](const std::string& name, uint32_t n) {
    const auto key = directory + name;
    const auto id = begin(store, wait, key);
    const auto label = name + "/" + std::to_string(n);
    labels[{key, id}] = label;
    uploads[label] = {id, sendParts(store, wait, key, id, {pattern(1024, 7 + n)})};
    order.push_back(label);
  };
  start("k1", 0);
  start("k1", 1);
  start("k2", 0);
  auto label = [&](const std::string& key, const std::string& id) {
    auto found = labels.find({key, id});
    return found == labels.end() ? std::string("unknown") : found->second;
  };
  std::string facts = "{\"action\":" + quote(complete ? "complete" : "abort") + ",\"uploads\":" + list(order);
  ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
  auto first = store.listMultipartPage(directory, {}, {}, 1).wait(wait);
  progress.advance(first.nextKey, first.nextUploadId);
  std::vector<std::string> firstPage;
  for (const auto& upload : first.uploads) firstPage.push_back(label(upload.key, upload.uploadId));
  const auto boundary = first.nextKey.empty() ? std::string() : label(first.nextKey, first.nextUploadId);
  facts += ",\"firstPage\":" + list(firstPage) + ",\"firstMarker\":" + (boundary.empty() ? "null" : quote(boundary));
  std::string action = "none";
  if (!boundary.empty() && boundary != "unknown") {
    const auto key = directory + boundary.substr(0, boundary.find('/'));
    const auto& [id, etags] = uploads[boundary];
    if (complete) {
      store.completeMultipart(key, id, etags).wait(wait);
      action = "completed";
    } else {
      action = store.abortMultipart(key, id).wait(wait) ? "aborted" : "NoSuchUpload";
    }
  }
  facts += ",\"actionResult\":" + quote(action);
  std::string pages, guard;
  std::vector<std::string> listed;
  std::optional<Refusal> rejected;
  std::string key = first.nextKey, id = first.nextUploadId;
  while (!key.empty()) {
    MultipartPage page;
    try {
      page = store.listMultipartPage(directory, key, id, 1).wait(wait);
    } catch (const kj::Exception& error) {
      auto answer = refusal(error);
      // An HTTP error status is the store's explicit refusal; anything else is the client's guard or a transport failure.
      if (answer.status != 0) rejected = answer;
      else guard = answer.error;
      break;
    }
    std::vector<std::string> names;
    for (const auto& upload : page.uploads) names.push_back(label(upload.key, upload.uploadId));
    for (const auto& name : names) listed.push_back(name);
    pages += std::string(pages.empty() ? "" : ",") + "{\"uploads\":" + list(names) + ",\"marker\":" +
        (page.nextKey.empty() ? "null" : quote(label(page.nextKey, page.nextUploadId))) + "}";
    try {
      progress.advance(page.nextKey, page.nextUploadId);
    } catch (const kj::Exception& error) {
      guard = describe(error);
      break;
    }
    key = std::move(page.nextKey);
    id = std::move(page.nextUploadId);
  }
  facts += ",\"pages\":[" + pages + "],\"rejected\":" + (rejected ? rejected->json() : "null") + ",\"guard\":" +
      (guard.empty() ? "null" : quote(guard));
  std::vector<std::string> fresh;
  for (const auto& upload : listUploads(store, wait, directory)) fresh.push_back(label(upload.key, upload.uploadId));
  facts += ",\"freshScan\":" + list(fresh);
  // The later uploads: every one but the boundary, which the first page named.
  std::multiset<std::string> expected(order.begin(), order.end()), seen(listed.begin(), listed.end());
  expected.erase(boundary);
  bool held = firstPage.size() == 1 && firstPage[0] == boundary && guard.empty() &&
      action == (complete ? "completed" : "aborted") && std::multiset<std::string>(fresh.begin(), fresh.end()) == expected;
  // A 4xx answer refuses the continuation, which is allowed; a server error is no refusal.
  if (rejected) held = held && rejected->status >= 400 && rejected->status < 500;
  else held = held && seen == expected;
  ok = held;
  return facts + ",\"continuationRejected\":" + boolean(rejected.has_value()) + ",\"ok\":" + boolean(held) + "}";
}

bool uploadListing(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  std::string facts = "{\"check\":\"uploadListing\",\"runs\":[";
  bool all = true;
  for (bool complete : {true, false}) {
    const auto directory = prefix + (complete ? "uploads-complete/" : "uploads-abort/");
    bool ok = false;
    try {
      facts += (complete ? "" : ",") + uploadListingRun(store, wait, directory, complete, ok);
    } catch (const kj::Exception& error) {
      facts += std::string(complete ? "" : ",") + "{\"action\":" + quote(complete ? "complete" : "abort") +
          ",\"error\":" + refusal(error).json() + ",\"ok\":false}";
    }
    all = all && ok;
    sweep(store, wait, directory);
  }
  std::cout << facts << "],\"ok\":" << boolean(all) << "}" << std::endl;
  return all;
}

kj::Promise<uint32_t> createKeys(ObjectStore& store, std::vector<std::string> keys) {
  uint32_t failures = 0;
  for (const auto& key : keys) {
    try {
      auto result = co_await store.createOnce(key, key);
      if (!result.created) ++failures;
    } catch (...) {
      ++failures;
    }
  }
  co_return failures;
}

kj::Promise<void> removeKeys(ObjectStore& store, std::vector<std::string> keys) {
  for (const auto& key : keys) {
    try {
      co_await store.remove(key);
    } catch (...) {}
  }
}

constexpr uint32_t WRITERS = 8, KEYS_PER_WRITER = 200, LISTING_PAGE = 100, LISTING_REPEATS = 20;

// A listing that starts after `startAfter` (an existing name or an absent one) returns exactly the names after it.
std::string suffix(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix,
    const std::vector<std::string>& sorted, const std::string& startAfter, bool& ok) {
  auto listed = listAll(store, wait, prefix, LISTING_PAGE, startAfter);
  std::vector<std::string> names;
  for (const auto& object : listed) names.push_back(object.key);
  const std::vector<std::string> expected(std::upper_bound(sorted.begin(), sorted.end(), startAfter), sorted.end());
  const bool exact = names == expected;
  ok = ok && exact;
  return "{\"startAfter\":" + quote(startAfter.substr(prefix.size())) + ",\"expected\":" + std::to_string(expected.size()) +
      ",\"listed\":" + std::to_string(names.size()) + ",\"exact\":" + boolean(exact) + "}";
}

// 5a. A listing started after the last create returned contains every created key, in byte order, over several pages,
// and continues strictly after an existing or an absent name.
bool listingAfterCreate(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  std::string facts = "{\"check\":\"listingAfterCreate\",\"writers\":" + std::to_string(WRITERS) + ",\"keysPerWriter\":" +
      std::to_string(KEYS_PER_WRITER) + ",\"pageSize\":" + std::to_string(LISTING_PAGE) + ",\"repeats\":[";
  bool all = true;
  for (uint32_t repeat = 0; repeat < LISTING_REPEATS; ++repeat) {
    const auto directory = prefix + "listing-" + std::to_string(repeat) + "/";
    // Decimal names without padding: byte order ("10" < "9") differs from numeric order. Half of them sit one level
    // deeper beside a sibling that sorts before the separator ("5-x/y" < "5/y" < "50/y"), so a store that lists
    // directory by directory shows up as well.
    std::vector<std::vector<std::string>> shares(WRITERS);
    std::vector<std::string> keys;
    for (uint32_t i = 0; i < WRITERS * KEYS_PER_WRITER; ++i) {
      keys.push_back(directory + std::to_string(i / 2) + (i % 2 ? "-x/y" : "/y"));
      shares[i % WRITERS].push_back(keys.back());
    }
    bool ok = false;
    std::string entry = "{\"repeat\":" + std::to_string(repeat);
    try {
      kj::Vector<kj::Promise<uint32_t>> writers;
      for (auto& share : shares) writers.add(createKeys(store, share));
      uint32_t failures = 0;
      for (auto count : kj::joinPromises(writers.releaseAsArray()).wait(wait)) failures += count;
      uint32_t pages = 0;
      auto listed = listAll(store, wait, directory, LISTING_PAGE, {}, &pages);
      auto sorted = keys;
      std::sort(sorted.begin(), sorted.end());
      bool order = true;
      std::set<std::string> unique;
      uint32_t duplicates = 0, unexpected = 0;
      for (size_t i = 0; i < listed.size(); ++i) {
        if (i > 0 && !(listed[i - 1].key < listed[i].key)) order = false;
        if (!unique.insert(listed[i].key).second) ++duplicates;
        if (!std::binary_search(sorted.begin(), sorted.end(), listed[i].key)) ++unexpected;
      }
      uint32_t missing = 0;
      for (const auto& key : sorted) if (!unique.contains(key)) ++missing;
      entry += ",\"created\":" + std::to_string(keys.size() - failures) + ",\"createFailures\":" + std::to_string(failures) +
          ",\"listed\":" + std::to_string(listed.size()) + ",\"pages\":" + std::to_string(pages) + ",\"missing\":" +
          std::to_string(missing) + ",\"unexpected\":" + std::to_string(unexpected) + ",\"duplicates\":" +
          std::to_string(duplicates) + ",\"byteOrder\":" + boolean(order);
      ok = failures == 0 && listed.size() == keys.size() && missing == 0 && unexpected == 0 && duplicates == 0 && order &&
          pages > 1;
      entry += ",\"afterExisting\":" + suffix(store, wait, directory, sorted, sorted[sorted.size() / 3], ok);
      // An absent name between existing ones ('-' sorts before every digit).
      entry += ",\"afterAbsent\":" + suffix(store, wait, directory, sorted, sorted[sorted.size() / 2] + "-", ok);
    } catch (const kj::Exception& error) {
      ok = false;
      entry += ",\"error\":" + refusal(error).json();
    }
    kj::Vector<kj::Promise<void>> removers;
    for (auto& share : shares) removers.add(removeKeys(store, share));
    kj::joinPromises(removers.releaseAsArray()).wait(wait);
    facts += (repeat ? "," : "") + entry + ",\"ok\":" + boolean(ok) + "}";
    all = all && ok;
  }
  std::cout << facts << "],\"ok\":" << boolean(all) << "}" << std::endl;
  return all;
}

// 5b. Through the configured endpoint, a listed name addresses exactly its own object and upload: empty segments,
// literal dot segments and percent text are neither resolved, collapsed nor decoded twice.
const std::vector<std::string> LITERAL_NAMES = {"a/./x", "a/../x", "a//x", "a/%2E/x", "a/%2E%2E/x", "a/x", "x"};

std::string uploadIdOf(const std::string& xml) {
  const auto open = xml.find("<UploadId>"), close = xml.find("</UploadId>");
  KJ_REQUIRE(open != std::string::npos && close != std::string::npos && close > open, "no upload id in the answer");
  std::string id = xml.substr(open + 10, close - open - 10), text;
  for (size_t i = 0; i < id.size(); ++i) {
    if (id[i] != '&') { text += id[i]; continue; }
    const auto end = id.find(';', i);
    KJ_REQUIRE(end != std::string::npos, "invalid upload id");
    const auto entity = id.substr(i + 1, end - i - 1);
    text += entity == "amp" ? '&' : entity == "lt" ? '<' : entity == "gt" ? '>' : entity == "quot" ? '"' : '\'';
    i = end;
  }
  return text;
}

// What a listing shows below the literal-name directory: every object (whose content it reads back) and every
// unfinished upload, by name. A failed listing of uploads is recorded, never guessed around.
struct LiteralInventory {
  std::vector<std::string> objects;  // names relative to the directory, in listing order
  std::map<std::string, std::string> reads;  // name -> "own", the name whose content it returned, or "missing"
  std::map<std::string, std::vector<std::string>> uploads;  // name -> ids, in listing order
  std::string uploadError;
  std::string json(const std::map<std::string, std::vector<std::string>>& ids) const {
    std::string read;
    for (const auto& [name, whose] : reads) read += std::string(read.empty() ? "" : ",") + quote(name) + ":" + quote(whose);
    // The ids a name lists, by the position they were started in (0 or 1; -1 for an id not started for that name).
    std::string kept;
    for (const auto& [name, list] : uploads) {
      std::string positions;
      auto started = ids.find(name);
      for (const auto& id : list) {
        long at = -1;
        if (started != ids.end()) {
          auto found = std::find(started->second.begin(), started->second.end(), id);
          if (found != started->second.end()) at = found - started->second.begin();
        }
        positions += std::string(positions.empty() ? "" : ",") + std::to_string(at);
      }
      kept += std::string(kept.empty() ? "" : ",") + quote(name) + ":[" + positions + "]";
    }
    return "{\"objects\":" + list(objects) + ",\"reads\":{" + read + "},\"uploads\":{" + kept + "},\"uploadError\":" +
        (uploadError.empty() ? "null" : quote(uploadError)) + "}";
  }
};

LiteralInventory inventory(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix,
    const std::map<std::string, std::string>& contents) {
  LiteralInventory result;
  for (const auto& object : listAll(store, wait, prefix)) {
    const auto name = object.key.substr(prefix.size());
    result.objects.push_back(name);
    auto read = store.probe(kj::HttpMethod::GET, prefix, {}, {}, object.key).wait(wait);
    std::string whose = read.status == 404 ? "missing" : "unknown";
    for (const auto& [owner, bytes] : contents)
      if (read.status == 200 && read.bytes == bytes) whose = owner == name ? "own" : owner;
    result.reads[name] = whose;
  }
  try {
    for (const auto& upload : listUploads(store, wait, prefix))
      result.uploads[upload.key.substr(prefix.size())].push_back(upload.uploadId);
  } catch (const kj::Exception& error) {
    result.uploads.clear();
    result.uploadError = describe(error);
  }
  return result;
}

// A refusal to create an unusual name (4xx) is allowed: the store never lists such a name, so no listed name can
// stand for it. The plain names must be accepted.
bool plainName(const std::string& name) { return name == "a/x" || name == "x"; }

struct LiteralFixture {
  std::map<std::string, std::string> objectRefused, uploadRefused;  // name -> "<status> <code>"
  std::map<std::string, std::vector<std::string>> ids;
  std::string json() const {
    auto map = [](const std::map<std::string, std::string>& values) {
      std::string text;
      for (const auto& [name, why] : values) text += std::string(text.empty() ? "" : ",") + quote(name) + ":" + quote(why);
      return "{" + text + "}";
    };
    return "{\"objectRefused\":" + map(objectRefused) + ",\"uploadRefused\":" + map(uploadRefused) + "}";
  }
};

// Each name an object of its own content and two uploads, through the endpoint as a listed name is sent.
LiteralFixture createFixture(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix,
    const std::map<std::string, std::string>& contents) {
  LiteralFixture fixture;
  auto refused = [](const ObjectResponse& response) {
    KJ_REQUIRE(response.status >= 400 && response.status < 500, "literal name request failed", response.status);
    return std::to_string(response.status) + " " + objectErrorCode(response.bytes);
  };
  for (const auto& name : LITERAL_NAMES) {
    auto put = store.probe(kj::HttpMethod::PUT, prefix, {}, contents.at(name), prefix + name).wait(wait);
    if (put.status != 200) fixture.objectRefused[name] = refused(put);
    for (int n = 0; n < 2; ++n) {
      auto started = store.probe(kj::HttpMethod::POST, prefix, {{"uploads", ""}}, {}, prefix + name).wait(wait);
      if (started.status != 200) {
        fixture.uploadRefused[name] = refused(started);
        break;
      }
      fixture.ids[name].push_back(uploadIdOf(started.bytes));
      startedUploads.emplace_back(prefix + name, fixture.ids[name].back());
    }
  }
  return fixture;
}

void resetFixture(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  for (const auto& [key, id] : startedUploads) {
    try {
      store.abortMultipart(key, id).wait(wait);
    } catch (const kj::Exception&) {}
  }
  startedUploads.clear();
  // Each name as it was sent, then whatever the listing names: a store whose listing fails is cleaned up too.
  for (const auto& name : LITERAL_NAMES) {
    try {
      store.probe(kj::HttpMethod::DELETE, prefix, {}, {}, prefix + name).wait(wait);
    } catch (const kj::Exception&) {}
  }
  try {
    for (const auto& object : listAll(store, wait, prefix)) store.removeListed(prefix, object.key).wait(wait);
  } catch (const kj::Exception&) {}
}

bool literalKeys(ObjectStore& store, kj::WaitScope& wait) {
  // An isolated data directory of its own: a namespace id nothing else uses.
  const auto prefix = "do/" + randomHex(32) + "/";
  const auto nonce = randomHex(8);
  std::map<std::string, std::string> contents;
  for (const auto& name : LITERAL_NAMES) contents[name] = "literal " + name + " " + nonce + "\n";
  std::string facts = "{\"check\":\"literalKeys\",\"names\":" + list(LITERAL_NAMES);
  bool all = true;
  try {
    // What the store takes: the names it creates, and those it refuses.
    auto fixture = createFixture(store, wait, prefix, contents);
    facts += ",\"create\":" + fixture.json();
    auto created = inventory(store, wait, prefix, contents);
    facts += ",\"created\":" + created.json(fixture.ids);
    std::vector<std::string> objectNames, uploadNames;
    for (const auto& name : LITERAL_NAMES) {
      if (!fixture.objectRefused.contains(name)) objectNames.push_back(name);
      if (!fixture.uploadRefused.contains(name)) uploadNames.push_back(name);
      if (plainName(name)) all = all && !fixture.objectRefused.contains(name) && !fixture.uploadRefused.contains(name);
    }
    std::sort(objectNames.begin(), objectNames.end());
    // Exactly the accepted names, each listed as itself, reading its own bytes, with both of its uploads.
    auto holds = [&](const LiteralInventory& seen, const std::string& removed, const std::string& abortedId) {
      std::vector<std::string> objects;
      for (const auto& name : objectNames) if (name != removed) objects.push_back(name);
      bool ok = seen.objects == objects && seen.uploadError.empty();
      for (const auto& [name, whose] : seen.reads) ok = ok && whose == "own";
      std::map<std::string, std::multiset<std::string>> expected, listed;
      for (const auto& name : uploadNames)
        for (const auto& id : fixture.ids[name]) if (id != abortedId) expected[name].insert(id);
      for (const auto& [name, ids] : seen.uploads) listed[name] = std::multiset<std::string>(ids.begin(), ids.end());
      return ok && listed == expected;
    };
    all = all && holds(created, {}, {});
    resetFixture(store, wait, prefix);
    facts += ",\"targets\":[";
    bool first = true;
    for (const auto& target : LITERAL_NAMES) {
      const bool object = std::find(objectNames.begin(), objectNames.end(), target) != objectNames.end();
      const bool upload = std::find(uploadNames.begin(), uploadNames.end(), target) != uploadNames.end();
      if (!object && !upload) continue;
      std::string entry = "{\"target\":" + quote(target);
      bool ok = false;
      try {
        // The fixture again for every target.
        fixture = createFixture(store, wait, prefix, contents);
        auto before = inventory(store, wait, prefix, contents);
        std::string removal = "skipped", abort = "skipped", abortedId;
        if (object) {
          removal = "ok";
          try {
            store.removeListed(prefix, prefix + target).wait(wait);
          } catch (const kj::Exception& error) {
            removal = describe(error);
          }
        }
        if (upload && !fixture.ids[target].empty()) {
          abortedId = fixture.ids[target][0];
          try {
            abort = store.abortMultipart(prefix + target, abortedId).wait(wait) ? "aborted" : "NoSuchUpload";
          } catch (const kj::Exception& error) {
            abort = describe(error);
          }
        }
        auto after = inventory(store, wait, prefix, contents);
        entry += ",\"before\":" + before.json(fixture.ids) + ",\"remove\":" + quote(removal) + ",\"abort\":" +
            quote(abort) + ",\"after\":" + after.json(fixture.ids);
        ok = holds(before, {}, {}) && (!object || removal == "ok") && (!upload || abort == "aborted") &&
            holds(after, object ? target : std::string(), abortedId);
      } catch (const kj::Exception& error) {
        entry += ",\"error\":" + refusal(error).json();
      }
      resetFixture(store, wait, prefix);
      facts += (first ? "" : ",") + entry + ",\"ok\":" + boolean(ok) + "}";
      first = false;
      all = all && ok;
    }
    facts += "]";
  } catch (const kj::Exception& error) {
    all = false;
    facts += ",\"error\":" + refusal(error).json();
  }
  resetFixture(store, wait, prefix);
  bool empty = false;
  try {
    empty = listAll(store, wait, prefix).empty();
  } catch (const kj::Exception&) {}
  std::cout << facts << ",\"emptyAfter\":" << boolean(empty) << ",\"ok\":" << boolean(all && empty) << "}" << std::endl;
  return all && empty;
}

// What a reader of the file sees: its bytes, its ETag and the listing's LastModified for it.
struct Observed {
  bool present = false;
  std::string sha256, etag;
  uint64_t lastModifiedMs = 0, storeDateMs = 0;
  std::string json() const {
    if (!present) return "null";
    return "{\"sha256\":" + quote(sha256) + ",\"etag\":" + quote(etag) + ",\"lastModifiedMs\":" +
        std::to_string(lastModifiedMs) + "}";
  }
  bool operator==(const Observed& other) const {
    return present == other.present && sha256 == other.sha256 && etag == other.etag && lastModifiedMs == other.lastModifiedMs;
  }
};

Observed observe(ObjectStore& store, kj::WaitScope& wait, const std::string& key) {
  Observed result;
  auto head = store.headObject(key).wait(wait);
  if (!head) return result;
  auto body = store.get(key).wait(wait);
  auto page = store.listPage(key, 1).wait(wait);
  result.present = body.status == 200 && !page.objects.empty() && page.objects.front().key == key;
  result.sha256 = objectSha256(body.bytes);
  result.etag = head->etag;
  result.lastModifiedMs = page.objects.empty() ? 0 : page.objects.front().lastModifiedUnixMs;
  result.storeDateMs = page.dateUnixMs;
  return result;
}

// 6. Completing an upload under an existing name is refused, with the winning id again or with another, and neither
// attempt changes the bytes, the ETag or the listing's LastModified; discarding the loser leaves the winner.
std::string multipartVariant(ObjectStore& store, kj::WaitScope& wait, const std::string& directory, bool equal,
    bool& ok, std::string& etagFacts) {
  const auto key = directory + "file";
  std::string facts = "{\"payloads\":" + quote(equal ? "equal" : "distinct");
  const auto winnerId = begin(store, wait, key);
  const auto loserId = begin(store, wait, key);
  const auto winnerParts = sendParts(store, wait, key, winnerId, {pattern(5 * MiB, 10), pattern(1024, 11)});
  const auto loserParts = sendParts(store, wait, key, loserId,
      {pattern(5 * MiB, equal ? 10 : 12), pattern(1024, equal ? 11 : 13)});
  store.completeMultipart(key, winnerId, winnerParts).wait(wait);
  auto winner = observe(store, wait, key);
  facts += ",\"first\":{\"status\":200},\"winner\":" + winner.json();
  // Wait for the store's clock to pass the second of the winner's LastModified: a rewrite would then show in it.
  uint64_t storeDate = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline) {
    storeDate = store.listPage(key, 1).wait(wait).dateUnixMs;
    if (storeDate / 1000 > winner.lastModifiedMs / 1000) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
  }
  facts += ",\"clockTick\":{\"lastModifiedMs\":" + std::to_string(winner.lastModifiedMs) + ",\"storeDateMs\":" +
      std::to_string(storeDate) + "}";
  bool held = winner.present && storeDate / 1000 > winner.lastModifiedMs / 1000;
  std::string attempts;
  for (bool again : {true, false}) {
    Refusal answer;
    bool refused = false;
    try {
      store.completeMultipart(key, again ? winnerId : loserId, again ? winnerParts : loserParts).wait(wait);
      answer.status = 200;
    } catch (const kj::Exception& error) {
      answer = refusal(error);
      refused = answer.status >= 400 && answer.status < 500;
    }
    auto after = observe(store, wait, key);
    attempts += std::string(again ? "" : ",") + "{\"upload\":" + quote(again ? "repeat" : "other") + ",\"refused\":" +
        boolean(refused) + ",\"status\":" + std::to_string(answer.status) + ",\"code\":" + quote(answer.code) +
        ",\"after\":" + after.json() + "}";
    held = held && refused && after == winner;
  }
  facts += ",\"attempts\":[" + attempts + "]";
  const bool present = store.headObject(key).wait(wait).has_value();
  std::string discard;
  try {
    discard = store.abortMultipart(key, loserId).wait(wait) ? "aborted" : "NoSuchUpload";
  } catch (const kj::Exception& error) {
    discard = describe(error);
  }
  auto final = observe(store, wait, key);
  facts += ",\"present\":" + std::string(boolean(present)) + ",\"discard\":" + quote(discard) + ",\"final\":" + final.json();
  held = held && present && (discard == "aborted" || discard == "NoSuchUpload") && final == winner;
  // Informational (7): the completed upload's ETag, read twice.
  auto again = store.headObject(key).wait(wait);
  if (!equal) etagFacts = "{\"etag\":" + quote(winner.etag) + ",\"stableAcrossReads\":" +
      boolean(again && again->etag == winner.etag) + "}";
  // Abandon whatever is left: the winner's id once more, then anything a listing still shows.
  for (const auto& id : {winnerId, loserId}) {
    try {
      store.abortMultipart(key, id).wait(wait);
    } catch (const kj::Exception&) {}
  }
  ok = held;
  return facts + ",\"ok\":" + boolean(held) + "}";
}

bool multipartCreateIfAbsent(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix, std::string& etagFacts) {
  std::string facts = "{\"check\":\"multipartCreateIfAbsent\",\"variants\":[";
  bool all = true;
  for (bool equal : {false, true}) {
    const auto directory = prefix + (equal ? "multipart-equal/" : "multipart-distinct/");
    bool ok = false;
    try {
      facts += (equal ? "," : "") + multipartVariant(store, wait, directory, equal, ok, etagFacts);
    } catch (const kj::Exception& error) {
      facts += std::string(equal ? "," : "") + "{\"payloads\":" + quote(equal ? "equal" : "distinct") + ",\"error\":" +
          refusal(error).json() + ",\"ok\":false}";
    }
    all = all && ok;
    sweep(store, wait, directory);
  }
  std::cout << facts << "],\"ok\":" << boolean(all) << "}" << std::endl;
  return all;
}

// 7. Informational: whether the bucket takes a rule that expires unfinished uploads. Tried only on a bucket without a
// lifecycle configuration (a new one would replace the operator's), limited to check/, and removed again.
void storeFacts(ObjectStore& store, kj::WaitScope& wait, const std::string& etagFacts) {
  std::string lifecycle;
  try {
    auto existing = store.probe(kj::HttpMethod::GET, "", {{"lifecycle", ""}}).wait(wait);
    if (existing.status == 200) {
      lifecycle = "{\"result\":\"skipped\",\"reason\":\"the bucket has a lifecycle configuration\"}";
    } else if (existing.status != 404) {
      lifecycle = "{\"result\":\"unknown\",\"readStatus\":" + std::to_string(existing.status) + ",\"code\":" +
          quote(objectErrorCode(existing.bytes)) + "}";
    } else {
      const std::string rule = "<LifecycleConfiguration><Rule><ID>coworkerd-check-unfinished-uploads</ID>"
          "<Filter><Prefix>check/</Prefix></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload>"
          "<DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>";
      auto put = store.probe(kj::HttpMethod::PUT, "", {{"lifecycle", ""}}, rule, {}, true).wait(wait);
      bool readBack = false;
      if (put.status == 200) {
        auto read = store.probe(kj::HttpMethod::GET, "", {{"lifecycle", ""}}).wait(wait);
        readBack = read.status == 200 && read.bytes.find("AbortIncompleteMultipartUpload") != std::string::npos;
        store.probe(kj::HttpMethod::DELETE, "", {{"lifecycle", ""}}).wait(wait);
      }
      lifecycle = "{\"result\":" + quote(put.status == 200 ? "accepted" : "refused") + ",\"putStatus\":" +
          std::to_string(put.status) + ",\"code\":" + quote(objectErrorCode(put.bytes)) + ",\"readBack\":" +
          boolean(readBack) + "}";
    }
  } catch (const kj::Exception& error) {
    lifecycle = "{\"result\":\"unknown\",\"error\":" + refusal(error).json() + "}";
  }
  std::cout << "{\"check\":\"storeFacts\",\"lifecycleRule\":" << lifecycle << ",\"multipartEtag\":"
      << (etagFacts.empty() ? "null" : etagFacts) << "}" << std::endl;
}
}  // namespace

const std::vector<std::string>& dataFormatCheckNames() {
  static const std::vector<std::string> names = {"largeCreate", "rangeIfMatch", "abortedUpload", "uploadListing",
      "listingAfterCreate", "literalKeys", "multipartCreateIfAbsent", "storeFacts"};
  return names;
}

std::string runDataFormatChecks(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix,
    const std::set<std::string>& selected) {
  std::string results, failed;
  auto record = [&](const std::string& name, bool ok) {
    results += "," + quote(name) + ":" + boolean(ok);
    if (!ok) failed += std::string(failed.empty() ? "" : ",") + quote(name);
  };
  auto wanted = [&](const char* name) { return selected.contains(name); };
  std::string etagFacts;
  if (wanted("largeCreate")) record("largeCreate", largeCreate(store, wait, prefix));
  if (wanted("rangeIfMatch")) record("rangeIfMatch", rangeIfMatch(store, wait, prefix));
  if (wanted("abortedUpload")) record("abortedUpload", abortedUpload(store, wait, prefix));
  if (wanted("uploadListing")) record("uploadListing", uploadListing(store, wait, prefix));
  if (wanted("listingAfterCreate")) record("listingAfterCreate", listingAfterCreate(store, wait, prefix));
  if (wanted("literalKeys")) record("literalKeys", literalKeys(store, wait));
  if (wanted("multipartCreateIfAbsent"))
    record("multipartCreateIfAbsent", multipartCreateIfAbsent(store, wait, prefix, etagFacts));
  if (wanted("storeFacts")) storeFacts(store, wait, etagFacts);
  return "{\"failed\":[" + failed + "]" + results + ",\"ok\":" + boolean(failed.empty()) + "}";
}
}  // namespace coworkerd
