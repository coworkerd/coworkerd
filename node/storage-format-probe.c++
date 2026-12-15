#include "data/commit-guard.h"
#include "json.h"
#include "object-store.h"
#include "storage-format-probe.h"

#include <kj/debug.h>
#include <openssl/rand.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <thread>

namespace coworkerd {
// The object-store behaviours the 0.7 data format relies on (docs/durable-data-format.md section 12), checked through
// the client the format's modules use (common/object-store.h) and its shared listing guard (ListingProgress). Each check
// prints one JSON line of facts, which the storage acceptance judges again (tests/cluster/storage/format-probe.mjs),
// and returns whether it held. Every check works below a directory of its own, removes what it made there and reports
// whether that removal left the directory empty.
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

// The answers S3 gives when it refuses the operation under test, by status and code. Throttling (429, 503 SlowDown),
// timeouts, authorisation failures and server errors are no evidence of such a refusal.
using Answers = std::vector<std::pair<uint, std::string>>;
const Answers ABORTED_UPLOAD_REFUSED = {{404, "NoSuchUpload"}};
const Answers EXISTING_NAME_REFUSED = {{412, "PreconditionFailed"}, {409, "ConditionalRequestConflict"}};
// The winner's own id once more: the store may also no longer know that upload.
const Answers REPEAT_REFUSED = {{412, "PreconditionFailed"}, {409, "ConditionalRequestConflict"}, {404, "NoSuchUpload"}};
// A continuation from the marker of an upload that is gone (decision 127): a generic 400 or any 404. "*" is any code.
const Answers CONTINUATION_REFUSED = {{400, "InvalidArgument"}, {400, "InvalidRequest"}, {404, "*"}};
// A spelling the key builders never produce, refused as such or with its path normalised so that it no longer matches
// the signature (decision 126).
const Answers NAME_REFUSED = {{400, "InvalidArgument"}, {400, "InvalidRequest"}, {403, "SignatureDoesNotMatch"}};
bool refusedAs(uint status, const std::string& code, const Answers& answers) {
  for (const auto& [refusedStatus, refusedCode] : answers)
    if (status == refusedStatus && (refusedCode == "*" || code == refusedCode)) return true;
  return false;
}

// What removing a check's leftovers did: the requests that failed (an upload already gone is no failure), and whether
// listings of the objects and of the unfinished uploads below its directory then came back empty.
struct Cleanup {
  uint32_t failures = 0;
  std::string error;
  bool empty = true;
  void failed(const kj::Exception& exception) { failed(describe(exception)); }
  void failed(const std::string& what) {
    if (failures++ == 0) error = what;
  }
  bool ok() const { return failures == 0 && empty; }
  std::string json() const {
    return "{\"failures\":" + std::to_string(failures) + ",\"error\":" + (error.empty() ? "null" : quote(error)) +
        ",\"empty\":" + boolean(empty) + "}";
  }
};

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

// Removes what a check left below its directory (a random name of this run's: nothing else is there): the uploads it
// started, then whatever the listings of unfinished uploads and of objects show. Both listings must then be empty.
void sweep(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix, Cleanup& cleanup) {
  for (const auto& [key, id] : startedUploads) {
    try {
      store.abortMultipart(key, id).wait(wait);
    } catch (const kj::Exception& error) {
      cleanup.failed(error);
    }
  }
  startedUploads.clear();
  try {
    for (const auto& upload : listUploads(store, wait, prefix)) store.abortMultipart(upload.key, upload.uploadId).wait(wait);
    for (const auto& object : listAll(store, wait, prefix)) store.remove(object.key).wait(wait);
  } catch (const kj::Exception& error) {
    cleanup.failed(error);
  }
  bool empty = false;
  try {
    empty = listUploads(store, wait, prefix).empty() && listAll(store, wait, prefix).empty();
  } catch (const kj::Exception& error) {
    cleanup.failed(error);
  }
  cleanup.empty = cleanup.empty && empty;
}

// The listing's entry for exactly `key`: a scan below it under the shared guard, past empty pages.
std::optional<ListedObject> listedEntry(ObjectStore& store, kj::WaitScope& wait, const std::string& key) {
  for (auto& object : listAll(store, wait, key)) if (object.key == key) return std::move(object);
  return std::nullopt;
}

// Waits (at most 10 s) until the store's clock, read from a listing's Date, is past the second of `unixMs`: a later
// write would then show in a LastModified. Returns the last Date read.
uint64_t waitPastSecond(ObjectStore& store, kj::WaitScope& wait, const std::string& key, uint64_t unixMs) {
  uint64_t storeDate = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline) {
    storeDate = store.listPage(key, 1).wait(wait).dateUnixMs;
    if (storeDate / 1000 > unixMs / 1000) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
  }
  return storeDate;
}

std::string tick(uint64_t lastModifiedMs, uint64_t storeDateMs) {
  return "{\"lastModifiedMs\":" + std::to_string(lastModifiedMs) + ",\"storeDateMs\":" + std::to_string(storeDateMs) + "}";
}

constexpr uint64_t MiB = 1024 * 1024;

// 1. A create-if-absent of the largest encoded small log in one request, refused the second time without a change:
// the length, the bytes, the ETag and the listing's LastModified, the second create sent once the store's clock has
// passed the first one's second.
bool largeCreate(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  const uint64_t size = data::DEFAULT_ENCODED_SMALL_LOG_LIMIT;
  const auto directory = prefix + "large/", key = directory + "log";
  std::string facts = "{\"check\":\"largeCreate\",\"bytes\":" + std::to_string(size);
  bool ok = false;
  try {
    const auto original = pattern(size, 1);
    auto first = store.createOnce(key, original).wait(wait);
    facts += ",\"first\":{\"status\":" + std::to_string(first.status) + ",\"created\":" + boolean(first.created) + "}";
    auto before = store.headObject(key).wait(wait);
    auto listedBefore = listedEntry(store, wait, key);
    const uint64_t modifiedBefore = listedBefore ? listedBefore->lastModifiedUnixMs : 0;
    const auto storeDate = waitPastSecond(store, wait, key, modifiedBefore);
    facts += ",\"clockTick\":" + tick(modifiedBefore, storeDate);
    auto second = store.createOnce(key, pattern(size, 2)).wait(wait);
    facts += ",\"second\":{\"status\":" + std::to_string(second.status) + ",\"created\":" + boolean(second.created) + "}";
    auto after = store.headObject(key).wait(wait);
    auto listedAfter = listedEntry(store, wait, key);
    const uint64_t modifiedAfter = listedAfter ? listedAfter->lastModifiedUnixMs : 0;
    const bool etagUnchanged = before && after && before->etag == after->etag;
    facts += ",\"lengthBefore\":" + std::to_string(before ? before->size : 0) + ",\"lengthAfter\":" +
        std::to_string(after ? after->size : 0) + ",\"etagUnchanged\":" + boolean(etagUnchanged) +
        ",\"lastModifiedBefore\":" + std::to_string(modifiedBefore) + ",\"lastModifiedAfter\":" +
        std::to_string(modifiedAfter);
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
        before && after && before->size == size && after->size == size && etagUnchanged && match &&
        modifiedBefore > 0 && storeDate / 1000 > modifiedBefore / 1000 && modifiedAfter == modifiedBefore;
  } catch (const kj::Exception& error) {
    facts += ",\"error\":" + refusal(error).json();
  }
  Cleanup cleanup;
  sweep(store, wait, directory, cleanup);
  std::cout << facts << ",\"cleanup\":" << cleanup.json() << ",\"ok\":" << boolean(ok && cleanup.ok()) << "}" << std::endl;
  return ok && cleanup.ok();
}

// 2. A ranged read with If-Match is refused once the object changed, never answered with the new bytes.
bool rangeIfMatch(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  const auto directory = prefix + "range/", key = directory + "object";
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
  Cleanup cleanup;
  sweep(store, wait, directory, cleanup);
  std::cout << facts << ",\"cleanup\":" << cleanup.json() << ",\"ok\":" << boolean(ok && cleanup.ok()) << "}" << std::endl;
  return ok && cleanup.ok();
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
      refused = refusedAs(answer.status, answer.code, ABORTED_UPLOAD_REFUSED);
    }
    facts += ",\"complete\":{\"refused\":" + std::string(boolean(refused)) + ",\"status\":" + std::to_string(answer.status) +
        ",\"code\":" + quote(answer.code) + "}";
    const bool exists = store.headObject(key).wait(wait).has_value();
    facts += ",\"keyExists\":" + std::string(boolean(exists));
    ok = aborted && refused && !exists;
  } catch (const kj::Exception& error) {
    facts += ",\"error\":" + refusal(error).json();
  }
  Cleanup cleanup;
  sweep(store, wait, directory, cleanup);
  std::cout << facts << ",\"cleanup\":" << cleanup.json() << ",\"ok\":" << boolean(ok && cleanup.ok()) << "}" << std::endl;
  return ok && cleanup.ok();
}

// 4. Unfinished uploads can be listed by prefix, one per page, and the returned marker pair continues by order (decision
// 41): after the first listed upload completed, after it was discarded, and while it is still outstanding. The pair is
// an opaque cursor (decision 128): it may follow empty pages and need not name the listed upload, and nothing acts on
// the upload it names. Every later upload outstanding throughout is listed, the second id of the same key included.
// Only the first continuation from a pair that names the removed upload may be refused (decision 127): with the
// identical request answered just before the removal, the same refusal again on a second attempt, and a fresh scan that
// misses only that upload.
std::string uploadListingRun(ObjectStore& store, kj::WaitScope& wait, const std::string& directory,
    const std::string& action, bool& ok) {
  std::map<std::pair<std::string, std::string>, std::string> labels;
  std::map<std::string, std::pair<std::string, std::vector<std::string>>> uploads;  // label -> id, part ETags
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
  std::string facts = "{\"action\":" + quote(action) + ",\"uploads\":" + list(order);
  // From the start to the first page that lists an upload: that upload is the one acted on, never the pair.
  ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
  MultipartPage first;
  uint32_t leadPages = 0;
  std::string key, id;
  for (;;) {
    first = store.listMultipartPage(directory, key, id, 1).wait(wait);
    progress.advance(first.nextKey, first.nextUploadId);
    if (!first.uploads.empty() || first.nextKey.empty()) break;
    ++leadPages;
    key = first.nextKey;
    id = first.nextUploadId;
  }
  std::vector<std::string> firstPage;
  for (const auto& upload : first.uploads) firstPage.push_back(label(upload.key, upload.uploadId));
  const auto target = firstPage.size() == 1 ? firstPage[0] : std::string();
  const bool namesTarget = !target.empty() && first.nextKey == first.uploads[0].key &&
      first.nextUploadId == first.uploads[0].uploadId;
  facts += ",\"leadPages\":" + std::to_string(leadPages) + ",\"firstPage\":" + list(firstPage) + ",\"pair\":" +
      (first.nextKey.empty() ? "null" : quote(label(first.nextKey, first.nextUploadId))) + ",\"pairNamesTarget\":" +
      boolean(namesTarget);
  // The identical continuation request, answered before the removal.
  std::optional<Refusal> controlFailure;
  if (!first.nextKey.empty()) {
    try {
      store.listMultipartPage(directory, first.nextKey, first.nextUploadId, 1).wait(wait);
    } catch (const kj::Exception& error) {
      controlFailure = refusal(error);
    }
  }
  facts += ",\"control\":" + (controlFailure ? controlFailure->json() : std::string(first.nextKey.empty() ? "null" : "\"ok\""));
  std::string result = "none";
  if (!target.empty() && target != "unknown" && action != "keep") {
    const auto targetKey = directory + target.substr(0, target.find('/'));
    const auto& [targetId, etags] = uploads[target];
    if (action == "complete") {
      store.completeMultipart(targetKey, targetId, etags).wait(wait);
      result = "completed";
    } else {
      result = store.abortMultipart(targetKey, targetId).wait(wait) ? "aborted" : "NoSuchUpload";
    }
  }
  facts += ",\"actionResult\":" + quote(result);
  // The continuation: its pages, then how it ended. `failure` is a request the store answered with an error status,
  // and `repeat` the store's answer to the identical request sent once more; `guard` the client's own check or a request
  // without an answer. Each returned pair passes the guard before its page is used.
  std::string pages, guard;
  std::vector<std::string> listed;
  std::optional<Refusal> failure, repeat;
  uint32_t pageCount = 0;
  key = first.nextKey;
  id = first.nextUploadId;
  while (!key.empty()) {
    MultipartPage page;
    try {
      page = store.listMultipartPage(directory, key, id, 1).wait(wait);
    } catch (const kj::Exception& error) {
      auto answer = refusal(error);
      if (answer.status == 0) {
        guard = answer.error;
        break;
      }
      failure = answer;
      if (pageCount == 0) {
        try {
          store.listMultipartPage(directory, key, id, 1).wait(wait);
          repeat = Refusal{200, "", ""};
        } catch (const kj::Exception& again) {
          repeat = refusal(again);
        }
      }
      break;
    }
    try {
      progress.advance(page.nextKey, page.nextUploadId);
    } catch (const kj::Exception& error) {
      guard = describe(error);
      break;
    }
    ++pageCount;
    std::vector<std::string> names;
    for (const auto& upload : page.uploads) names.push_back(label(upload.key, upload.uploadId));
    for (const auto& name : names) listed.push_back(name);
    pages += std::string(pages.empty() ? "" : ",") + "{\"uploads\":" + list(names) + ",\"marker\":" +
        (page.nextKey.empty() ? "null" : quote(label(page.nextKey, page.nextUploadId))) + "}";
    key = std::move(page.nextKey);
    id = std::move(page.nextUploadId);
  }
  const bool rejected = failure && action != "keep" && pageCount == 0 && namesTarget && !controlFailure &&
      refusedAs(failure->status, failure->code, CONTINUATION_REFUSED) && repeat &&
      repeat->status == failure->status && repeat->code == failure->code;
  facts += ",\"pages\":[" + pages + "],\"failure\":" + (failure ? failure->json() : "null") + ",\"repeat\":" +
      (repeat ? repeat->json() : "null") + ",\"guard\":" + (guard.empty() ? "null" : quote(guard)) +
      ",\"continuationRejected\":" + boolean(rejected);
  // A new scan from the start, whatever the continuation did.
  std::vector<std::string> fresh;
  std::string freshError;
  try {
    for (const auto& upload : listUploads(store, wait, directory)) fresh.push_back(label(upload.key, upload.uploadId));
  } catch (const kj::Exception& error) {
    freshError = describe(error);
  }
  facts += ",\"freshScan\":" + (freshError.empty() ? list(fresh) : std::string("null")) + ",\"freshScanError\":" +
      (freshError.empty() ? "null" : quote(freshError));
  // The later uploads: every one but the first listed. The survivors: the later ones, and the first listed too while it
  // is kept.
  std::multiset<std::string> later(order.begin(), order.end()), seen(listed.begin(), listed.end());
  later.erase(target);
  auto survivors = later;
  if (action == "keep") survivors.insert(target);
  const auto expectedResult = action == "complete" ? "completed" : action == "abort" ? "aborted" : "none";
  bool held = !target.empty() && target != "unknown" && !first.nextKey.empty() && !controlFailure && guard.empty() &&
      result == expectedResult && freshError.empty() && std::multiset<std::string>(fresh.begin(), fresh.end()) == survivors;
  held = held && (rejected || (!failure && seen == later));
  ok = held;
  return facts + ",\"ok\":" + boolean(held) + "}";
}

bool uploadListing(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  std::string facts = "{\"check\":\"uploadListing\",\"runs\":[";
  bool all = true;
  Cleanup cleanup;
  bool firstRun = true;
  for (const std::string action : {"complete", "abort", "keep"}) {
    const auto directory = prefix + "uploads-" + action + "/";
    bool ok = false;
    try {
      facts += (firstRun ? "" : ",") + uploadListingRun(store, wait, directory, action, ok);
    } catch (const kj::Exception& error) {
      facts += std::string(firstRun ? "" : ",") + "{\"action\":" + quote(action) + ",\"error\":" + refusal(error).json() +
          ",\"ok\":false}";
    }
    firstRun = false;
    all = all && ok;
    sweep(store, wait, directory, cleanup);
  }
  std::cout << facts << "],\"cleanup\":" << cleanup.json() << ",\"ok\":" << boolean(all && cleanup.ok()) << "}"
      << std::endl;
  return all && cleanup.ok();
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

kj::Promise<void> removeKeys(ObjectStore& store, std::vector<std::string> keys, Cleanup& cleanup) {
  for (const auto& key : keys) {
    try {
      co_await store.remove(key);
    } catch (const kj::Exception& error) {
      cleanup.failed(error);
    }
  }
}

// The SHA-256 of names relative to a directory, each followed by a newline, in the order given: the reader derives the
// names a listing must return and compares them by this digest.
std::string namesSha256(const std::vector<std::string>& names, size_t from) {
  std::string text;
  for (const auto& name : names) text += name.substr(from) + "\n";
  return objectSha256(text);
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
      ",\"listed\":" + std::to_string(names.size()) + ",\"sha256\":" + quote(namesSha256(names, prefix.size())) +
      ",\"exact\":" + boolean(exact) + "}";
}

// 5a. A listing started after the last create returned contains every created key, in byte order, over several pages,
// and continues strictly after an existing or an absent name.
bool listingAfterCreate(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  std::string facts = "{\"check\":\"listingAfterCreate\",\"writers\":" + std::to_string(WRITERS) + ",\"keysPerWriter\":" +
      std::to_string(KEYS_PER_WRITER) + ",\"pageSize\":" + std::to_string(LISTING_PAGE) + ",\"repeats\":[";
  bool all = true;
  Cleanup cleanup;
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
      // Reported before the listing: a listing that fails leaves the count of failed creates standing on its own.
      entry += ",\"created\":" + std::to_string(keys.size() - failures) + ",\"createFailures\":" + std::to_string(failures);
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
      std::vector<std::string> names;
      for (const auto& object : listed) names.push_back(object.key);
      entry += ",\"sha256\":" + quote(namesSha256(names, directory.size()));
      entry += ",\"listed\":" + std::to_string(listed.size()) + ",\"pages\":" + std::to_string(pages) + ",\"missing\":" +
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
    for (auto& share : shares) removers.add(removeKeys(store, share, cleanup));
    kj::joinPromises(removers.releaseAsArray()).wait(wait);
    sweep(store, wait, directory, cleanup);
    facts += (repeat ? "," : "") + entry + ",\"ok\":" + boolean(ok) + "}";
    all = all && ok;
  }
  std::cout << facts << "],\"cleanup\":" << cleanup.json() << ",\"ok\":" << boolean(all && cleanup.ok()) << "}"
      << std::endl;
  return all && cleanup.ok();
}

// 5b. Through the configured endpoint, a listed name addresses exactly its own object and upload: empty segments,
// literal dot segments and percent text are neither resolved, collapsed nor decoded twice. The names live in the run's
// own directory below check/, outside every data directory, so no sweep of unregistered namespaces (bucket-format.md
// section 5) reaches them.
const std::vector<std::string> LITERAL_NAMES = {"a/./x", "a/../x", "a//x", "a/%2E/x", "a/%2E%2E/x", "a/x", "x"};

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

// Whether the key builders can produce a spelling below a data directory (node/data/keys.c++, common/state/keys.c++):
// their segments are never empty, never "." or "..", and hold only lowercase letters, digits, '.' and '-'. Such a
// spelling must be created and read back literally. Another may be refused explicitly (decision 126): the store then
// never lists it, so no listed name stands for it.
bool builderSpelling(const std::string& name) {
  size_t start = 0;
  for (;;) {
    const auto end = std::min(name.find('/', start), name.size());
    const auto segment = name.substr(start, end - start);
    if (segment.empty() || segment == "." || segment == ".." ||
        segment.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789.-") != std::string::npos) return false;
    if (end == name.size()) return true;
    start = end + 1;
  }
}

// A refused create of one spelling: the store's answer, its answer to the identical request sent once more, and the
// same operation on the ordinary names `a/x` and `x` just before and just after ("ok", else what failed). For an object,
// also whether `a/x` and `x` still read their own bytes after both refused requests, before the control rewrites them.
struct NameRefusal {
  std::string answer, repeat, controlBefore, controlAfter, neighbours = "ok";
  // An explicit refusal of the spelling alone: a listed answer, the same again, both controls served and the
  // neighbours unchanged.
  bool qualifies() const {
    const auto space = answer.find(' ');
    const auto status = space == std::string::npos ? 0 : std::stoul(answer.substr(0, space));
    return refusedAs(status, space == std::string::npos ? "" : answer.substr(space + 1), NAME_REFUSED) &&
        repeat == answer && controlBefore == "ok" && controlAfter == "ok" && neighbours == "ok";
  }
  std::string json() const {
    return "{\"answer\":" + quote(answer) + ",\"repeat\":" + quote(repeat) + ",\"controlBefore\":" +
        quote(controlBefore) + ",\"controlAfter\":" + quote(controlAfter) + ",\"neighbours\":" + quote(neighbours) + "}";
  }
};

struct LiteralFixture {
  std::map<std::string, NameRefusal> objectRefused, uploadRefused;
  std::map<std::string, std::vector<std::string>> ids;
  std::string json() const {
    auto map = [](const std::map<std::string, NameRefusal>& values) {
      std::string text;
      for (const auto& [name, why] : values) text += std::string(text.empty() ? "" : ",") + quote(name) + ":" + why.json();
      return "{" + text + "}";
    };
    return "{\"objectRefused\":" + map(objectRefused) + ",\"uploadRefused\":" + map(uploadRefused) + "}";
  }
  // Every refusal an explicit one of a spelling the builders never produce.
  bool refusalsQualify() const {
    for (const auto* refused : {&objectRefused, &uploadRefused})
      for (const auto& [name, why] : *refused) if (builderSpelling(name) || !why.qualifies()) return false;
    return true;
  }
  // The same names refused with the same answers, and two uploads for every other name.
  bool sameAs(const LiteralFixture& other) const {
    auto answers = [](const std::map<std::string, NameRefusal>& values) {
      std::map<std::string, std::string> result;
      for (const auto& [name, why] : values) result[name] = why.answer;
      return result;
    };
    bool same = answers(objectRefused) == answers(other.objectRefused) &&
        answers(uploadRefused) == answers(other.uploadRefused);
    for (const auto& name : LITERAL_NAMES)
      if (!uploadRefused.contains(name)) same = same && ids.contains(name) && ids.at(name).size() == 2;
    return same;
  }
};

std::string answerOf(const ObjectResponse& response) {
  return std::to_string(response.status) + " " + objectErrorCode(response.bytes);
}

// A listed name's object removed, or one of its uploads discarded, sent the way the client sends a listed name
// (ObjectStore::removeListed and abortMultipart encode it alike): "ok", "absent" (404 NoSuchKey), "aborted",
// "NoSuchUpload", or the store's answer.
std::string removeName(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix, const std::string& key) {
  auto gone = store.probe(kj::HttpMethod::DELETE, prefix, {}, {}, key).wait(wait);
  if (gone.status == 204 || gone.status == 200) return "ok";
  return gone.status == 404 && objectErrorCode(gone.bytes) == "NoSuchKey" ? "absent" : answerOf(gone);
}
std::string abortName(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix, const std::string& key,
    const std::string& id) {
  auto gone = store.probe(kj::HttpMethod::DELETE, prefix, {{"uploadId", id}}, {}, key).wait(wait);
  if (gone.status == 204) return "aborted";
  return gone.status == 404 && objectErrorCode(gone.bytes) == "NoSuchUpload" ? "NoSuchUpload" : answerOf(gone);
}

// Each name an object of its own content and two uploads, through the endpoint as a listed name is sent. An upload
// id is read as the client reads its own initiations. A refused create of a spelling the builders never produce is sent
// once more, between the same operation on `a/x` and `x` before and after. Fills `fixture` as it goes: what was refused
// before a failure stays reported.
void createFixture(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix,
    const std::map<std::string, std::string>& contents, LiteralFixture& fixture) {
  const std::vector<std::string> controls = {"a/x", "x"};
  auto initiate = [&](const std::string& name) {
    return store.probe(kj::HttpMethod::POST, prefix, {{"uploads", ""}}, {}, prefix + name).wait(wait);
  };
  auto idOf = [&](const ObjectResponse& started, const std::string& name) {
    try {
      return multipartInitiationId(started, store.config().bucket, prefix + name);
    } catch (const kj::Exception&) {
      // An upload the store started under another name, or without an id: no listed name stands for this one.
      throw kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__,
          kj::str("the initiation of ", name.c_str(), " was answered for another name or without an id"));
    }
  };
  // The same operation on each ordinary name: its object rewritten with its own bytes, or an upload started and
  // discarded again. "ok" when every one is served, else the first name with its answer.
  auto controlled = [&](bool object) -> std::string {
    for (const auto& control : controls) {
      std::string result;
      try {
        if (object) {
          auto put = store.probe(kj::HttpMethod::PUT, prefix, {}, contents.at(control), prefix + control).wait(wait);
          result = put.status == 200 ? "ok" : answerOf(put);
        } else {
          auto started = initiate(control);
          if (started.status != 200) {
            result = answerOf(started);
          } else {
            const auto gone = abortName(store, wait, prefix, prefix + control, idOf(started, control));
            result = gone == "aborted" ? "ok" : "the discard answered " + gone;
          }
        }
      } catch (const kj::Exception& error) {
        result = describe(error);
      }
      if (result != "ok") return control + ": " + result;
    }
    return "ok";
  };
  // Whether `a/x` and `x` still read the bytes the control gave them ("ok", else the first that does not).
  auto neighboursKept = [&]() -> std::string {
    for (const auto& control : controls) {
      try {
        auto read = store.probe(kj::HttpMethod::GET, prefix, {}, {}, prefix + control).wait(wait);
        if (read.status != 200) return control + ": " + answerOf(read);
        if (read.bytes != contents.at(control)) return control + ": other bytes";
      } catch (const kj::Exception& error) {
        return control + ": " + describe(error);
      }
    }
    return "ok";
  };
  for (const auto& name : LITERAL_NAMES) {
    const bool unusual = !builderSpelling(name);
    auto before = unusual ? controlled(true) : "ok";
    auto put = store.probe(kj::HttpMethod::PUT, prefix, {}, contents.at(name), prefix + name).wait(wait);
    if (put.status != 200) {
      auto& why = fixture.objectRefused[name] = NameRefusal{answerOf(put), "", before, ""};
      if (unusual) {
        why.repeat = answerOf(store.probe(kj::HttpMethod::PUT, prefix, {}, contents.at(name), prefix + name).wait(wait));
        why.neighbours = neighboursKept();
        why.controlAfter = controlled(true);
      }
    }
    for (int n = 0; n < 2; ++n) {
      before = unusual ? controlled(false) : "ok";
      auto started = initiate(name);
      if (started.status != 200) {
        auto& why = fixture.uploadRefused[name] = NameRefusal{answerOf(started), "", before, ""};
        if (unusual) {
          auto again = initiate(name);
          why.repeat = answerOf(again);
          if (again.status == 200) startedUploads.emplace_back(prefix + name, idOf(again, name));
          why.controlAfter = controlled(false);
        }
        break;
      }
      const auto id = idOf(started, name);
      fixture.ids[name].push_back(id);
      startedUploads.emplace_back(prefix + name, id);
    }
  }
}

// Removes the fixture by its own names only: the uploads it started, each name as it was sent, and a listed name only
// when it is one of the fixture's (a store that rewrites a name stores it under another of them). A request that is not
// served is a cleanup failure, except a DELETE of a name the store refused when the fixture was built (`refused`).
void resetFixture(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix,
    const std::map<std::string, NameRefusal>& refused, Cleanup& cleanup) {
  auto attempt = [&](const std::string& what, auto&& request, std::initializer_list<const char*> served) {
    try {
      const auto answer = request();
      if (std::find(served.begin(), served.end(), answer) == served.end()) cleanup.failed(what + ": " + answer);
    } catch (const kj::Exception& error) {
      cleanup.failed(error);
    }
  };
  for (const auto& [key, id] : startedUploads)
    attempt(key.substr(prefix.size()), [&] { return abortName(store, wait, prefix, key, id); }, {"aborted", "NoSuchUpload"});
  startedUploads.clear();
  // A DELETE of an absent name is served as well; the listing below shows whether anything stayed.
  for (const auto& name : LITERAL_NAMES) {
    if (refused.contains(name)) {
      try { removeName(store, wait, prefix, prefix + name); } catch (const kj::Exception&) {}
    } else {
      attempt(name, [&] { return removeName(store, wait, prefix, prefix + name); }, {"ok", "absent"});
    }
  }
  auto own = [&](const std::string& key) {
    return std::find(LITERAL_NAMES.begin(), LITERAL_NAMES.end(), key.substr(prefix.size())) != LITERAL_NAMES.end();
  };
  try {
    for (const auto& object : listAll(store, wait, prefix))
      if (own(object.key))
        attempt(object.key.substr(prefix.size()), [&] { return removeName(store, wait, prefix, object.key); }, {"ok", "absent"});
  } catch (const kj::Exception& error) {
    cleanup.failed(error);
  }
  // An upload started under a name other than the one sent has no id of the fixture's; it lists under one of its names.
  try {
    for (const auto& upload : listUploads(store, wait, prefix))
      if (own(upload.key))
        attempt(upload.key.substr(prefix.size()), [&] { return abortName(store, wait, prefix, upload.key, upload.uploadId); },
            {"aborted", "NoSuchUpload"});
  } catch (const kj::Exception& error) {
    cleanup.failed(error);
  }
}

bool literalKeys(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix) {
  const auto nonce = randomHex(8);
  std::map<std::string, std::string> contents;
  for (const auto& name : LITERAL_NAMES) contents[name] = "literal " + name + " " + nonce + "\n";
  std::string facts = "{\"check\":\"literalKeys\",\"names\":" + list(LITERAL_NAMES) + ",\"builderSpellings\":{";
  for (const auto& name : LITERAL_NAMES)
    facts += (name == LITERAL_NAMES.front() ? "" : ",") + quote(name) + ":" + boolean(builderSpelling(name));
  facts += "}";
  Cleanup cleanup;
  bool all = true;
  // What the store takes: the names it creates, and those it refuses.
  LiteralFixture initial;
  bool reported = false;
  try {
    createFixture(store, wait, prefix, contents, initial);
    facts += ",\"create\":" + initial.json();
    reported = true;
    auto created = inventory(store, wait, prefix, contents);
    facts += ",\"created\":" + created.json(initial.ids);
    std::vector<std::string> objectNames, uploadNames;
    for (const auto& name : LITERAL_NAMES) {
      if (!initial.objectRefused.contains(name)) objectNames.push_back(name);
      if (!initial.uploadRefused.contains(name)) uploadNames.push_back(name);
    }
    all = all && initial.refusalsQualify();
    std::sort(objectNames.begin(), objectNames.end());
    // Exactly the accepted names, each listed as itself and reading its own bytes, with the uploads of `fixture`:
    // all of them, or all but the target's aborted one.
    auto holds = [&](const LiteralInventory& seen, const LiteralFixture& fixture, const std::string& target,
        bool removed, const std::string& abortedId) {
      std::vector<std::string> objects;
      for (const auto& name : objectNames) if (!(removed && name == target)) objects.push_back(name);
      bool ok = seen.objects == objects && seen.uploadError.empty();
      for (const auto& [name, whose] : seen.reads) ok = ok && whose == "own";
      std::map<std::string, std::multiset<std::string>> expected, listed;
      for (const auto& name : uploadNames) {
        if (!fixture.ids.contains(name)) continue;
        for (const auto& upload : fixture.ids.at(name))
          if (!(name == target && upload == abortedId)) expected[name].insert(upload);
      }
      for (const auto& [name, ids] : seen.uploads) listed[name] = std::multiset<std::string>(ids.begin(), ids.end());
      return ok && listed == expected;
    };
    all = all && holds(created, initial, {}, false, {});
    resetFixture(store, wait, prefix, initial.objectRefused, cleanup);
    facts += ",\"targets\":[";
    bool first = true;
    for (const auto& target : LITERAL_NAMES) {
      const bool object = std::find(objectNames.begin(), objectNames.end(), target) != objectNames.end();
      const bool upload = std::find(uploadNames.begin(), uploadNames.end(), target) != uploadNames.end();
      if (!object && !upload) continue;
      std::string entry = "{\"target\":" + quote(target);
      bool ok = false;
      // The fixture again for every target: the same names refused, two uploads for every other.
      LiteralFixture fixture;
      bool rebuilt = false;
      try {
        createFixture(store, wait, prefix, contents, fixture);
        entry += ",\"create\":" + fixture.json();
        rebuilt = true;
        auto before = inventory(store, wait, prefix, contents);
        std::string removal = "skipped", abort = "skipped", abortedId;
        if (object) {
          try {
            removal = removeName(store, wait, prefix, prefix + target);
          } catch (const kj::Exception& error) {
            removal = describe(error);
          }
        }
        if (upload && fixture.ids.contains(target)) {
          abortedId = fixture.ids.at(target)[0];
          try {
            abort = abortName(store, wait, prefix, prefix + target, abortedId);
          } catch (const kj::Exception& error) {
            abort = describe(error);
          }
        }
        auto after = inventory(store, wait, prefix, contents);
        entry += ",\"before\":" + before.json(fixture.ids) + ",\"remove\":" + quote(removal) + ",\"abort\":" +
            quote(abort) + ",\"after\":" + after.json(fixture.ids);
        ok = fixture.sameAs(initial) && fixture.refusalsQualify() && holds(before, fixture, {}, false, {}) && (!object || removal == "ok") &&
            (!upload || abort == "aborted") && holds(after, fixture, target, object, abortedId);
      } catch (const kj::Exception& error) {
        if (!rebuilt) entry += ",\"create\":" + fixture.json();
        entry += ",\"error\":" + refusal(error).json();
      }
      resetFixture(store, wait, prefix, fixture.objectRefused, cleanup);
      facts += (first ? "" : ",") + entry + ",\"ok\":" + boolean(ok) + "}";
      first = false;
      all = all && ok;
    }
    facts += "]";
  } catch (const kj::Exception& error) {
    all = false;
    // Refusals met before the failure stay reported, to be judged on their own.
    if (!reported) facts += ",\"create\":" + initial.json();
    facts += ",\"error\":" + refusal(error).json();
  }
  resetFixture(store, wait, prefix, initial.objectRefused, cleanup);
  bool empty = false;
  try {
    empty = listAll(store, wait, prefix).empty() && listUploads(store, wait, prefix).empty();
  } catch (const kj::Exception& error) {
    cleanup.failed(error);
  }
  cleanup.empty = empty;
  std::cout << facts << ",\"cleanup\":" << cleanup.json() << ",\"ok\":" << boolean(all && cleanup.ok()) << "}"
      << std::endl;
  return all && cleanup.ok();
}

// What a reader of the file sees: its bytes, its ETag and the listing's LastModified for it.
struct Observed {
  bool present = false;
  std::string sha256, etag;
  uint64_t lastModifiedMs = 0;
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
  auto listed = listedEntry(store, wait, key);
  result.present = body.status == 200 && listed.has_value();
  result.sha256 = objectSha256(body.bytes);
  result.etag = head->etag;
  result.lastModifiedMs = listed ? listed->lastModifiedUnixMs : 0;
  return result;
}

// 6. Completing an upload under an existing name is refused, with the winning id again or with another, and neither
// attempt changes the bytes, the ETag or the listing's LastModified; discarding the loser leaves the winner. The loser
// starts a second after the winner, so a completion that takes its upload's start as LastModified shows as well.
std::string multipartVariant(ObjectStore& store, kj::WaitScope& wait, const std::string& directory, bool equal,
    bool& ok, std::string& etagFacts) {
  const auto key = directory + "file";
  std::string facts = "{\"payloads\":" + quote(equal ? "equal" : "distinct");
  const auto winnerId = begin(store, wait, key);
  const auto started = store.listPage(key, 1).wait(wait).dateUnixMs;
  const auto loserStarted = waitPastSecond(store, wait, key, started);
  const auto loserId = begin(store, wait, key);
  facts += ",\"initiation\":{\"winnerStoreDateMs\":" + std::to_string(started) + ",\"loserStoreDateMs\":" +
      std::to_string(loserStarted) + "}";
  const auto winnerParts = sendParts(store, wait, key, winnerId, {pattern(5 * MiB, 10), pattern(1024, 11)});
  const auto loserParts = sendParts(store, wait, key, loserId,
      {pattern(5 * MiB, equal ? 10 : 12), pattern(1024, equal ? 11 : 13)});
  store.completeMultipart(key, winnerId, winnerParts).wait(wait);
  auto winner = observe(store, wait, key);
  facts += ",\"first\":{\"status\":200},\"winner\":" + winner.json();
  // Wait for the store's clock to pass the second of the winner's LastModified: a rewrite would then show in it.
  const auto storeDate = waitPastSecond(store, wait, key, winner.lastModifiedMs);
  facts += ",\"clockTick\":" + tick(winner.lastModifiedMs, storeDate);
  bool held = winner.present && storeDate / 1000 > winner.lastModifiedMs / 1000 && started > 0 &&
      loserStarted / 1000 > started / 1000;
  std::string attempts;
  for (bool again : {true, false}) {
    Refusal answer;
    bool refused = false;
    try {
      store.completeMultipart(key, again ? winnerId : loserId, again ? winnerParts : loserParts).wait(wait);
      answer.status = 200;
    } catch (const kj::Exception& error) {
      answer = refusal(error);
      refused = refusedAs(answer.status, answer.code, again ? REPEAT_REFUSED : EXISTING_NAME_REFUSED);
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
  ok = held;
  return facts + ",\"ok\":" + boolean(held) + "}";
}

bool multipartCreateIfAbsent(ObjectStore& store, kj::WaitScope& wait, const std::string& prefix, std::string& etagFacts) {
  std::string facts = "{\"check\":\"multipartCreateIfAbsent\",\"variants\":[";
  bool all = true;
  Cleanup cleanup;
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
    // Whatever is left: the winner's id once more (already completed), the loser's if its discard failed.
    sweep(store, wait, directory, cleanup);
  }
  std::cout << facts << "],\"cleanup\":" << cleanup.json() << ",\"ok\":" << boolean(all && cleanup.ok()) << "}"
      << std::endl;
  return all && cleanup.ok();
}

// 7. Informational: whether the store takes a bucket rule that expires unfinished uploads. Tried only on a bucket the
// operator reserves for this check (COWORKERD_CHECK_LIFECYCLE_BUCKET), never on the configured bucket, and only while
// that bucket has no rules: the check sets the rule, reads it back and removes the bucket's rules again. It never creates
// or deletes a bucket. Without such a bucket the answer stays unknown.
void storeFacts(ObjectStore& store, kj::Network& network, kj::Timer& timer, kj::WaitScope& wait,
    const std::string& etagFacts) {
  std::string lifecycle;
  const char* named = std::getenv("COWORKERD_CHECK_LIFECYCLE_BUCKET");
  auto config = store.config();
  if (named == nullptr || *named == '\0') {
    lifecycle = "{\"result\":\"unknown\",\"reason\":\"no bucket reserved for the check\"}";
  } else if (config.bucket == named) {
    lifecycle = "{\"result\":\"unknown\",\"reason\":\"the reserved bucket is the configured bucket\"}";
  } else {
    config.bucket = named;
    try {
      ObjectStore reserved(config, network, timer);
      auto rules = reserved.probe(kj::HttpMethod::GET, "", {{"lifecycle", ""}}).wait(wait);
      if (rules.status != 404 || objectErrorCode(rules.bytes) != "NoSuchLifecycleConfiguration") {
        // Rules of its own (or an answer that does not say there are none) stay as they are.
        lifecycle = "{\"result\":\"unknown\",\"reason\":\"the reserved bucket's rules were not shown absent\","
            "\"rulesStatus\":" + std::to_string(rules.status) + ",\"code\":" + quote(objectErrorCode(rules.bytes)) + "}";
      } else {
        const std::string rule = "<LifecycleConfiguration><Rule><ID>coworkerd-check-unfinished-uploads</ID>"
            "<Filter><Prefix></Prefix></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload>"
            "<DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>";
        std::string result = "unknown", code;
        uint putStatus = 0;
        bool readBack = false;
        try {
          auto put = reserved.probe(kj::HttpMethod::PUT, "", {{"lifecycle", ""}}, rule, {}, true).wait(wait);
          putStatus = put.status;
          code = objectErrorCode(put.bytes);
          result = put.status == 200 ? "accepted" : "refused";
          if (put.status == 200) {
            auto read = reserved.probe(kj::HttpMethod::GET, "", {{"lifecycle", ""}}).wait(wait);
            readBack = read.status == 200 && read.bytes.find("AbortIncompleteMultipartUpload") != std::string::npos;
          }
        } catch (const kj::Exception& error) {
          code = describe(error);
        }
        bool removed = false;
        try {
          auto gone = reserved.probe(kj::HttpMethod::DELETE, "", {{"lifecycle", ""}}).wait(wait);
          removed = gone.status == 204 || gone.status == 200;
        } catch (const kj::Exception&) {}
        lifecycle = "{\"result\":" + quote(result) + ",\"putStatus\":" + std::to_string(putStatus) + ",\"code\":" +
            quote(code) + ",\"readBack\":" + boolean(readBack) + ",\"rulesRemoved\":" + boolean(removed) + "}";
      }
    } catch (const kj::Exception& error) {
      lifecycle = "{\"result\":\"unknown\",\"error\":" + refusal(error).json() + "}";
    }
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

std::string runDataFormatChecks(ObjectStore& store, kj::Network& network, kj::Timer& timer, kj::WaitScope& wait,
    const std::string& checkPrefix, const std::set<std::string>& selected) {
  // A directory no other run shares, whatever its process id and start time.
  const auto prefix = checkPrefix + randomHex(8) + "/";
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
  if (wanted("literalKeys")) record("literalKeys", literalKeys(store, wait, prefix + "literal/"));
  if (wanted("multipartCreateIfAbsent"))
    record("multipartCreateIfAbsent", multipartCreateIfAbsent(store, wait, prefix, etagFacts));
  if (wanted("storeFacts")) storeFacts(store, network, timer, wait, etagFacts);
  return "{\"failed\":[" + failed + "]" + results + ",\"ok\":" + boolean(failed.empty()) + "}";
}
}  // namespace coworkerd
