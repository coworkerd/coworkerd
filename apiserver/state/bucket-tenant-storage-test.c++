#include "bucket-tenant-storage.h"

#include <map>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::state;

void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

template <typename T>
kj::Exception failed(kj::WaitScope& wait, kj::Promise<T> request) {
  try {
    request.wait(wait);
  } catch (const kj::Exception& error) {
    return error.clone();
  }
  throw std::runtime_error("expected failure");
}

template <typename T>
void storageError(kj::WaitScope& wait, kj::Promise<T> request, bool large = false) {
  auto error = failed(wait, kj::mv(request));
  check(isStorageFailure(error), "expected storage failure");
  KJ_IF_SOME(bytes, error.getDetail(TenantStorage::OVERSIZED_CANDIDATE_DETAIL)) {
    check(large && !bytes.size(), "foreign size detail");
  } else {
    check(!large, "missing size detail");
  }
}

[[noreturn]] void unrelatedError() {
  auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("unrelated read failed"));
  error.setDetail(TenantStorage::OVERSIZED_CANDIDATE_DETAIL, kj::heapArray<kj::byte>(1));
  kj::throwFatalException(kj::mv(error));
}

// Stand in for the hint codec, independently of the real manifest codec.
std::optional<uint64_t> decode(std::string_view value) {
  if (value == "fail") unrelatedError();
  if (value.starts_with("hint7")) return 7;
  return std::nullopt;
}
std::string encode(uint64_t revision) { return "hint" + std::to_string(revision); }

const auto hint = key(ManifestKey{"a", {}});
const ManifestKey name{"a", 7};
const auto revision = key(name);

struct Objects final: MarkerStore {
  Bucket marker = newBucket(37);
  MemberFeatures local{"writer", marker.clusterId, {}, MemberFeatures::CONTROL_PLANE};
  bool writer = true, optional = false, lose = false, failHead = false, truncate = false;
  bool missingBucket = false;
  std::optional<std::string> pin;
  std::map<std::string, std::string> data;
  std::vector<std::string> ranges, writes;
  ObjectListingPage next;
  std::string prefix, token, start;
  uint32_t limit = 0;
  uint64_t date = 90, modified = 30;
  CreateResult answer{true, 200};

  kj::Promise<std::optional<Bucket>> read() override { co_return marker; }
  kj::Promise<bool> exists(Marker) override { return false; }
  kj::Promise<void> visitFeatures(std::function<void(const Feature&)> visit) override {
    if (optional) visit({"optional", Feature::MAY_IGNORE, marker.format});
    return kj::READY_NOW;
  }
  std::optional<std::string> localClusterId() override { return pin; }
  void rememberClusterId(std::string id) override { pin = std::move(id); }
  kj::Promise<bool> clusterEmpty() override { KJ_FAIL_REQUIRE("unexpected setup"); }
  kj::Promise<bool> createOnce(Bucket) override { KJ_FAIL_REQUIRE("unexpected setup"); }
  kj::Promise<std::optional<BucketError>> registerOnce(Bucket, Feature, std::vector<MemberFeatures>) override {
    KJ_FAIL_REQUIRE("unexpected registration");
  }

  kj::Promise<ObjectResponse> get(std::string k) {
    check(ObjectStore::stateKey(k, false), "invalid GET name");
    if (missingBucket) co_return ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
    if (!data.contains(k)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(k), date, modified};
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string k) {
    check(ObjectStore::stateKey(k, false), "invalid HEAD name");
    if (failHead) unrelatedError();
    if (!data.contains(k)) co_return std::nullopt;
    co_return ListedObject{k, modified, "\"tag\"", data.at(k).size(), date};
  }
  kj::Promise<ObjectResponse> getRange(std::string k, uint64_t offset, uint64_t count, std::string tag) {
    ranges.push_back(k);
    check(tag == "\"tag\"" && !offset && count == data.at(k).size(), "unpinned range");
    co_return ObjectResponse{206, data.at(k).substr(0, count - truncate)};
  }
  kj::Promise<ObjectListingPage> listPage(std::string p, uint32_t n, std::string t, std::string d, std::string a) {
    check(d.empty() && ObjectStore::stateKey(p, true), "invalid tenant listing");
    prefix = p;
    limit = n;
    token = t;
    start = a;
    co_return next;
  }
  kj::Promise<CreateResult> createOnce(std::string k, std::string bytes) {
    check(ObjectStore::stateKey(k, false), "invalid creation name");
    writes.push_back(k);
    if (answer.created) data.emplace(k, std::move(bytes));
    if (lose) {
      auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost reply"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return answer;
  }
  kj::Promise<ObjectResponse> put(std::string k, std::string bytes) {
    check(ObjectStore::stateKey(k, false), "invalid PUT name");
    writes.push_back(k);
    data[k] = std::move(bytes);
    co_return ObjectResponse{200, {}};
  }
};

Manifest view() {
  Manifest m{};
  m.tenantId = "a";
  m.revision = 7;
  m.writer = std::string(16, 'a');
  m.computation[0] = 1;
  m.status = "active";
  m.deletion = "null";
  return m;
}

void candidates(kj::WaitScope& wait) {
  Objects o;
  auto m = view();
  auto bytes = encodeManifest(m, {});
  bytes.insert(1, " ");
  BucketTenantStorage store(o, o, o.marker, o.local, [&] { return o.writer; }, {decode, encode}, 50, bytes.size());
  check(!store.current("a").wait(wait) && !store.read(name).wait(wait), "invented manifest");
  o.data[hint] = encode(7);
  o.data[hint].resize(bytes.size(), ' ');
  o.data[revision] = bytes;
  check(store.current("a").wait(wait) == 7, "rejected exact-fit hint");
  auto result = store.read(name).wait(wait);
  check(result && result->manifest == m && result->bytes == bytes && result->etag == "\"tag\"",
      "lost exact-fit manifest, verbatim bytes or validator");
  check(store.encode(m, {}) == encodeManifest(m, {}), "different encoding");
  o.data[hint] += " ";
  o.data[revision] += " ";
  storageError(wait, store.current("a"), true);
  storageError(wait, store.read(name), true);
  check(o.ranges == std::vector{hint, revision}, "read oversized body");
  o.failHead = true;
  storageError(wait, store.current("a"));
  storageError(wait, store.read(name));
  o.failHead = false;
  o.data[hint] = "fail";
  storageError(wait, store.current("a"));
  o.data[hint] = "unusable";
  check(!store.current("a").wait(wait), "invented hint");
  o.data[revision] = bytes;
  o.truncate = true;
  storageError(wait, store.read(name));
  o.truncate = false;
  m.tenantId = "b";
  o.data[revision] = encodeManifest(m, {});
  storageError(wait, store.read(name));
  failed(wait, store.read({"a", {}}));
}

void listing(kj::WaitScope& wait) {
  Objects o;
  BucketTenantStorage store(o, o, o.marker, o.local, [&] { return o.writer; }, {decode, encode}, 50);
  auto reg = key(TenantIdKey{"a", false}), mark = key(TenantIdKey{"a", true});
  o.missingBucket = true;
  storageError(wait, store.registered("a"));
  storageError(wait, store.deleted("a"));
  o.missingBucket = false;
  o.data[reg] = encodeRegistration(TenantRegistration{"a", 3});
  check(store.registered("a").wait(wait) && !store.deleted("a").wait(wait), "registration lookup");
  o.data[mark] = encodeDeletion(TenantDeletion{"aa", 1});
  storageError(wait, store.deleted("a"));
  o.data[mark] = encodeDeletion(TenantDeletion{"a", 1});
  check(store.deleted("a").wait(wait), "lost deletion");
  o.next = {{{reg}, {mark}, {tenantIdsPrefix() + ".unknown"}}, {}, "B"};
  auto page = store.list("A", 3).wait(wait);
  check(o.prefix == tenantIdsPrefix() && o.limit == 3 && o.token == "A" && o.start.empty() &&
      page.tenantIds == std::vector<std::string>{"a"} && page.continuation == "B", "wrong id page");
  storageError(wait, store.list("A", 2));
  o.next = {{}, {}, "A"};
  auto empty = store.listRevisions("a", 7, "").wait(wait);
  check(o.prefix == manifestsPrefix("a") && o.start == revision && o.token.empty() &&
      empty.nextToken == "A", "lost exclusive starting point");
  o.next = {{{revision}}, {}, ""};
  auto last = store.listRevisions("a", 7, "A").wait(wait);
  check(o.start.empty() && o.token == "A" && last.objects.at(0).key == revision, "restarted listing");
  store.listRevisions("a", 0, "").wait(wait);
  check(o.start.empty(), "started after zero");
  o.next.commonPrefixes.push_back(o.prefix);
  storageError(wait, store.listRevisions("a", 0, ""));
  o.next = {{{key(ManifestKey{"aa", 1})}}, {}, ""};
  storageError(wait, store.listRevisions("a", 0, ""));
}

void publication(kj::WaitScope& wait) {
  Objects o;
  BucketTenantStorage store(o, o, o.marker, o.local, [&] { return o.writer; }, {decode, encode}, 50);
  check(store.randomComputation() != store.randomComputation(), "reused computation");
  auto bytes = encodeManifest(view(), {});
  auto won = store.createRevision(name, bytes).wait(wait);
  check(won.created && !won.definitelyRejected && o.data.at(revision) == bytes && !o.data.contains(hint),
      "misplaced revision");
  for (auto answer: {CreateResult{false, 412}, CreateResult{false, 409}, CreateResult{false, 412, 0, true},
      CreateResult{false, 412, 0, false, 1}, CreateResult{false, 0}}) {
    o.answer = answer;
    auto lost = store.createRevision(name, bytes).wait(wait);
    check(!lost.created && lost.definitelyRejected == (answer.status == 412 && !answer.readBack && !answer.retries),
        "wrong rejection evidence");
  }
  o.lose = true;
  auto error = failed(wait, store.createRevision(name, bytes));
  check(isWriteOutcomeUnknown(error) && o.writes.size() == 7, "retried or hid ambiguous create");
  store.publishCurrent(name).wait(wait);
  check(o.data.at(hint) == encode(7) && o.data.at(revision) == bytes, "hint overwrote fact");
  failed(wait, store.createRevision({"a", {}}, bytes));
  failed(wait, store.createRevision({"a", 0}, bytes));
  failed(wait, store.publishCurrent({"a", {}}));
  auto code = state::module("a", "worker");
  o.writer = false;
  failed(wait, store.publishCurrent(name));
  failed(wait, store.createRevision(name, bytes));
  failed(wait, store.upload(code));
  o.writer = true;
  o.optional = true;
  failed(wait, store.checkWriter());
  failed(wait, store.publishCurrent(name));
  o.optional = false;
  o.marker = newBucket(o.marker.format);
  failed(wait, store.createRevision(name, bytes));
  check(o.writes.size() == 8, "unexpected publication");
}

void content(kj::WaitScope& wait) {
  Objects o;
  BucketTenantStorage store(o, o, o.marker, o.local, [&] { return o.writer; }, {decode, encode}, 50);
  auto code = state::module("a", "worker");
  o.missingBucket = true;
  storageError(wait, store.fetch(code.key));
  o.missingBucket = false;
  check(!store.fetch(code.key).wait(wait) && !store.ageMs(code.key).wait(wait), "invented content");
  store.upload(code).wait(wait);
  store.upload(code).wait(wait);
  auto copy = store.fetch(code.key).wait(wait);
  check(copy && copy->content.key == code.key && copy->content.bytes == code.bytes && copy->ageMs == 60 &&
      store.sweepAgeMs() == 50 && o.writes == std::vector{key(code.key), key(code.key)}, "lost refresh or age");
  NamespaceKey registration{std::string(64, 'a'), false};
  o.data[key(registration)] = "present";
  o.modified = 20;
  check(store.ageMs(registration).wait(wait) == 70, "wrong registration age");
  code.bytes += "corrupt";
  failed(wait, store.upload(code));
  check(o.writes.size() == 2, "published corrupt content");
  o.modified = 0;
  storageError(wait, store.fetch(code.key));
  storageError(wait, store.ageMs(registration));
  o.modified = o.date + 1;
  storageError(wait, store.fetch(code.key));
  storageError(wait, store.ageMs(registration));
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  candidates(wait);
  listing(wait);
  publication(wait);
  content(wait);
}
