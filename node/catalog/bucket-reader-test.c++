#include "bucket-reader.h"

#include <map>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;

#ifdef COWORKERD_TEST_FAKE_CATALOG_SOURCE
struct Source {
  static constexpr kj::Exception::DetailTypeId OVERSIZED_HEAD_DETAIL = 42;
};
#else
using Source = CatalogSource;
#endif

void check(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

const auto registration = key(TenantIdKey{"a", false});
const auto mark = key(TenantIdKey{"a", true});
const auto hint = key(ManifestKey{"a", {}});
std::string revision(uint64_t n) { return key(ManifestKey{"a", n}); }

std::string encoded(uint64_t n, std::string id = "a") {
  Manifest m{};
  m.tenantId = std::move(id);
  m.revision = n;
  m.status = "active";
  m.writer = std::string(16, 'a');
  m.computation.front() = 1;
  m.deletion = "null";
  return encodeManifest(m, {});
}

const auto budget = encoded(1).size();
const std::string large(budget + 1, 'x');

struct Store {
  uint64_t limit = budget;
  std::map<std::string, std::string> data{{registration, encodeRegistration(TenantRegistration{"a", 1})}};
  std::vector<std::string> reads, heads, ranges;
  struct Page {
    std::string after, token, next;
    std::vector<uint64_t> revisions;
  };
  std::vector<Page> pages;
  size_t calls = 0;
  bool deleteOnLastPage = false, failDeletion = false, failLastPage = false, foreignDetail = false;

  kj::Promise<ObjectResponse> get(std::string name) {
    check(name == registration || name == mark, "unrelated tenant read");
    reads.push_back(name);
    if (name == mark && calls && failDeletion) co_return ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
    if (!data.contains(name)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(name)};
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string name) {
    heads.push_back(name);
    if (!data.contains(name)) co_return std::nullopt;
    co_return ListedObject{name, 0, "validator", data.at(name).size()};
  }
  kj::Promise<ObjectResponse> getRange(std::string name, uint64_t start, uint64_t count, std::string etag) {
    ranges.push_back(name);
    check(etag == "validator" && !start && count == data.at(name).size() && count <= limit, "bad range");
    co_return ObjectResponse{206, data.at(name)};
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string token,
      std::string delimiter, std::string after) {
    check(prefix == manifestsPrefix("a") && delimiter.empty() && calls < pages.size(), "wrong listing");
    auto& page = pages.at(calls++);
    check(page.token == token && page.after == after, "wrong continuation or successor");
    if (calls == pages.size()) {
      if (deleteOnLastPage) data[mark] = encodeDeletion(TenantDeletion{"a", 7});
      if (failLastPage) {
        auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("incomplete listing"));
        if (foreignDetail) error.setDetail(Source::OVERSIZED_HEAD_DETAIL, kj::heapArray(kj::str(9).asBytes()));
        kj::throwFatalException(kj::mv(error));
      }
    }
    ObjectListingPage result;
    result.nextToken = page.next;
    for (auto n: page.revisions) result.objects.push_back({revision(n)});
    co_return result;
  }
};

std::optional<Manifest> fetch(Store& s, kj::WaitScope& wait) {
  BucketReader<Store, Source> reader(s, s.limit);
  return reader.read("a").then([](std::optional<Manifest> value) { return value; }).wait(wait);
}

void failure(Store& s, kj::WaitScope& wait, std::string expected = {}) {
  try {
    fetch(s, wait);
  } catch (const kj::Exception& error) {
    check(isStorageFailure(error), "expected a storage error");
    KJ_IF_SOME(bytes, error.getDetail(Source::OVERSIZED_HEAD_DETAIL)) {
      auto chars = bytes.asChars();
      check(!expected.empty() && std::string_view(chars.begin(), chars.size()) == expected, "wrong head detail");
      return;
    }
    check(expected.empty(), "missing head detail");
    return;
  }
  throw std::runtime_error("expected failure");
}

void successors(kj::WaitScope& wait) {
  auto first = encodeCurrentHint(CurrentHint::TENANT, 1);
  for (auto current: std::vector<std::string>{first, large, encodeCurrentHint(CurrentHint::TENANT, 2), "",
      R"({"format":2,"revision":"1"})", R"({"rev":1})", R"({"format":1,"revision":"1","revision":"1"})"}) {
    Store s;
    if (!current.empty()) s.data[hint] = current;
    s.data[revision(1)] = large;
    s.data[revision(3)] = encoded(3);
    s.data[revision(5)] = large;
    s.data[revision(7)] = encoded(7);
    s.pages = {{current == first ? revision(1) : "", "", "A", {3}}, {"", "A", "B", {}},
        {"", "B", "", {5}}, {revision(5), "", "A", {7}}, {"", "A", "", {}}, {revision(7), "", "", {}}};
    auto result = fetch(s, wait);
    check(result && result->revision == 7 && s.calls == s.pages.size(), "did not confirm latest head");
    std::vector<std::string> expected;
    if (!current.empty() && current.size() <= budget) expected.push_back(hint);
    expected.push_back(revision(7));
    check(s.ranges == expected && s.reads == std::vector{registration, mark, mark}, "unbounded or unverified read");
  }
}

void oversized(kj::WaitScope& wait) {
  Store initial;
  initial.data[hint] = encodeCurrentHint(CurrentHint::TENANT, 1);
  initial.data[revision(1)] = encoded(1);
  initial.data[revision(2)] = large;
  initial.pages = {{revision(1), "", "", {2}}, {revision(2), "", "A", {}}, {"", "A", "", {}}};
  auto live = initial;
  failure(live, wait, "2");
  check(live.calls == 3 && live.reads.back() == mark && live.ranges == std::vector{hint, revision(1)},
      "unconfirmed head");
  auto deleted = initial;
  deleted.deleteOnLastPage = true;
  check(!fetch(deleted, wait), "deletion lost to size");
  for (bool detail: {false, true}) {
    auto missing = initial;
    missing.failLastPage = true;
    missing.foreignDetail = detail;
    failure(missing, wait);
  }
  auto uncertain = initial;
  uncertain.failDeletion = true;
  failure(uncertain, wait);
  auto loop = initial;
  loop.pages.back().next = "B";
  loop.pages.push_back({"", "B", "A", {3}});
  failure(loop, wait);
  check(loop.calls == 4 && loop.heads.back() == revision(2), "followed repeated page");
}

void retained(kj::WaitScope& wait) {
  // A delayed create in a pruned slot can itself be a valid manifest
  // that exceeds this reader's budget. Only the newest revision counts.
  Store s;
  s.data[hint] = encodeCurrentHint(CurrentHint::TENANT, 2);
  s.data[revision(2)] = encoded(2);
  s.data[revision(2)].insert(1, 1, ' ');
  s.data[revision(4)] = encoded(4);
  s.pages = {{revision(2), "", "next", {}}, {"", "next", "", {4}}, {revision(4), "", "", {}}};
  auto result = fetch(s, wait);
  check(result && result->revision == 4 && s.ranges == std::vector{hint, revision(4)},
      "recreated oversized revision suppressed retained history");

  // History written under a higher limit must not be decoded with
  // the default budget for new writes. Preserve the read-only flag.
  Store history;
  auto& body = history.data[revision(4)] = encoded(4);
  body.insert(1, R"("extension":true,)");
  body.insert(1, ManifestLimits{}.encodedBytes, ' ');
  history.limit = body.size();
  history.pages = {{"", "", "", {4}}, {revision(4), "", "", {}}};
  auto retained = fetch(history, wait);
  check(retained && retained->revision == 4 && retained->readOnly, "lost retained read budget or unknown field");
}

void restoreHead(kj::WaitScope& wait) {
  auto next = decodeManifest(encoded(2), "a", 2);
  RestorePosition point{std::string(64, 'f'), 0, 3, 41, std::string(64, 'b')};
  next.databases["copy"] = {{std::string(64, 'd'), 1, "restoring", 1024},
      RestoreIntent{std::string(64, 'e'), point, point}};
  Store s;
  auto& bytes = s.data[revision(2)] = encodeManifest(next, {});
  s.limit = bytes.size();
  // Three objects at the limit each get the complete read budget.
  s.data[hint] = encodeCurrentHint(CurrentHint::TENANT, 1);
  s.data[hint].resize(s.limit, ' ');
  s.data[revision(1)] = encoded(1);
  s.data[revision(1)].resize(s.limit, ' ');
  s.pages = {{revision(1), "", "", {2}}, {revision(2), "", "", {}}};
  auto confirmed = fetch(s, wait);
  check(confirmed && *confirmed == next && s.ranges == std::vector{hint, revision(1), revision(2)},
      "shared the read budget or lost the ordered restore image");

  // The late response names the same commit and checksum but another image.
  // It cannot authorize either the restore or fallback to the previous head.
  bytes.replace(bytes.rfind(point.imageSha256), point.imageSha256.size(), std::string(64, 'c'));
  s.calls = 0;
  failure(s, wait);
  check(s.calls == 2 && s.reads.back() == mark, "unconfirmed restore head");
}

void corrupt(kj::WaitScope& wait) {
  for (auto body: {encoded(4, "b"), encoded(5), std::string("{")}) {
    Store s;
    s.data[hint] = encodeCurrentHint(CurrentHint::TENANT, 1);
    s.data[revision(1)] = encoded(1);
    s.data[revision(4)] = body;
    s.pages = {{revision(1), "", "", {4}}, {revision(4), "", "", {}}};
    failure(s, wait);
    check(s.calls == 2 && s.reads.back() == mark, "invalid head bypassed final evidence");
  }
}

void absence(kj::WaitScope& wait) {
  Store s;
  s.data.erase(registration);
  check(!fetch(s, wait) && s.heads.empty(), "unregistered tenant");
  s.data[registration] = encodeRegistration(TenantRegistration{"b", 1});
  failure(s, wait);
  s.data[registration] = encodeRegistration(TenantRegistration{"a", 1});
  s.data[mark] = encodeDeletion(TenantDeletion{"b", 2});
  failure(s, wait);
  s.data[mark] = encodeDeletion(TenantDeletion{"a", 2});
  check(!fetch(s, wait) && s.heads.empty(), "read deleted tenant");
  s.data.erase(mark);
  s.reads.clear();
  s.pages = {{"", "", "", {}}};
  check(!fetch(s, wait) && s.reads == std::vector{registration, mark, mark}, "empty listing skipped mark");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  successors(wait);
  oversized(wait);
  retained(wait);
  restoreHead(wait);
  corrupt(wait);
  absence(wait);
}
