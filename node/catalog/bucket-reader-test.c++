#include "bucket-reader.h"

#include <map>
#include <stdexcept>

#ifdef COWORKERD_TEST_FAKE_MANIFEST_PAGE
namespace coworkerd::state {
std::optional<uint64_t> latestManifestRevision(std::string_view id, std::span<const ListedObject> entries) {
  std::optional<uint64_t> latest;
  for (const auto& object: entries) {
    auto parsed = parseKey(object.key);
    auto name = parsed ? std::get_if<ManifestKey>(&*parsed) : nullptr;
    if (name && name->tenantId == id && name->revision > latest) latest = name->revision;
  }
  return latest;
}
}  // namespace coworkerd::state
#endif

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

struct Store {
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
    check(etag == "validator" && !start && count == data.at(name).size() && count <= 4, "bad range");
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

std::optional<uint64_t> parseHint(std::string_view bytes) {
  if (bytes == "1") return 1;
  if (bytes == "2") return 2;
  return std::nullopt;
}

Manifest decode(std::string_view bytes, std::string_view id, uint64_t n, uint64_t budget) {
  check(id == "a" && budget == 4 && bytes == "rev" + std::to_string(n), "wrong revision bytes");
  Manifest value{};
  value.tenantId = id;
  value.revision = n;
  value.status = "active";
  return value;
}

std::optional<Manifest> fetch(Store& s, kj::WaitScope& wait) {
  BucketReader<Store, Source> reader(s, 4, parseHint, decode);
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
  for (std::string current: {"1", "oversized", "2", ""}) {
    Store s;
    if (!current.empty()) s.data[hint] = current;
    s.data[revision(1)] = "oversized";
    s.data[revision(3)] = "rev3";
    s.data[revision(5)] = "oversized";
    s.data[revision(7)] = "rev7";
    s.pages = {{current == "1" ? revision(1) : "", "", "A", {3}}, {"", "A", "B", {}},
        {"", "B", "", {5}}, {revision(5), "", "A", {7}}, {"", "A", "", {}}, {revision(7), "", "", {}}};
    auto result = fetch(s, wait);
    check(result && result->revision == 7 && s.calls == s.pages.size(), "did not confirm latest head");
    std::vector<std::string> expected;
    if (current.size() == 1) expected.push_back(hint);
    expected.push_back(revision(7));
    check(s.ranges == expected && s.reads == std::vector{registration, mark, mark}, "unbounded or unverified read");
  }
}

void oversized(kj::WaitScope& wait) {
  Store initial;
  initial.data[hint] = "1";
  initial.data[revision(1)] = "rev1";
  initial.data[revision(2)] = "oversized";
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
  absence(wait);
}
