#include "partner-bucket.h"

#include <algorithm>
#include <map>
#include <stdexcept>

// Type-check the same binding with the daemon's actual object client.
struct ClientMarks {
  coworkerd::ObjectStore& objects;
  std::function<kj::Promise<bool>(const coworkerd::data::Database&)> deleted;
};
template class coworkerd::catalog::PartnerBucket<ClientMarks>;

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

template <class T>
void fails(kj::WaitScope& wait, kj::Promise<T> call) {
  try {
    call.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("expected partner read failure");
}

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 4};
const Term term{1, 8};
const PartnerPosition pos{db, 0, term, 2};

struct Store {
  std::map<std::string, std::string> data;
  std::vector<std::string> heads;
  std::string tag = "\"opaque\"";
  bool foreign = false;
  ObjectListingPage page;
  std::string token;
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t size, std::string cursor) {
    check(prefix == databasePrefix(db) && size == 1000, "wrong database prefix");
    token = cursor;
    co_return page;
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string name) {
    heads.push_back(name);
    if (!data.contains(name)) co_return std::nullopt;
    co_return ListedObject{foreign ? "other" : name, 0, tag, data.at(name).size()};
  }
};

struct Marks {
  Store objects;
  std::vector<std::string> reads;
  ObjectResponse reply{200, {}};
  kj::Promise<bool> deleted(const Database& database) {
    reads.push_back(key(FacetKey{database, true}));
    co_await kj::evalLater([] {});
    if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return false;
    requireStorage(reply.status == 200, "unknown facet");
    co_return true;
  }
};

using Names = std::vector<std::string>;
struct Fixture {
  Marks marks;
  Store& store = marks.objects;
  bool changed = false;
  unsigned reads = 0;
  catalog::PartnerBucket<Marks> reader{marks, [this](FileKey file, ListedObject item,
      const ltx::Codec& codec, ltx::Page page) -> kj::Promise<std::optional<ltx::Metadata>> {
    ++reads;
    co_await kj::evalLater([] {});
    check(file.database == db && key(file) == item.key && item.etag == "\"opaque\"", "lost selected validator");
    if (changed) co_return std::nullopt;
    try {
      co_return codec.read(item.size, [&](uint64_t offset, uint64_t size) {
        return store.data.at(item.key).substr(offset, size);
      }, page);
    } catch (ltx::Error) {
      failStorage("invalid LTX");
    }
  }};

  std::string put(File file, uint32_t size, uint32_t count, uint64_t pre, uint64_t post,
      std::map<uint32_t, std::string> pages) {
    const auto format = ltx::codec().outputFormat();
    auto& target = store.data[key(FileKey{db, file})];
    target.clear();
    ltx::write({format.version, format.flags, size, count, file.start, file.end, pre, 5}, post,
        [&](const auto& emit) { for (auto& [n, bytes]: pages) emit(n, bytes); },
        [&](auto part) { target.append(part); });
    return fileName(file);
  }

  auto verify(Names names, PartnerPosition at = pos) {
    std::sort(names.begin(), names.end());
    return reader.verifyChain(at, std::move(names));
  }
};

void bucketReads(kj::WaitScope& wait) {
  Fixture f;
  auto& marks = f.marks;
  auto zero = db;
  zero.number = 0;
  fails(wait, f.reader.facetDeleted(zero));
  check(marks.reads.empty(), "checked database zero");
  check(f.reader.facetDeleted(db).wait(wait), "lost confirmed mark");
  auto other = db;
  ++other.number;
  marks.reply = {404, "<Error><Code>NoSuchKey</Code></Error>"};
  check(!f.reader.facetDeleted(other).wait(wait), "confused sibling facet");
  marks.reply = {404, "<Error><Code>NoSuchBucket</Code></Error>"};
  fails(wait, f.reader.facetDeleted(db));
  marks.reply = {503, {}};
  fails(wait, f.reader.facetDeleted(db));
  const auto exact = key(FacetKey{db, true});
  check(marks.reads == Names{exact, key(FacetKey{other, true}), exact, exact}, "cached or misdirected mark");

  auto& page = f.store.page;
  auto prefix = databasePrefix(db);
  page = {{}, {}, "a"};
  auto first = f.reader.listDatabase(db, "").wait(wait);
  check(first.files.empty() && first.next == "a", "stopped on empty page");
  page = {{{prefix + "future", 0, "a1", 12}, {prefix + "log/0/unknown", 0, "b2", 34}}, {}, "b"};
  auto second = f.reader.listDatabase(db, first.next).wait(wait);
  check(f.store.token == "a" && second.next == "b" && second.files.size() == 2 &&
      second.files[0].name == "future" && second.files[0].etag == "a1" && second.files[0].size == 12 &&
      second.files[1].name == "log/0/unknown" && second.files[1].etag == "b2" && second.files[1].size == 34,
      "lost cursor, relative name or listing metadata");
  page.commonPrefixes.push_back(prefix);
  fails(wait, f.reader.listDatabase(db, "b"));
  page = {{{databasePrefix(other) + "foreign"}}, {}, {}};
  fails(wait, f.reader.listDatabase(db, "b"));
  page = {{{prefix + "z"}, {prefix + "a"}}, {}, {}};
  fails(wait, f.reader.listDatabase(db, "b"));
  fails(wait, f.reader.verifyChain(pos, {"z", "a"}));
  fails(wait, f.reader.verifyChain(pos, {"a", "a"}));
}

uint64_t sum(const std::string& page) {
  return ltx::replacePage(ltx::databaseChecksum(page.size(), {}), 0, ltx::pageChecksum(1, page));
}

void chain(kj::WaitScope& wait) {
  Fixture f;
  std::string x(4096, 'x'), y(4096, 'y'), z(8192, 'z');
  File first{File::SNAPSHOT, 1, 1, {1, 7}}, second{File::SMALL_LOG, 2, 2, term};
  auto one = f.put(first, 4096, 1, 0, sum(x), {{1, x}});
  auto two = f.put(second, 4096, 1, sum(x), sum(y), {{1, y}});
  auto three = f.put({File::SMALL_LOG, 3, 3, term}, 8192, 1, sum(y), sum(z), {{1, z}});
  auto reply = f.verify({one, two, three, "future"}).wait(wait);
  check(reply && reply->through == 2 && reply->pageSize == 4096 && reply->checksum == sum(y) &&
      f.store.heads == Names{key(FileKey{db, first}), key(FileKey{db, second})}, "read past exact predecessor");
  check(!f.verify({one}).wait(wait), "used a name outside the agreed listing");
  fails(wait, f.verify({one, three}));
  auto longLog = f.put({File::MERGED_LOG, 2, 3, term}, 8192, 1, sum(x), sum(z), {{1, z}});
  reply = f.verify({one, longLog}).wait(wait);
  check(reply && reply->through == 3 && reply->checksum == sum(z) && reply->pageSize == 8192,
      "missed published records of this term");
  auto later = pos;
  ++later.term.number;
  check(!f.verify({one, longLog}, later).wait(wait), "accepted a covering file from a different term");
  auto cut = fileName({File::CUT, 2, 2, later.term});
  check(!f.verify({one, two, cut}).wait(wait), "replayed behind a cut");
  fails(wait, f.verify({one, two, cut, fileName({File::CUT, 3, 3, later.term})}));
  f.changed = true;
  fails(wait, f.verify({one, two}));
  f.changed = false;
  auto reads = f.reads;
  f.store.tag = "weak";
  fails(wait, f.verify({one, two}));
  check(f.reads == reads, "started reading without a strong validator");
  f.store.tag = "\"opaque\"";
  f.store.foreign = true;
  fails(wait, f.verify({one, two}));
  check(f.reads == reads, "started reading a different key");
  f.store.foreign = false;
  f.put(second, 4096, 1, sum(y), sum(y), {{1, y}});
  fails(wait, f.verify({one, two}));
  f.put(second, 4096, 1, sum(x), sum(x), {{1, y}});
  fails(wait, f.verify({one, two}));
  auto sparse = ltx::replacePage(sum(x), 0, ltx::pageChecksum(2, z));
  f.put(second, 8192, 2, sum(x), sparse, {{2, z}});
  fails(wait, f.verify({one, two}));
  f.put(second, 4096, 2, sum(x), sum(y), {{1, y}});
  fails(wait, f.verify({one, two}));
  auto& bytes = f.store.data[key(FileKey{db, second})];
  bytes = f.store.data[key(FileKey{db, first})];
  fails(wait, f.verify({one, two}));
  f.put(second, 4096, 1, sum(x), sum(y), {{1, y}});
  bytes.back() ^= 1;
  fails(wait, f.verify({one, two}));
  f.store.data.erase(key(FileKey{db, second}));
  fails(wait, f.verify({one, two}));
}
void applyPages(kj::WaitScope& wait) {
  Fixture f;
  std::string x(4096, 'x'), y(4096, 'y'), z(8192, 'z');
  auto both = ltx::replacePage(sum(x), 0, ltx::pageChecksum(2, y));
  auto snapshot = f.put({File::SNAPSHOT, 1, 2, term}, 4096, 2, 0, both, {{1, x}, {2, y}});
  // An overlap begins before the snapshot end. Its pre-checksum belongs
  // to an earlier position. The resulting database must still verify.
  auto overlap = f.put({File::MERGED_LOG, 2, 3, term}, 4096, 1, sum(y), sum(x), {});
  auto at = pos;
  at.through = 3;
  auto image = f.verify({snapshot, overlap}, at).wait(wait);
  check(image && image->checksum == sum(x) && image->pageSize == 4096 && image->through == 3,
      "failed to truncate across an overlapping log");
  auto resize = f.put({File::SMALL_LOG, 4, 4, term}, 8192, 1, sum(x), sum(z), {{1, z}});
  at.through = 4;
  image = f.verify({snapshot, overlap, resize}, at).wait(wait);
  check(image && image->checksum == sum(z) && image->pageSize == 8192 && image->through == 4,
      "lost complete replacement");
  auto empty = ltx::databaseChecksum(8192, {});
  auto clear = f.put({File::SMALL_LOG, 5, 5, term}, 8192, 0, sum(z), empty, {});
  at.through = 5;
  image = f.verify({snapshot, overlap, resize, clear}, at).wait(wait);
  check(image && image->checksum == empty && image->pageSize == 8192 && image->through == 5,
      "lost the empty database checksum");
  auto earlier = pos;
  earlier.through = 1;
  image = f.verify({snapshot}, earlier).wait(wait);
  check(image && image->through == 2 && image->checksum == both, "missed same-term snapshot coverage");
  ++earlier.term.number;
  check(!f.verify({snapshot}, earlier).wait(wait), "used a snapshot from another term as proof of publication");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  bucketReads(wait);
  chain(wait);
  applyPages(wait);
}
