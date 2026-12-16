#include "replay-job.h"

#include <kj/compat/http.h>
#include <kj/thread.h>

#include <map>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database db{{std::string(64, 'a'), std::string(64, 'b')}, 0};
const Term term{WRITE_GENERATION, 7};
const FileKey cut{db, {File::CUT, 1, 1, term}};
const FileKey first{db, {File::SMALL_LOG, 1, 1, term}};

// Run the production prior reader on its own worker. Only the bucket
// is simulated. Count starts of pinned files separately from listings.
struct Bucket final: kj::HttpService {
  kj::HttpHeaderTable table;
  std::map<std::string, std::string> files{{key(cut), "cut"}};
  std::vector<bool> visibility;
  unsigned lists = 0, reads = 0;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream&, Response& response) override {
    auto path = std::string(url.cStr());
    kj::HttpHeaders out(table);
    if (path.contains("list-type=2")) {
      KJ_REQUIRE(method == kj::HttpMethod::GET && path.contains("prefix=do%2F"));
      bool visible = lists >= visibility.size() || visibility[lists];
      ++lists;
      std::string xml = "<ListBucketResult><IsTruncated>false</IsTruncated>";
      for (auto& [name, value]: files) {
        if (!visible && name == key(first)) continue;
        xml += "<Contents><Key>" + name + "</Key><LastModified>2026-03-01T12:34:00.987Z</LastModified>"
            "<Size>" + std::to_string(value.size()) + "</Size><ETag>v1</ETag></Contents>";
      }
      xml += "</ListBucketResult>";
      auto output = response.send(200, "OK", out, xml.size());
      co_await output->write(kj::arrayPtr(xml.data(), xml.size()).asBytes());
      co_return;
    }
    if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
    KJ_REQUIRE(path.starts_with("/unit/"));
    const auto& bytes = files.at(path.substr(6));
    out.addPtr("ETag", kj::str("\"v1\""));
    if (method == kj::HttpMethod::HEAD) {
      response.send(200, "OK", out, bytes.size());
      co_return;
    }
    std::string pin;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (!strcasecmp(name.cStr(), "if-match")) pin = value.cStr();
    });
    KJ_REQUIRE(method == kj::HttpMethod::GET && pin == "\"v1\"");
    auto range = std::string(KJ_REQUIRE_NONNULL(headers.get(kj::HttpHeaderId::RANGE)).cStr());
    auto start = std::stoull(range.substr(6));
    auto end = std::stoull(range.substr(range.find('-') + 1));
    KJ_REQUIRE(range.starts_with("bytes=") && end >= start && end < bytes.size());
    if (!start) ++reads;
    out.set(kj::HttpHeaderId::CONTENT_RANGE, kj::str("bytes ", start, "-", end, "/", bytes.size()));
    auto output = response.send(206, "Partial Content", out, end - start + 1);
    co_await output->write(kj::arrayPtr(bytes.data() + start, end - start + 1).asBytes());
  }
};

struct Fixture {
  kj::AsyncIoContext& io;
  Bucket bucket;
  kj::Own<kj::ConnectionReceiver> listener;
  kj::HttpServer server;
  kj::Promise<void> serve;
  ObjectStoreConfig config;
  std::shared_ptr<const Member> epoch = std::make_shared<const Member>(Member{"owner", 2});
  std::shared_ptr<const Database> attempt = std::make_shared<const Database>(db);

  explicit Fixture(kj::AsyncIoContext& io): io(io),
      listener(io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen()),
      server(io.provider->getTimer(), bucket.table, bucket),
      serve(server.listenHttp(*listener).eagerlyEvaluate(nullptr)) {
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.bucket = config.accessKey = config.secretKey = "unit";
    config.max503Retries = 0;
  }

  kj::Promise<std::shared_ptr<const PriorHistory>> capture() {
    ReplayJob job{db, term, *epoch, epoch, attempt};
    job.prior = true;
    auto pair = kj::newPromiseAndCrossThreadFulfiller<std::shared_ptr<const ReplayReply>>();
    kj::Thread worker([job, config = config, done = kj::mv(pair.fulfiller)]() mutable {
      try {
        done->fulfill(replayDatabase(job, std::move(config), std::filesystem::temp_directory_path(),
            [] { return true; }));
      } catch (...) {
        done->reject(kj::getCaughtExceptionAsKj());
      }
    });
    auto reply = co_await pair.promise;
    co_return reply->prior;
  }
};

void movingListing(kj::AsyncIoContext& io) {
  Fixture f(io);
  std::string page(512, 'a');
  auto pages = [&](const ltx::Page& visit) { visit(1, page); };
  auto sum = ltx::databaseChecksum(512, ltx::buildSidecar(512, 1, pages).checksums);
  auto format = ltx::codec().outputFormat();
  ltx::codec().write({format.version, format.flags, 512, 1, 1, 1, 0, 1000},
      sum, pages, [&](auto bytes) { f.bucket.files[key(first)] += bytes; });

  // The exposed PUT appears between scans A and B. B must be repeated
  // exactly once before any replay, even if both scans had valid plans.
  f.bucket.visibility = {false, true, true};
  auto found = f.capture().wait(io.waitScope);
  KJ_REQUIRE(f.bucket.lists == 3 && f.bucket.reads == 1 && found->history.plan().through == 1 &&
      found->history.checksum() == sum, "missed the late publication");
  f.bucket.lists = 0;
  f.bucket.visibility = {true, false, true, true};
  auto again = f.capture().wait(io.waitScope);
  KJ_REQUIRE(f.bucket.lists == 4 && f.bucket.reads == 2 && again->history.checksum() == sum,
      "accepted nonconsecutive owner listings");
}

}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  movingListing(io);
}
