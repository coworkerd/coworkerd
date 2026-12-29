// Unit tests for ObjectStoreMembership's control-plane registration ordering and startup retry rules.
#include "kept-owners.h"
#include "membership.h"
#include "catalog/node-admission.h"
#include "catalog/registration-fence.h"
#include "state/node-bucket.h"
#include "object-state.h"
#include "support.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/debug.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

// The disk has no room for the files that this program writes itself.
static bool fullDisk = false;
extern "C" ssize_t write(int fd, const void* bytes, size_t size) {
  struct stat info;
  if (fullDisk && fstat(fd, &info) == 0 && S_ISREG(info.st_mode)) {
    errno = ENOSPC;
    return -1;
  }
  iovec whole{const_cast<void*>(bytes), size};
  return writev(fd, &whole, 1);
}

namespace coworkerd {
namespace {

std::string httpDateNow() {
  const auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  std::tm utc{};
  gmtime_r(&now, &utc);
  char buf[64] = {};
  std::strftime(buf, sizeof(buf), "%a, %d %b %Y %H:%M:%S GMT", &utc);
  return buf;
}

std::string isoTimeNow(int ageSeconds = 0) {
  const auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()) - ageSeconds;
  std::tm utc{};
  gmtime_r(&now, &utc);
  char buf[64] = {};
  std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &utc);
  return buf;
}

std::string urlDecode(std::string_view text) {
  std::string out;
  out.reserve(text.size());
  for (size_t i = 0; i < text.size(); ++i) {
    if (text[i] == '%' && i + 2 < text.size()) {
      auto hex = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
      };
      const int hi = hex(text[i + 1]), lo = hex(text[i + 2]);
      if (hi >= 0 && lo >= 0) {
        out.push_back(static_cast<char>((hi << 4) | lo));
        i += 2;
        continue;
      }
    }
    out.push_back(text[i]);
  }
  return out;
}

std::string xmlEscape(std::string_view text) {
  std::string out;
  for (char c : text) {
    if (c == '&') out += "&amp;";
    else if (c == '<') out += "&lt;";
    else if (c == '>') out += "&gt;";
    else out.push_back(c);
  }
  return out;
}

struct StoredObject {
  std::string bytes;
  std::string etag;
  std::string lastModified;
};

class MockS3 final: public kj::HttpService, private kj::TaskSet::ErrorHandler {
public:
  MockS3(kj::AsyncIoContext& io, const kj::HttpHeaderTable& headerTable)
      : headerTable(headerTable), server(io.provider->getTimer(), headerTable, *this), tasks(*this) {
    auto addr = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope);
    listener = addr->listen();
    port = listener->getPort();
    tasks.add(server.listenHttp(*listener));
  }

  ObjectStoreConfig storeConfig() const {
    ObjectStoreConfig c;
    c.backend = "s3";
    c.endpoint = "http://127.0.0.1:" + std::to_string(port);
    c.bucket = "coworkerd";
    c.accessKey = "test-key";
    c.secretKey = "test-secret";
    c.max503Retries = 0;
    return c;
  }

  void put(const std::string& key, std::string bytes, std::string etag = {}) {
    if (etag.empty()) etag = "\"" + sha256Hex(bytes).substr(0, 32) + "\"";
    objects[key] = {std::move(bytes), std::move(etag), isoTimeNow()};
  }

  void addGhostListedKey(const std::string& key, std::string etag = "\"ghost\"") {
    ghostKeys[key] = {std::move(etag), isoTimeNow()};
  }

  std::string missing;
  bool holdPutReply = false, failListing = false;
  uint createStatus = 0, deferCreate = 0;
  unsigned conflicts = 0;
  std::map<std::string, unsigned> puts;
  std::function<void(const std::string&, const std::string&)> onCreate;
  std::function<std::string(const std::string& prefix)> onList;
  // Optional hook invoked on GET for a specific key; returning non-zero overrides the HTTP status, or hold() blocks.
  std::function<kj::Promise<std::optional<uint>>(const std::string& key)> onGet;
  std::function<void(const std::string& key)> onPut;
  // Invoked before a DELETE takes effect.
  std::function<void(const std::string& key)> onDelete;
  std::map<std::string, StoredObject> objects;
  std::map<std::string, std::pair<std::string, std::string>> ghostKeys;  // key -> (etag, lastModified)

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody, Response& response) override {
    const std::string body = (co_await requestBody.readAllText(1 << 20)).cStr();
    std::string target(url.cStr(), url.size());
    std::string query;
    if (const auto q = target.find('?'); q != std::string::npos) {
      query = target.substr(q + 1);
      target.resize(q);
    }
    const std::string_view bucketPrefix = "/coworkerd/";
    std::string key;
    if (std::string_view(target).starts_with(bucketPrefix)) key = urlDecode(std::string_view(target).substr(bucketPrefix.size()));

    auto send = [&](uint status, const char* text, std::string payload, std::string etag = {},
        const char* contentType = "application/octet-stream") -> kj::Promise<void> {
      kj::HttpHeaders replyHeaders(headerTable);
      replyHeaders.set(kj::HttpHeaderId::DATE, kj::str(httpDateNow().c_str()));
      replyHeaders.setPtr(kj::HttpHeaderId::CONTENT_TYPE, contentType);
      if (!etag.empty()) replyHeaders.addPtr("ETag", kj::str(etag.c_str()));
      auto owned = kj::heap<std::string>(std::move(payload));
      auto stream = response.send(status, text, replyHeaders, owned->size());
      if (owned->empty()) return kj::READY_NOW;
      auto write = stream->write(kj::arrayPtr(owned->data(), owned->size()).asBytes());
      return write.attach(kj::mv(stream), kj::mv(owned));
    };

    if (method == kj::HttpMethod::GET && query.find("list-type=2") != std::string::npos) {
      std::string prefix;
      std::istringstream params(query);
      for (std::string item; std::getline(params, item, '&');) {
        if (item.starts_with("prefix=")) prefix = urlDecode(item.substr(7));
      }
      if (failListing) co_return co_await send(503, "Unavailable", "");
      if (onList) {
        auto next = onList(prefix);
        if (!next.empty()) {
          co_return co_await send(200, "OK", "<ListBucketResult><IsTruncated>true</IsTruncated>"
              "<NextContinuationToken>" + next + "</NextContinuationToken></ListBucketResult>", {}, "application/xml");
        }
      }
      std::ostringstream xml;
      xml << "<ListBucketResult><IsTruncated>false</IsTruncated>";
      std::map<std::string, std::tuple<size_t, std::string, std::string>> listed;
      for (const auto& [k, obj] : objects) {
        if (k.starts_with(prefix)) listed[k] = {obj.bytes.size(), obj.etag, obj.lastModified};
      }
      for (const auto& [k, meta] : ghostKeys) {
        if (k.starts_with(prefix) && !listed.contains(k)) listed[k] = {10, meta.first, meta.second};
      }
      for (const auto& [k, info] : listed) {
        xml << "<Contents><Key>" << xmlEscape(k) << "</Key><Size>" << std::get<0>(info)
            << "</Size><ETag>" << xmlEscape(std::get<1>(info)) << "</ETag><LastModified>"
            << std::get<2>(info) << "</LastModified></Contents>";
      }
      xml << "</ListBucketResult>";
      co_return co_await send(200, "OK", xml.str(), {}, "application/xml");
    }

    if (method == kj::HttpMethod::PUT) {
      ++puts[key];
      bool ifNoneMatch = false;
      headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
        if (strcasecmp(name.cStr(), "if-none-match") == 0 && value == "*") ifNoneMatch = true;
      });
      if (ifNoneMatch && onCreate) onCreate(key, body);
      if (ifNoneMatch && deferCreate) {
        if (holdPutReply) co_await kj::Promise<void>(kj::NEVER_DONE);
        co_return co_await send(deferCreate, "Deferred", "");
      }
      if (ifNoneMatch && objects.contains(key)) {
        ++conflicts;
        co_return co_await send(412, "Precondition Failed", "");
      }
      put(key, body);
      if (onPut) onPut(key);
      if (ifNoneMatch && createStatus) co_return co_await send(createStatus, "Unavailable", "");
      if (holdPutReply) co_await kj::Promise<void>(kj::NEVER_DONE);
      co_return co_await send(200, "OK", "", objects.at(key).etag);
    }

    if (method == kj::HttpMethod::DELETE) {
      if (onDelete) onDelete(key);
      objects.erase(key);
      co_return co_await send(204, "No Content", "");
    }

    if (method == kj::HttpMethod::GET) {
      if (onGet) {
        auto overrideStatus = co_await onGet(key);
        if (overrideStatus.has_value()) {
          co_return co_await send(*overrideStatus, *overrideStatus == 404 ? "Not Found" : "Service Unavailable", "");
        }
      }
      auto found = objects.find(key);
      if (found == objects.end()) co_return co_await send(404, "Not Found", missing);
      co_return co_await send(200, "OK", found->second.bytes, found->second.etag);
    }

    co_return co_await send(405, "Method Not Allowed", "");
  }

private:
  void taskFailed(kj::Exception&&) override {}

  const kj::HttpHeaderTable& headerTable;
  kj::HttpServer server;
  kj::Own<kj::ConnectionReceiver> listener;
  kj::TaskSet tasks;
  uint port = 0;
};

MembershipConfig testMembershipConfig(const std::string& advertised) {
  MembershipConfig c;
  c.backend = "objectStore";
  c.advertisedAddress = advertised;
  c.ttlSeconds = 6;
  c.heartbeatIntervalMs = 500;
  c.livenessGraceMs = 2000;
  c.listIntervalMs = 50;
  c.startupTimeoutMs = 10000;
  c.retryMs = 50;
  c.createSettleMs = 0;
  return c;
}

void pumpUntil(kj::AsyncIoContext& io, const std::function<bool()>& condition, uint32_t timeoutMs, const char* what) {
  auto& timer = io.provider->getTimer();
  const auto deadline = timer.now() + timeoutMs * kj::MILLISECONDS;
  while (!condition()) {
    KJ_REQUIRE(timer.now() < deadline, "timed out waiting for condition", what);
    timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
  }
}

MemberRecord generationPeer(uint32_t generation) {
  MemberRecord peer;
  peer.nodeId = "node-legacy";
  peer.epoch = 1;
  peer.address = "127.0.0.1:19802";
  peer.instance = "legacy-instance";
  peer.interNodeGeneration = generation;
  return peer;
}

std::string withoutGeneration(const MemberRecord& record) {
  auto bytes = memberRecordJson(record);
  const auto at = bytes.find(",\"interNodeGeneration\":");
  KJ_REQUIRE(at != std::string::npos);
  return bytes.substr(0, at) + "}";
}

void testRegistrationDirectory() {
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  auto& timer = io.provider->getTimer();
  auto& network = io.provider->getNetwork();
  MockS3 store(io, *headers);
  store.missing = "<Error><Code>NoSuchKey</Code></Error>";
  auto bucket = state::newBucket(state::integration::FORMAT);
  state::MemberFeatures local{"west", bucket.clusterId, {"known"}};
  store.put(state::key(state::Marker::BUCKET), state::encodeBucket(bucket));
  ObjectStore client(store.storeConfig(), network, timer);
  auto name = (std::filesystem::temp_directory_path() / "node-admission-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(name.data()) != nullptr, "cannot create temporary directory");
  std::filesystem::path path(name);
  KJ_DEFER(std::error_code error; std::filesystem::remove_all(path, error));
  state::integration::SetupStore markers(client);
  state::integration::NodeBucket node(markers, bucket, local, path);
  node.checkMarker().wait(io.waitScope);
  const auto file = path / "node-registration";
  const auto prefix = state::memberEpochsPrefix(local.memberId);

  struct Authority final: data::VoluntaryDepartureStore, catalog::RegistrationWindow<ObjectStore> {
    bool held = true, allow = true, pending = false, leaving = false;
    unsigned loads = 0, writes = 0;
    std::function<void()> onLoad;
    kj::Promise<std::optional<data::VoluntaryDepartureState>> load(std::string id) override {
      KJ_REQUIRE(id == "west", "wrong departure binding");
      ++loads;
      if (onLoad) onLoad();
      if (!leaving) co_return std::nullopt;
      data::VoluntaryDepartureState state;
      state.retirementDispatched = true;
      co_return state;
    }
    kj::Promise<data::VoluntaryDepartureState> update(std::string,
        std::function<void(data::VoluntaryDepartureState&)>) override { KJ_UNREACHABLE; }
    bool heldFor(const ObjectStore&, const state::Bucket&, const state::MemberFeatures&,
        const state::NodeRegistration&) const override { return held; }
    bool begin() override {
      if (!allow || pending) return false;
      ++writes;
      pending = true;
      return true;
    }
    void settled() override { KJ_REQUIRE(std::exchange(pending, false), "settled twice"); }
  } authority;
  bool owned = true;
  unsigned stops = 0;
  auto connect = [&](std::string instance) {
    return catalog::nodeAdmission(path, bucket, local, instance, authority, authority,
        [&] { return owned; }, [&] { ++stops; });
  };
  auto open = [&](const std::string& instance) { return connect(instance).membership; };
  auto rejects = [](auto operation) {
    try { operation(); }
    catch (const kj::Exception&) { return; }
    KJ_FAIL_REQUIRE("unexpectedly accepted directory identity");
  };
  MemberRecord first{"west", "peer:1", "active", std::string(32, '1'), 1};
  MemberRecord next{"west", "peer:1", "active", std::string(32, '2'), 2};
  auto activate = [&](Membership::EpochAdmission& binding, MemberRecord record) {
    return binding.activate(client, std::move(record), timer, 0).wait(io.waitScope);
  };
  auto one = memberRegistrationKey("west", 1), two = memberRegistrationKey("west", 2);
  std::string before;
  store.onPut = [&](const std::string& key) {
    if (key.starts_with(prefix)) {
      KJ_REQUIRE(authority.pending, "unreserved registration");
      before = readFile(file);
    }
  };
  const auto firstBytes = bucket.clusterId + "\nwest\n1 " + first.instance + "\n";
  {
    auto binding = open(first.instance);
    rejects([&] { open(next.instance); });
    KJ_REQUIRE(!binding.current(first) && !activate(binding, next), "accepted foreign instance");
    auto wrong = first;
    wrong.nodeId = "east";
    KJ_REQUIRE(!activate(binding, wrong), "accepted foreign node");
    // Without room for the registration the node does not stop. It says so to
    // the caller, which tries again.
    fullDisk = true;
    rejects([&] { activate(binding, first); });
    fullDisk = false;
    KJ_REQUIRE(!stops && !authority.writes && !binding.current(first), "a full disk stopped the node");
    KJ_REQUIRE(activate(binding, first) && binding.current(first) && before == firstBytes &&
        !binding.current(wrong) && authority.writes == 1 && !authority.pending && !stops,
        "first publication lacked its identity");
    wrong = first;
    ++wrong.epoch;
    KJ_REQUIRE(!binding.current(wrong), "accepted foreign epoch");
    wrong = first;
    wrong.instance = next.instance;
    KJ_REQUIRE(!binding.current(wrong), "accepted foreign process");
    auto other = ObjectStore(store.storeConfig(), network, timer);
    wrong = first;
    wrong.epoch = 2;
    KJ_REQUIRE(!binding.activate(other, wrong, timer, 0).wait(io.waitScope), "retargeted membership client");
    // A replacement can prepare locally without getting a PUT reservation.
    // The old lease expired before the new attempt and must stay fenced.
    authority.allow = false;
    KJ_REQUIRE(!activate(binding, wrong) && !binding.current(first), "revived the previous epoch");
    authority.allow = true;
    owned = false;
    KJ_REQUIRE(!activate(binding, wrong) && stops == 1, "kept serving after ownership loss");
    owned = true;
    KJ_REQUIRE(!activate(binding, wrong) && stops == 1, "revived a fenced session");
  }
  const auto preparedBytes = firstBytes + "2 " + first.instance + "\n";
  // A new disk, a moved binding under another node or cluster, and
  // a corrupted or partial file must not publish over the newest epoch.
  local.memberId = "east";
  rejects([&] { open(next.instance); });
  local.memberId = "west";
  std::filesystem::rename(file, path / "saved");
  {
    auto fresh = open(next.instance);
    rejects([&] { activate(fresh, next); });
    KJ_REQUIRE(!std::filesystem::exists(file), "adopted bucket evidence on an empty disk");
  }
  auto original = bucket;
  bucket = state::newBucket(state::integration::FORMAT);
  local.clusterId = bucket.clusterId;
  rejects([&] { open(next.instance); });
  bucket = original;
  local.clusterId = bucket.clusterId;
  for (const auto& broken: {firstBytes.substr(0, firstBytes.size() - 1), firstBytes + "x",
      firstBytes + "1 " + next.instance + "\n", firstBytes + "2 " + std::string(32, 'g') + "\n"}) {
    std::ofstream(file, std::ios::binary) << broken;
    rejects([&] { open(next.instance); });
  }
  std::filesystem::rename(path / "saved", file);
  auto winner = store.objects.at(one);
  for (bool otherCluster: {false, true}) {
    auto record = first;
    auto member = local;
    if (otherCluster) member.clusterId = state::newBucket(bucket.format).clusterId;
    else record.instance = next.instance;
    store.put(one, state::encodeNodeRegistration(record, member));
    auto binding = open(next.instance);
    rejects([&] { activate(binding, next); });
    KJ_REQUIRE(authority.writes == 1 && readFile(file) == preparedBytes, "published despite mismatched evidence");
  }
  store.objects.erase(one);
  {
    auto binding = open(next.instance);
    rejects([&] { activate(binding, next); });
    KJ_REQUIRE(readFile(file) == preparedBytes, "lost previously confirmed identity");
  }
  store.objects[one] = winner;

  // A repeated cursor is an error even before the first nonempty page.
  // Then a fresh, complete walk sees a newer entry on the second page.
  unsigned pages = 0;
  store.onList = [&](const std::string& group) -> std::string {
    if (group != prefix || ++pages > 3) return {};
    return pages == 2 ? "B" : "A";
  };
  {
    auto binding = open(next.instance);
    auto priorStops = stops;
    rejects([&] { activate(binding, next); });
    KJ_REQUIRE(pages == 3 && stops == priorStops && readFile(file) == preparedBytes, "accepted an incomplete scan");
    store.addGhostListedKey(memberRegistrationKey("west", 9));
    store.onList = [&](const std::string& group) -> std::string {
      return group == prefix && ++pages == 4 ? "A" : "";
    };
    rejects([&] { activate(binding, next); });
    KJ_REQUIRE(pages == 5 && stops == priorStops + 1 && readFile(file) == preparedBytes,
        "overlooked the newest registration");
    store.ghostKeys.clear();
    store.onList = {};
  }
  {
    auto binding = open(next.instance);
    auto old = readFile(file);
    store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
      if (key == state::key(state::RetiredNodeKey{"west"})) authority.held = false;
      co_return std::nullopt;
    };
    KJ_REQUIRE(!activate(binding, next) && !authority.held && readFile(file) == old,
        "rewrote local evidence outside admission");
    store.onGet = {};
    authority.held = true;
    authority.allow = false;
    KJ_REQUIRE(!activate(binding, next) && !store.objects.contains(two) &&
        readFile(file) == firstBytes + "2 " + next.instance + "\n", "lost the previous registration");
    authority.allow = true;
  }
  const auto archive = path / "node-registration.1";
  KJ_REQUIRE(readFile(archive) == firstBytes, "replaced earlier evidence");
  std::filesystem::rename(archive, path / "earlier");
  std::ofstream(archive) << bucket.clusterId << "\nwest\n1 " << next.instance << '\n';
  {
    auto binding = open(next.instance);
    rejects([&] { activate(binding, next); });
    KJ_REQUIRE(!store.objects.contains(two), "ignored conflicting historical proof");
  }
  std::filesystem::rename(path / "earlier", archive);
  next.instance.assign(32, '3');
  auto retired = state::key(state::RetiredNodeKey{"west"});
  const auto retirement = data::encodeRetirement({"west", "done", "operator", 1}, bucket.format);
  for (bool departure: {false, true}) {
    auto binding = open(next.instance);
    auto priorStops = stops;
    if (departure) authority.leaving = true;
    else store.put(retired, retirement);
    KJ_REQUIRE(!activate(binding, next) && stops == priorStops + 1 &&
        !store.objects.contains(two) && authority.writes == 1, "ignored departure or retirement");
    store.objects.erase(retired);
    authority.leaving = false;
  }
  {
    // Lose only the publication grant at the last departure read.
    auto binding = open(next.instance);
    authority.loads = 0;
    authority.onLoad = [&] { if (authority.loads == 3) authority.held = false; };
    KJ_REQUIRE(!activate(binding, next) && !binding.current(next) && store.objects.contains(two) &&
        before == firstBytes + "2 " + next.instance + "\n", "activated after losing the grant");
    authority.onLoad = {};
    authority.held = true;
  }
  // Start real membership on that same disk after the failed activation.
  auto config = testMembershipConfig("127.0.0.1:19601");
  config.createSettleMs = 5;
  auto membership = newMembership(config, "west", config.advertisedAddress, {}, network, timer, *headers, store.storeConfig());
  auto third = next;
  third.instance = membership->view().instance;
  third.epoch = 3;
  auto live = connect(third.instance);
  auto& evidence = *live.directory;
  state::NodeRegistration originalId{first.nodeId, first.instance, first.epoch};
  state::NodeRegistration currentId{third.nodeId, third.instance, third.epoch};
  KJ_REQUIRE(!evidence.boundNodeId() && !evidence.recorded(originalId), "inactive directory provided evidence");
  membership->installEpochAdmission(live.membership);
  store.objects.at(two).lastModified = "2000-01-01T00:00:00Z";
  store.objects.at(one).lastModified = "2000-01-01T00:00:00Z";
  membership->start().wait(io.waitScope);
  KJ_REQUIRE(membership->view().epoch == "3" && store.objects.contains(memberHeartbeatKey("west", 3)) &&
      before == bucket.clusterId + "\nwest\n2 " + next.instance + "\n3 " + membership->view().instance + "\n" &&
      authority.writes == 3 && !authority.pending, "restart did not preserve the last winner");
  authority.held = false;
  KJ_REQUIRE(evidence.recorded(originalId) && evidence.recorded(currentId) &&
      evidence.boundNodeId() == first.nodeId && state::registrationActive(evidence, currentId).wait(io.waitScope),
      "lost first epoch after two restarts");
  KJ_REQUIRE(!evidence.recorded({"other", first.instance, 1}) && !evidence.recorded({"west", next.instance, 1}) &&
      !evidence.activateIfCurrent(originalId) && !evidence.activateIfCurrent({"west", next.instance, 3}) &&
      !evidence.activateIfCurrent({"west", third.instance, 1}) && !evidence.activateIfCurrent({"east", third.instance, 3}) &&
      !evidence.bindAndFlush(originalId).wait(io.waitScope), "old evidence granted authority");
  rejects([&] { evidence.newest("other").wait(io.waitScope); });
  store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
    if (key == memberRegistrationKey("west", 3)) co_return 503u;
    co_return std::nullopt;
  };
  rejects([&] { evidence.newest("west").wait(io.waitScope); });
  store.onGet = {};
  KJ_REQUIRE(live.membership.current(third), "lost registration on read outage or window release");
  auto waiting = kj::newPromiseAndFulfiller<void>();
  bool checkedRetirement = false;
  store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
    if (key == retired) {
      checkedRetirement = true;
      co_await waiting.promise;
    }
    co_return std::nullopt;
  };
  auto stale = evidence.retired("west").eagerlyEvaluate(nullptr);
  pumpUntil(io, [&] { return checkedRetirement; }, 2000, "retirement observation");
  owned = false;
  waiting.fulfiller->fulfill();
  rejects([&] { stale.wait(io.waitScope); });
  store.onGet = {};
  KJ_REQUIRE(!evidence.recorded(originalId) && !evidence.boundNodeId() && !evidence.activateIfCurrent(currentId),
      "lost ownership during observation");
  KJ_REQUIRE(!live.membership.current(third), "accepted a lost directory");
  owned = true;
  KJ_REQUIRE(!live.membership.current(third), "restored a fenced process");
  authority.held = true;
  membership->stop().wait(io.waitScope);
  membership = nullptr;
  live = {};
  for (unsigned step = 0; step < 3; ++step) {
    next.instance.assign(32, char('4' + step));
    next.epoch = 4 + step;
    auto restarted = connect(next.instance);
    KJ_REQUIRE(activate(restarted.membership, next), "could not restart");
    const auto key = memberRegistrationKey("west", next.epoch);
    auto previous = store.objects.at(key);
    const auto prior = stops;
    if (step == 0) {
      store.onGet = [&](const std::string& request) -> kj::Promise<std::optional<uint>> {
        if (request == key) owned = false;
        co_return std::nullopt;
      };
      rejects([&] { restarted.directory->newest("west").wait(io.waitScope); });
      store.onGet = {};
      owned = true;
    } else if (step == 1) {
      auto other = local;
      other.clusterId = state::newBucket(bucket.format).clusterId;
      store.put(key, state::encodeNodeRegistration(next, other));
      rejects([&] { restarted.directory->newest("west").wait(io.waitScope); });
      store.objects[key] = previous;
    } else {
      store.put(retired, retirement);
      KJ_REQUIRE(restarted.directory->retired("west").wait(io.waitScope), "missed retirement");
      store.objects.erase(retired);
    }
    KJ_REQUIRE(stops == prior + 1 && !restarted.membership.current(next) &&
        !restarted.directory->recorded(originalId), "observation left a fenced process active", step);
  }
  next.instance.assign(32, '7');
  next.epoch = 7;
  auto last = open(next.instance);
  store.holdPutReply = true;
  {
    auto held = last.activate(client, next, timer, 0).eagerlyEvaluate(nullptr);
    pumpUntil(io, [&] { return store.objects.contains(memberRegistrationKey("west", 7)); },
        2000, "held publication");
    KJ_REQUIRE(!last.current(next), "activated while the registration was outstanding");
  }
  // A cancelled caller may not prepare another epoch over the pending PUT.
  auto loads = authority.loads;
  ++next.epoch;
  KJ_REQUIRE(authority.pending && !activate(last, next) && authority.loads == loads &&
      !store.objects.contains(memberRegistrationKey("west", 8)), "forgot an outstanding request");
}

std::string registration(uint64_t epoch) {
  return state::key(state::MemberKey{"west", epoch, state::MemberKey::REGISTRATION});
}

std::string heartbeat(uint64_t epoch) {
  return state::key(state::MemberKey{"west", epoch, state::MemberKey::HEARTBEAT});
}

// The loopback server observes every conditional attempt, including a
// failed condition. The admission client and directory are real.
struct PublicationSite final: data::VoluntaryDepartureStore {
  kj::AsyncIoContext io = kj::setupAsyncIo();
  kj::Own<kj::HttpHeaderTable> headers = kj::HttpHeaderTable::Builder().build();
  kj::Timer& timer = io.provider->getTimer();
  MockS3 store{io, *headers};
  ObjectStore client{store.storeConfig(), io.provider->getNetwork(), timer};
  state::Bucket bucket = state::newBucket(state::integration::FORMAT);
  state::MemberFeatures local{"west", bucket.clusterId, {"old"}};
  MemberRecord first{"west", "old:12", "active", std::string(32, 'a'), 1, 456, 789};
  MemberRecord second{"west", "new:34", "active", std::string(32, 'b'), 2, 987, 1234};
  const std::string one = registration(1), two = registration(2);
  std::filesystem::path path, file, pending, request;
  std::vector<std::pair<std::string, std::string>> creates;
  bool exclusive = true, leaving = false, interrupt = false;
  unsigned loads = 0, stops = 0;
  std::unique_ptr<catalog::RegistrationFence> fence;
  catalog::NodeAdmission admission;

  explicit PublicationSite(std::string nodeId = "west") {
    first.nodeId = second.nodeId = local.memberId = std::move(nodeId);
    auto name = (std::filesystem::temp_directory_path() / "node-publication-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(name.data()) != nullptr, "cannot create publication directory");
    path = name;
    file = path / "node-registration";
    pending = path / "node-registration.pending";
    request = path / "node-registration.request";
    store.missing = "<Error><Code>NoSuchKey</Code></Error>";
    store.put(state::key(state::Marker::BUCKET), state::encodeBucket(bucket));
    state::integration::SetupStore markers(client);
    state::integration::NodeBucket node(markers, bucket, local, path);
    node.checkMarker().wait(io.waitScope);
    store.onCreate = [&](const std::string& key, const std::string& body) {
      if (key.starts_with(state::memberEpochsPrefix(local.memberId))) {
        KJ_REQUIRE(std::filesystem::equivalent(pending, file) && readFile(request) == body,
            "sent before reserving exact request");
        creates.emplace_back(key, body);
      }
    };
  }
  ~PublicationSite() noexcept override {
    close();
    std::error_code error;
    std::filesystem::remove_all(path, error);
  }

  void close() {
    admission = {};
    fence.reset();
  }
  void open(const std::string& instance) {
    fence = std::make_unique<catalog::RegistrationFence>(path, bucket, local, instance,
        [&] { return exclusive && !(interrupt && std::filesystem::exists(pending)); });
    admission = catalog::nodeAdmission(path, bucket, local, instance, *this, *fence,
        [&] { return fence->owns(); }, [&] { ++stops; });
  }
  kj::Promise<std::optional<data::VoluntaryDepartureState>> load(std::string node) override {
    KJ_REQUIRE(node == local.memberId, "wrong departure check");
    ++loads;
    if (!leaving) co_return std::nullopt;
    data::VoluntaryDepartureState result;
    result.retirementDispatched = true;
    co_return result;
  }
  kj::Promise<data::VoluntaryDepartureState> update(std::string,
      std::function<void(data::VoluntaryDepartureState&)>) override { KJ_UNREACHABLE; }

  bool activate(const MemberRecord& record) {
    return admission.membership.activate(client, record, timer, 0).wait(io.waitScope);
  }
  void rejected(const MemberRecord& record, bool uncertain = false) {
    try { activate(record); }
    catch (const kj::Exception& error) {
      KJ_REQUIRE(isWriteOutcomeUnknown(error) == uncertain, "lost the write outcome", error);
      return;
    }
    KJ_FAIL_REQUIRE("did not reject the failed registration");
  }
  void beforeSend() {
    // End the first session on the last ownership check, after begin()
    // has flushed the link but before the conditional request is sent.
    interrupt = true;
    open(first.instance);
    rejected(first);
    KJ_REQUIRE(stops == 1 && creates.empty() && std::filesystem::equivalent(pending, file) &&
        readFile(request) == state::encodeNodeRegistration(first, local), "lost the pre-send reservation");
    close();
    interrupt = false;
    stops = 0;
  }
  auto membership() {
    auto config = testMembershipConfig("127.0.0.1:19601");
    config.heartbeatIntervalMs = 150;
    config.createSettleMs = 5;
    auto result = newMembership(config, "west", config.advertisedAddress, {},
        io.provider->getNetwork(), timer, *headers, store.storeConfig());
    open(result->view().instance);
    result->installEpochAdmission(admission.membership);
    return result;
  }
};

void testRegistrationRestart() {
  PublicationSite s;
  s.beforeSend();
  auto original = readFile(s.request);
  s.local.known = {"new"};
  auto live = s.membership();
  std::vector<std::string> epochs;
  live->onEpochChange([&] { epochs.push_back(live->view().epoch); });
  live->start().wait(s.io.waitScope);
  KJ_REQUIRE(s.creates.size() == 2 && s.creates[0].first == s.one && s.creates[0].second == original &&
      s.creates[1].first == s.two && s.store.objects.at(s.one).bytes == original &&
      !s.store.puts.contains(heartbeat(1)) &&
      s.store.puts.contains(heartbeat(2)) &&
      s.store.objects.contains(heartbeat(2)) && epochs == std::vector<std::string>{"2"} &&
      live->view().heldEpochs == std::set<std::string>{"2"} && !s.stops, "served a replay or regenerated its bytes");
  KJ_REQUIRE(readFile(s.file) == s.bucket.clusterId + "\nwest\n1 " + s.first.instance +
      "\n2 " + live->view().instance + "\n" && !std::filesystem::exists(s.pending) &&
      !std::filesystem::exists(s.request), "did not retain the old winner");
  live->stop().wait(s.io.waitScope);
}

void testRegistrationLostReply() {
  PublicationSite s;
  s.open(s.first.instance);
  s.store.createStatus = 503;
  unsigned reads = 0;
  s.store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
    if (key == s.one && ++reads == 1) co_return 404u;
    co_return std::nullopt;
  };
  s.rejected(s.first, true);
  KJ_REQUIRE(std::filesystem::exists(s.pending) && s.store.objects.contains(s.one) && reads == 1,
      "negative read settled a lost create");
  s.close();
  s.open(s.second.instance);
  s.store.createStatus = 0;
  // A verified winner in the gate is enough. A redundant conditional
  // PUT would get 412 and its read-back would fail.
  s.store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
    if (key == s.one && ++reads > 2) co_return 503u;
    co_return std::nullopt;
  };
  KJ_REQUIRE(!s.activate(s.second) && !s.admission.membership.current(s.first) &&
      !s.admission.membership.current(s.second) && !std::filesystem::exists(s.pending) &&
      !std::filesystem::exists(s.request) && s.creates.size() == 1 && !s.store.conflicts &&
      reads == 2 && !s.stops, "ignored the verified winner");
  s.store.onGet = {};
  KJ_REQUIRE(s.activate(s.second) && s.creates.size() == 2 && s.creates.back().first == s.two,
      "could not advance after a lost reply");
}

void testRegistrationDelayed() {
  for (bool competing: {false, true}) {
    PublicationSite s;
    s.open(s.first.instance);
    s.store.deferCreate = 503;
    s.rejected(s.first, true);
    KJ_REQUIRE(s.creates.size() == 1 && !s.store.objects.contains(s.one) && std::filesystem::exists(s.pending),
        "NoSuchKey settled an outstanding create");
    s.close();
    s.open(s.second.instance);
    s.store.deferCreate = 409;
    s.rejected(s.second);
    KJ_REQUIRE(s.creates.size() == 2 && s.creates[0] == s.creates[1] && std::filesystem::exists(s.pending) &&
        !s.stops, "conflict without a winner settled the original");
    s.store.deferCreate = 0;
    auto observe = std::move(s.store.onCreate);
    auto winner = s.first;
    if (competing) winner.instance.assign(32, 'c');
    auto bytes = state::encodeNodeRegistration(winner, s.local);
    s.store.onCreate = [&](const std::string& key, const std::string& body) {
      observe(key, body);
      // A winner lands after the gate listed an empty prefix, just
      // before the store evaluates the replay's condition.
      if (key == s.one) s.store.put(key, bytes);
    };
    bool checked = false;
    s.store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
      if (key == s.one && std::filesystem::exists(s.pending)) checked = true;
      co_return std::nullopt;
    };
    if (competing) s.rejected(s.second);
    else KJ_REQUIRE(!s.activate(s.second), "replay activated a new epoch");
    KJ_REQUIRE(s.creates.size() == 3 && s.creates[0] == s.creates[2] && s.store.conflicts == 1 &&
        checked && s.store.objects.at(s.one).bytes == bytes && !std::filesystem::exists(s.pending) &&
        !s.admission.membership.current(s.first), "failed to settle a late winner on 412");
    if (competing) {
      KJ_REQUIRE(s.stops == 1 && !s.activate(s.second), "continued after a competitor won");
    } else {
      KJ_REQUIRE(!s.stops && s.activate(s.second) && s.creates.size() == 4 && s.creates.back().first == s.two,
          "could not advance after a conditional refusal");
    }
  }
}

void testRegistrationCompetition() {
  PublicationSite s;
  s.beforeSend();
  s.open(s.second.instance);
  auto competing = s.first;
  competing.instance.assign(32, 'c');
  auto winner = state::encodeNodeRegistration(competing, s.local);
  s.store.put(s.one, winner);
  s.rejected(s.second);
  KJ_REQUIRE(s.stops == 1 && !std::filesystem::exists(s.pending) && s.creates.empty() &&
      s.store.objects.at(s.one).bytes == winner && !s.admission.membership.current(s.second) &&
      !s.activate(s.second), "replaced a competitor or kept the settled reservation");
}

void testRegistrationDamage() {
  PublicationSite s;
  s.beforeSend();
  auto request = readFile(s.request);
  for (unsigned step = 0; step < 6; ++step) {
    if (step == 0) std::filesystem::remove(s.request);
    if (step == 1) std::ofstream(s.request) << "{";
    if (step == 2) std::ofstream(s.request) << state::encodeNodeRegistration(s.second, s.local);
    if (step == 3) {
      auto foreign = s.local;
      foreign.clusterId = state::newBucket(s.bucket.format).clusterId;
      std::ofstream(s.request) << state::encodeNodeRegistration(s.first, foreign);
    }
    if (step == 4) {
      std::ofstream(s.request) << request;
      std::filesystem::remove(s.pending);
      std::ofstream(s.pending) << readFile(s.file);
    }
    if (step == 5) {
      std::filesystem::remove(s.pending);
      std::filesystem::create_symlink(s.file, s.pending);
    }
    s.open(s.second.instance);
    s.rejected(s.second);
    KJ_REQUIRE(s.creates.empty() && s.stops == step + 1 && !s.activate(s.second) &&
        std::filesystem::exists(s.pending), "damaged directory admitted a successor", step);
    s.close();
  }
  std::filesystem::remove(s.pending);
  std::ofstream(s.request) << "{";
  s.open(s.second.instance);
  auto fresh = s.second;
  fresh.epoch = 1;
  KJ_REQUIRE(s.activate(fresh) && !std::filesystem::exists(s.request), "orphan request blocked startup");
}

void testRegistrationRequest() {
  unsigned refused = 0;
  for (unsigned step = 0; step < 4; ++step) {
    PublicationSite s;
    s.beforeSend();
    auto bytes = readFile(s.request);
    if (step == 0) bytes.insert(1, R"("format":1,)");
    if (step == 1) bytes.insert(1, R"("writtenAtUnixMs":789,)");
    if (step >= 2) {
      auto pos = bytes.find(':', bytes.find(R"("durableProcesses")")) + 1;
      bytes.replace(pos, bytes.find(',', pos) - pos, step == 2 ? "1.5" : "1.00000000000000001");
    }
    std::ofstream(s.request) << bytes;
    s.open(s.second.instance);
    bool rejected = false;
    try { s.activate(s.second); }
    catch (const kj::Exception&) { rejected = true; }
    if (rejected && s.stops == 1 && s.creates.empty() && std::filesystem::equivalent(s.pending, s.file) &&
        readFile(s.request) == bytes && !s.activate(s.second)) refused |= 1u << step;
  }
  KJ_REQUIRE(refused == 15, "invalid pending request was not preserved and rejected", refused);
}

void testRegistrationCancellation() {
  {
    PublicationSite confirmed;
    confirmed.open(confirmed.first.instance);
    {
      auto settling = confirmed.admission.membership.activate(
          confirmed.client, confirmed.first, confirmed.timer, 60000).eagerlyEvaluate(nullptr);
      pumpUntil(confirmed.io, [&] {
        return !confirmed.creates.empty() && !std::filesystem::exists(confirmed.pending);
      }, 2000, "confirmed create awaiting read-back");
    }
    KJ_REQUIRE(confirmed.activate(confirmed.first) && confirmed.creates.size() == 1,
        "resent a confirmed create after cancellation during the settling delay");
  }
  PublicationSite s;
  s.open(s.first.instance);
  s.store.deferCreate = 503;
  s.store.holdPutReply = true;
  {
    auto held = s.admission.membership.activate(s.client, s.first, s.timer, 0).eagerlyEvaluate(nullptr);
    pumpUntil(s.io, [&] { return !s.creates.empty(); }, 2000, "outstanding create");
    KJ_REQUIRE(!s.activate(s.first) && s.creates.size() == 1, "overlapping registration");
  }
  s.store.holdPutReply = false;
  KJ_REQUIRE(!s.store.objects.contains(s.one), "unapplied request landed early");
  auto candidate = s.first;
  candidate.epoch = 2;
  s.rejected(candidate, true);
  KJ_REQUIRE(std::filesystem::exists(s.pending) && s.creates.size() == 2 &&
      s.creates[1] == s.creates[0] && !s.store.objects.contains(s.two), "overwrote an unresolved predecessor");
  s.store.deferCreate = 0;
  s.leaving = true;
  KJ_REQUIRE(!s.activate(candidate) && s.stops == 1 && s.creates.size() == 2 &&
      std::filesystem::exists(s.pending), "replay bypassed departure");
  s.close();
  s.leaving = false;
  s.open(s.second.instance);
  s.store.put(state::key(state::RetiredNodeKey{"west"}),
      data::encodeRetirement({"west", "done", "operator", 1}, s.bucket.format));
  KJ_REQUIRE(!s.activate(s.second) && s.stops == 2 && s.creates.size() == 2 &&
      std::filesystem::exists(s.pending), "replay bypassed retirement");
}

void testRegistrationOwnership() {
  KJ_REQUIRE(registration(2) == memberRegistrationKey("west", 2) && heartbeat(2) == memberHeartbeatKey("west", 2),
      "registration and membership disagree on epoch keys");
  PublicationSite s;
  s.open(s.first.instance);
  {
    auto shared = s.fence->duplicateDirectory();
    int flags;
    KJ_SYSCALL(flags = ::fcntl(shared, F_GETFD));
    KJ_REQUIRE(flags & FD_CLOEXEC, "registration directory escaped across exec");
    // A duplicate shares the current lock. An independent open fails.
    KJ_SYSCALL(::flock(shared, LOCK_EX | LOCK_NB));
  }
  bool blocked = false;
  try { catalog::RegistrationFence duplicate(s.path, s.bucket, s.local, s.first.instance, [] { return true; }); }
  catch (const kj::Exception&) { blocked = true; }
  KJ_REQUIRE(blocked && s.activate(s.first) && s.fence->owns(), "two owners in one directory");
  auto other = ObjectStore(s.store.storeConfig(), s.io.provider->getNetwork(), s.timer);
  state::NodeRegistration id{"west", s.first.instance, 1};
  auto changed = s.local;
  changed.known.clear();
  KJ_REQUIRE(s.fence->heldFor(s.client, s.bucket, s.local, id) &&
      !s.fence->heldFor(other, s.bucket, s.local, id) && !s.fence->heldFor(s.client, s.bucket, changed, id) &&
      !s.fence->heldFor(s.client, s.bucket, s.local, {"west", s.first.instance, 2}) &&
      !s.fence->begin(), "unbound or reused authority");
  s.exclusive = false;
  KJ_REQUIRE(!s.fence->owns() && !s.admission.membership.current(s.first), "continued after ownership loss");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { s.fence->duplicateDirectory(); }) != kj::none,
      "duplicated a lost registration grant");
  s.exclusive = true;
  KJ_REQUIRE(!s.fence->owns() && !s.activate(s.first) && s.stops == 1, "restored lost authority");
}

void testEpochExhaustion() {
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headers);
  auto config = testMembershipConfig("127.0.0.1:19801");
  const auto last = memberRegistrationKey("node-1", state::MAX_COUNTER);
  store.put(last, memberRecordJson(MemberRecord{"node-1", config.advertisedAddress, "active", "old", state::MAX_COUNTER}));
  store.objects.at(last).lastModified = "2000-01-01T00:00:00Z";
  auto membership = newMembership(config, "node-1", config.advertisedAddress, {},
      io.provider->getNetwork(), io.provider->getTimer(), *headers, store.storeConfig());
  auto startup = membership->start().eagerlyEvaluate(nullptr);
  pumpUntil(io, [&] { return membership->view().lastError.find("epoch exhausted") != std::string::npos; },
      2000, "visible epoch exhaustion");
  KJ_REQUIRE(store.objects.size() == 1 && store.objects.contains(last) && membership->view().registrations == 0,
      "wrapped or replaced the last epoch");
}

void testRegistrationLimits() {
  testEpochExhaustion();
  PublicationSite s(std::string(255, 'x'));
  s.first.epoch = state::MAX_COUNTER - 1;
  s.second.epoch = state::MAX_COUNTER;
  s.second.instance = s.first.instance;
  s.open(s.first.instance);
  KJ_REQUIRE(s.activate(s.first), "first wide epoch");
  s.interrupt = true;
  s.rejected(s.second);
  auto snapshot = readFile(s.file);
  KJ_REQUIRE(snapshot.size() == 32 + 1 + 255 + 1 + 2 * (34 + state::DECIMAL_WIDTH) &&
      std::filesystem::equivalent(s.file, s.pending),
      "truncated full-width history");
  s.close();
  s.interrupt = false;
  auto fresh = s.second;
  fresh.instance.assign(32, 'c');
  s.open(fresh.instance);
  auto original = readFile(s.request);
  KJ_REQUIRE(!s.activate(fresh) && !s.activate(fresh) && s.creates.size() == 2 &&
      s.creates.back().second == original && !s.admission.membership.current(fresh) &&
      readFile(s.file) == snapshot && !std::filesystem::exists(s.pending),
      "overwrote or reused the last epoch");
}

void testGatedAuthority() {
  for (bool replay: {false, true}) {
    for (bool revoke: {false, true}) {
      PublicationSite s;
      if (replay) {
        s.beforeSend();
        s.open(s.second.instance);
      } else {
        s.open(s.first.instance);
        s.store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
          if (key == s.one) co_return 503u;
          co_return std::nullopt;
        };
        s.rejected(s.first);
      }
      auto feature = state::key(state::FeatureKey{"future"});
      auto kind = revoke ? state::Feature::MAY_IGNORE : state::Feature::MUST_UNDERSTAND;
      s.store.put(feature, state::encodeFeature({"future", kind, s.bucket.format}));
      bool checked = false;
      s.store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
        if (key == feature) {
          checked = true;
          if (revoke) s.exclusive = false;
        }
        co_return std::nullopt;
      };
      const auto& requested = replay ? s.second : s.first;
      KJ_REQUIRE(!s.activate(requested) && checked && s.stops == 1 &&
          !s.admission.membership.current(requested) && s.creates.size() == (replay ? 0 : 1) &&
          std::filesystem::exists(s.pending) == replay, "bypassed fresh admission", replay, revoke);
    }
  }
}

void testGatedCandidate() {
  for (bool changeProposal: {false, true}) {
    PublicationSite s;
    s.open(s.first.instance);
    s.store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
      if (key == s.one) co_return 503u;
      co_return std::nullopt;
    };
    s.rejected(s.first);
    s.store.onGet = {};
    // A retry and the read-back can agree on the same changed value.
    // Neither overrides the exact bytes of the confirmed create.
    auto changed = s.first;
    ++changed.writtenAtUnixMs;
    s.store.put(s.one, state::encodeNodeRegistration(changed, s.local));
    bool accepted = false;
    try { accepted = s.activate(changeProposal ? changed : s.first); }
    catch (const kj::Exception&) {}
    KJ_REQUIRE(!accepted && !s.admission.membership.current(changed) && s.creates.size() == 1,
        "accepted different bytes for a confirmed candidate", changeProposal);
  }
}

void testGatedReplay() {
  PublicationSite s;
  auto live = s.membership();
  live->start().wait(s.io.waitScope);
  unsigned reads = 0, polls = 0;
  s.store.onList = [&](const std::string& prefix) {
    // The late heartbeat for 1 is still fresh when we first wait after
    // settling 2. Expire it at the next identity poll.
    if (prefix == memberPrefix("west") && reads && !std::filesystem::exists(s.pending) && ++polls == 2)
      s.store.objects.at(heartbeat(1)).lastModified = "2000-01-01T00:00:00Z";
    return std::string{};
  };
  s.store.onPut = [&](const std::string& key) {
    if (key == s.two) {
      s.store.objects.at(heartbeat(1)).lastModified = isoTimeNow(1);
      s.store.createStatus = 503;
    }
  };
  s.store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
    if (key == s.two && ++reads == 1) {
      s.store.createStatus = 0;
      co_return 404u;
    }
    co_return std::nullopt;
  };
  for (const auto& key: {s.one, heartbeat(1)})
    s.store.objects.at(key).lastModified = "2000-01-01T00:00:00Z";
  live->lease()->close(1, "end test epoch");
  live->leaseEnded(1);
  const auto& view = live->view();
  auto running = live->run().eagerlyEvaluate(nullptr);
  pumpUntil(s.io, [&] { return view.identityTaken || (view.epoch != "1" && !view.selfExpired); },
      5000, "fresh epoch after ambiguous re-registration");
  const auto three = registration(3);
  KJ_REQUIRE(!view.identityTaken && view.epoch == "3" && !view.heldEpochs.contains("2") &&
      polls >= 2 && view.identityWaits == 1 && s.creates.size() == 3 && s.creates[1].first == s.two &&
      s.creates[2].first == three && s.store.objects.contains(heartbeat(3)) &&
      !s.store.puts.contains(heartbeat(2)) &&
      s.store.puts.contains(heartbeat(3)) && !s.stops,
      "served the replay or lost the next epoch", view.epoch.c_str(), reads, polls, view.identityWaits);
  live->stop().wait(s.io.waitScope);
}

void testGatedReadBack() {
  PublicationSite s;
  auto live = s.membership();
  live->start().wait(s.io.waitScope);
  unsigned reads = 0, markerChecks = 0;
  s.store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
    if (key == s.two && ++reads == 1) co_return 503u;
    if (reads && key == state::key(state::Marker::BUCKET)) ++markerChecks;
    co_return std::nullopt;
  };
  for (const auto& key: {s.one, heartbeat(1)})
    s.store.objects.at(key).lastModified = "2000-01-01T00:00:00Z";
  live->lease()->close(1, "end test epoch");
  live->leaseEnded(1);
  const auto loads = s.loads;
  auto running = live->run().eagerlyEvaluate(nullptr);
  const auto& view = live->view();
  pumpUntil(s.io, [&] { return view.identityTaken || (view.epoch == "2" && !view.selfExpired); },
      5000, "gated read-back retry");
  KJ_REQUIRE(!view.identityTaken && reads >= 3 && s.creates.size() == 2 && !s.stops && markerChecks >= 2 &&
      s.loads >= loads + 5 && s.store.objects.contains(heartbeat(2)),
      "lost gated epoch or skipped admission", reads, markerChecks, s.loads);
  live->stop().wait(s.io.waitScope);
}

void testVerifiedEpoch() {
  enum Mode { NORMAL, REFUSE, REVOKE, AFTER_ADOPTION, DURING_PUT, AFTER_LIST, CLOSED };
  for (Mode mode: {NORMAL, REFUSE, REVOKE, AFTER_ADOPTION, DURING_PUT, AFTER_LIST, CLOSED}) {
    auto io = kj::setupAsyncIo();
    auto headers = kj::HttpHeaderTable::Builder().build();
    MockS3 store(io, *headers);
    store.missing = "<Error><Code>NoSuchKey</Code></Error>";
    auto config = testMembershipConfig("127.0.0.1:19601");
    config.createSettleMs = 5;
    config.listIntervalMs = 60000;  // No later listing can repair a missing notification.
    if (mode != NORMAL) config.startupTimeoutMs = 250;
    auto& timer = io.provider->getTimer();
    auto bucket = state::newBucket(state::integration::FORMAT);
    state::MemberFeatures local{"node-1", bucket.clusterId, {"v2"}};
    store.put(state::key(state::Marker::BUCKET), state::encodeBucket(bucket));
    auto membership = newMembership(config, local.memberId, config.advertisedAddress, {},
        io.provider->getNetwork(), timer, *headers, store.storeConfig());
    auto instance = membership->view().instance;
    unsigned attempts = 0, checks = 0, writes = 0;
    bool revoked = false;
    store.onPut = [&](const std::string& key) {
      if (key.starts_with(state::memberEpochsPrefix(local.memberId))) ++writes;
      if (mode == DURING_PUT && key == memberHeartbeatKey(local.memberId, 1)) revoked = true;
      // Close the replacement lease before its first successful reply.
      // Epoch 2 may rotate the log but must never appear as active.
      if (key == memberHeartbeatKey(local.memberId, 2)) {
        membership->lease()->close(2, "fenced before the first reply");
        store.objects.at(memberRegistrationKey(local.memberId, 2)).lastModified = "2000-01-01T00:00:00Z";
        store.objects.at(key).lastModified = "2000-01-01T00:00:00Z";
      }
    };
    membership->onEpochChange([&] { revoked = mode == AFTER_ADOPTION; });
    membership->onMembers([&] {
      if (!membership->view().members.contains(local.memberId)) return;
      if (mode == AFTER_LIST) revoked = true;
      if (mode == CLOSED) membership->lease()->close(1, "lost while listing");
    });
    struct Window final: catalog::RegistrationWindow<ObjectStore> {
      bool outstanding = false;
      bool heldFor(const ObjectStore&, const state::Bucket&, const state::MemberFeatures&,
          const state::NodeRegistration&) const override { return true; }
      bool begin() override { return !std::exchange(outstanding, true); }
      void settled() override { outstanding = false; }
    } window;
    Membership::EpochAdmission hooks{
      [&](ObjectStore& objects, MemberRecord record, kj::Timer& clock, uint32_t delay) -> kj::Promise<bool> {
        ++attempts;
        KJ_REQUIRE(record.nodeId == local.memberId && record.instance == instance &&
            (mode != NORMAL || record.epoch == attempts) && &clock == &timer && delay == config.createSettleMs, "wrong epoch candidate");
        if (mode != NORMAL) co_return mode != REFUSE;
        // The gate's directory and retirement steps have a separate
        // joint test. Here the actual membership sends through its client.
        catalog::EpochPublisher<ObjectStore> publisher(objects, window, bucket, local, record,
            clock, delay, [&] { revoked = true; });
        state::NodeRegistration id{record.nodeId, record.instance, record.epoch};
        co_return co_await publisher.publishIfFenced(id);
      },
      [&](const MemberRecord& record) {
        ++checks;
        return !revoked && mode != REVOKE && record.nodeId == local.memberId &&
            record.epoch == attempts && record.instance == instance;
      }};
    auto rejectInstall = [&] {
      try { membership->installEpochAdmission(hooks); }
      catch (const kj::Exception&) { return; }
      KJ_FAIL_REQUIRE("replaced epoch admission");
    };
    if (mode == NORMAL) {
      MockS3 fresh(io, *headers);
      auto other = newMembership(config, "other", config.advertisedAddress, {},
          io.provider->getNetwork(), timer, *headers, fresh.storeConfig());
      other->start().wait(io.waitScope);
      bool rejected = false;
      try { other->installEpochAdmission(hooks); }
      catch (const kj::Exception&) { rejected = true; }
      KJ_REQUIRE(rejected, "installed admission after startup");
      other->stop().wait(io.waitScope);
    }
    membership->installEpochAdmission(hooks);
    rejectInstall();
    bool started = false;
    try { membership->start().wait(io.waitScope); started = true; }
    catch (const kj::Exception&) { if (mode == NORMAL) throw; }
    KJ_REQUIRE(attempts && started == (mode == NORMAL), "ignored the installed admission");
    rejectInstall();
    if (!started) {
      if (mode == AFTER_LIST || mode == CLOSED) {
        KJ_REQUIRE(membership->view().members.contains(local.memberId) &&
            membership->lease()->judge(1).verdict == LeaseTracker::Verdict::EXPIRED,
            "startup must recheck ownership and the lease after listing");
        continue;
      }
      if (mode == DURING_PUT) {
        KJ_REQUIRE(revoked && checks >= 3 && membership->lease()->judge(1).verdict == LeaseTracker::Verdict::EXPIRED,
            "late heartbeat renewed a lost registration");
        continue;
      }
      KJ_REQUIRE(!writes && !store.objects.contains(memberHeartbeatKey(local.memberId, 1)),
          "published after losing admission");
      if (mode == AFTER_ADOPTION) {
        KJ_REQUIRE(revoked && checks >= 2, "forgot the pre-heartbeat ownership check");
      } else {
        KJ_REQUIRE(membership->view().heldEpochs.empty() && !membership->view().registrations,
            "adopted a refused epoch");
      }
      continue;
    }
    auto verified = [&](uint64_t epoch) {
      const auto& bytes = store.objects.at(memberRegistrationKey(local.memberId, epoch)).bytes;
      state::NodeRegistration id{local.memberId, instance, epoch};
      KJ_REQUIRE(state::decodeNodeRegistration(bytes, id) == local && !window.outstanding &&
          writes == epoch && attempts == epoch && checks >= 2 * epoch &&
          store.objects.contains(memberHeartbeatKey(local.memberId, epoch)), "unverified live epoch");
    };
    verified(1);
    std::vector<std::string> events;
    membership->onMembers([&] {
      const auto& view = membership->view();
      if (view.identityTaken) events.push_back("withdraw");
      else if (view.selfExpired) events.push_back("fenced-" + view.epoch);
      else if (view.members.at(local.memberId).state == "draining") events.push_back("draining");
      else events.push_back("live-" + view.members.at(local.memberId).epoch);
    });
    membership->onLease([&](uint64_t, bool lost) { if (lost) events.push_back("lost"); });
    membership->onIdentityTaken([&](auto) { events.push_back("taken"); });
    membership->onEpochChange([&] { events.push_back("rotate"); });
    KJ_REQUIRE(events == std::vector<std::string>{"live-1"}, "missing initial view");
    // The store clock also sees the first epoch expire before registration.
    store.objects.at(memberRegistrationKey(local.memberId, 1)).lastModified = "2000-01-01T00:00:00Z";
    store.objects.at(memberHeartbeatKey(local.memberId, 1)).lastModified = "2000-01-01T00:00:00Z";
    membership->lease()->close(1, "end test epoch");
    membership->leaseEnded(1);
    auto running = membership->run().eagerlyEvaluate([](kj::Exception&&) {});
    pumpUntil(io, [&] { return membership->view().epoch == "3" && !membership->view().selfExpired; },
        10000, "admitted replacement epoch");
    verified(3);
    const auto directory = membership->memberDirectoryPublication().snapshot();
    KJ_REQUIRE(directory->members.at(local.memberId).epoch == "3", "missing replacement in published directory");
    membership->announceDraining().wait(io.waitScope);
    KJ_REQUIRE(store.objects.at(memberDrainKey(local.memberId, 3)).bytes.empty(), "nonempty draining marker");
    auto expected = std::vector<std::string>{"live-1", "fenced-1", "lost", "fenced-2", "rotate",
        "fenced-3", "rotate", "live-3", "draining"};
    KJ_REQUIRE(events == expected, "view not refreshed at the lease and epoch boundaries");
    revoked = true;
    pumpUntil(io, [&] { return membership->view().identityTaken; }, 10000, "ownership loss");
    expected.insert(expected.end(), {"withdraw", "taken", "lost"});
    KJ_REQUIRE(events == expected, "old registration visible during ownership loss");
    membership->onMembers({});
    membership->stop().wait(io.waitScope);
  }
}

void testGenerationRecord() {
  auto peer = generationPeer(INTER_NODE_GENERATION);
  auto legacy = parseMemberRecord(withoutGeneration(peer));
  KJ_REQUIRE(legacy.has_value());
  KJ_REQUIRE(legacy->interNodeGeneration == 0);
  for (uint32_t generation : {0u, INTER_NODE_GENERATION, INTER_NODE_GENERATION + 1, UINT32_MAX}) {
    peer.interNodeGeneration = generation;
    auto parsed = parseMemberRecord(memberRecordJson(peer));
    KJ_REQUIRE(parsed.has_value());
    KJ_REQUIRE(parsed->interNodeGeneration == generation);
  }
  auto prefix = withoutGeneration(peer); prefix.pop_back();
  for (const auto* value : {"null", "-1", "1.5", "4294967296", "\"1\"", "true", "{}"}) {
    KJ_REQUIRE(!parseMemberRecord(prefix + ",\"interNodeGeneration\":" + value + "}"), value);
  }
  KJ_REQUIRE(!parseMemberRecord(prefix + ",\"interNodeGeneration\":1,\"interNodeGeneration\":0}"));
}

void testGenerationWait() {
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headers);
  const auto peer = generationPeer(0);
  const auto key = memberHeartbeatKey(peer.nodeId, peer.epoch);
  store.put(key, withoutGeneration(peer));
  auto config = testMembershipConfig("127.0.0.1:19801");
  config.startupTimeoutMs = 300;
  auto membership = newMembership(config, "node-1", config.advertisedAddress, {},
      io.provider->getNetwork(), io.provider->getTimer(), *headers, store.storeConfig());
  bool started = false;
  auto startup = membership->start().then([&] { started = true; }).eagerlyEvaluate(nullptr);
  pumpUntil(io, [&] { return membership->view().leaseStatus == "waiting-generation"; }, 2000, "legacy generation wait");
  io.provider->getTimer().afterDelay(600 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(!started && membership->view().registrations == 0 && membership->view().heldEpochs.empty());
  for (const auto& [name, ignored] : store.objects) KJ_REQUIRE(!name.starts_with(memberPrefix("node-1")));
  KJ_REQUIRE(membership->view().generationMismatches.at(peer.nodeId).interNodeGeneration == 0);
  // Expire it using the same LastModified/Date liveness calculation as a real listing.
  store.objects.at(key).lastModified = "2000-01-01T00:00:00Z";
  startup.wait(io.waitScope);
  KJ_REQUIRE(started && membership->view().generationMismatches.empty());
  const auto own = parseMemberRecord(store.objects.at(memberHeartbeatKey("node-1", 1)).bytes);
  KJ_REQUIRE(own.has_value());
  KJ_REQUIRE(own->interNodeGeneration == INTER_NODE_GENERATION);
  membership->stop().wait(io.waitScope);
}

void testRouteRefresh() {
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headers);
  auto config = testMembershipConfig("127.0.0.1:19901");
  config.listIntervalMs = 10000;
  auto membership = newMembership(config, "node-1", config.advertisedAddress, {},
      io.provider->getNetwork(), io.provider->getTimer(), *headers, store.storeConfig());
  membership->setPeerCapabilities(PEER_KEEPS_COVERED_FILES);
  membership->start().wait(io.waitScope);
  const auto ownKey = memberHeartbeatKey("node-1", 1);
  auto own = parseMemberRecord(store.objects.at(ownKey).bytes);
  KJ_REQUIRE(own.has_value() && own->peerCapabilities == PEER_KEEPS_COVERED_FILES &&
      membership->view().members.at("node-1").peerCapabilities == PEER_KEEPS_COVERED_FILES);
  auto running = membership->run();
  auto peer = generationPeer(INTER_NODE_GENERATION);
  auto before = membership->view().lists;
  bool published = false;
  bool complete = false;
  membership->onMembers([&] {
    published = membership->view().members.contains(peer.nodeId);
    complete = membership->view().compactionListMs >= 0;
  });
  KJ_REQUIRE(!published);
  store.put(memberHeartbeatKey(peer.nodeId, peer.epoch), memberRecordJson(peer));
  auto first = membership->refreshMembers();
  auto second = membership->refreshMembers();
  io.provider->getTimer().timeoutAfter(2 * kj::SECONDS, kj::mv(first)).wait(io.waitScope);
  second.wait(io.waitScope);
  KJ_REQUIRE(published && membership->view().lists == before + 1);
  const auto& entry = membership->view().members.at(peer.nodeId);
  KJ_REQUIRE(entry.epoch == std::to_string(peer.epoch) && entry.address == peer.address);
  KJ_REQUIRE(!entry.peerCapabilities && complete);
  // The old heartbeat remains in the bucket. Only its age changes.
  const auto key = memberHeartbeatKey(peer.nodeId, peer.epoch);
  store.objects.at(key).lastModified = "2000-01-01T00:00:00Z";
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(!published && store.objects.contains(key) && complete);
  store.put(key, "unreadable");
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(!published && !complete && membership->view().unreadableMembers == peer.nodeId);
  store.objects.erase(key);
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(!published && complete && membership->view().unreadableMembers.empty());
  // A failed LIST retains routing state but must withdraw compatibility.
  store.failListing = true;
  auto failure = kj::runCatchingExceptions([&] { membership->refreshMembers().wait(io.waitScope); });
  KJ_REQUIRE(failure != kj::none && !complete && membership->view().members.contains("node-1"));
  store.failListing = false;
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(complete);
  membership->onMembers({});
  membership->stop().wait(io.waitScope);
}

// A listing counts from its start, on the lease clock, and only if it was complete and applied.
// The owners that a node sends requests to without a look at the store.
void testKeptOwners() {
  using Owner = KeptOwners::Owner;
  MemberTable table;
  auto list = [&](std::string id, uint64_t epoch) {
    Member row{};
    row.id = id;
    row.address = id + ":1";
    row.epoch = std::to_string(epoch);
    row.state = "active";
    row.durableProcesses = 1;
    table.members[id] = row;
  };
  list("a", 7);
  list("b", 3);
  const KeptOwners::Key key{"ns", 5};
  const Owner older{"a", 7, 4}, owner{"a", 7, 5};
  KeptOwners owners(3);
  auto has = [&](const KeptOwners::Key& name) { return owners.find(name, table).has_value(); };
  auto kept = [&] { return has(key); };
  // Asked to take the shard, it accepted the request while it still looked in the store, and refused in its answer.
  owners.accepted(key, {"a", 7, 0});
  KJ_REQUIRE(!kept(), "kept a node that was only asked to take the shard");
  owners.accepted(key, owner);
  auto found = owners.find(key, table);
  KJ_REQUIRE(found.has_value() && found->owner == owner && found->address == "a:1");
  owners.accepted(key, older);
  owners.refused(key, older, "DO_SHARD_EPOCH_MISMATCH");
  KJ_REQUIRE(kept() && owners.find(key, table)->owner == owner, "an older answer changed a newer owner");
  for (auto code : {"OVERLOADED", "PROCESS_UNAVAILABLE", "DO_RECOVERING", "DO_CODE_UPDATED", "STORAGE_UNAVAILABLE"}) {
    owners.refused(key, owner, code);
    KJ_REQUIRE(kept(), "an owner that still holds the shard was dropped", code);
  }
  for (auto code : {"DO_SHARD_EPOCH_MISMATCH", "DO_SHARD_WAITING", "DO_UNAVAILABLE", "PEER_UNAVAILABLE"}) {
    owners.accepted(key, owner);
    owners.refused(key, owner, code);
    KJ_REQUIRE(!kept(), "an owner that said no stayed", code);
  }
  // The member table does not list it like this any more. It does not come back by itself.
  for (int gone = 0; gone < 3; ++gone) {
    owners.accepted(key, owner);
    KJ_REQUIRE(kept());
    if (gone == 0) list("a", 8);
    if (gone == 1) table.members["a"].state = "draining";
    if (gone == 2) table.members.erase("a");
    KJ_REQUIRE(!kept(), "an owner that left stayed", gone);
    list("a", 7);
    KJ_REQUIRE(!kept(), "an owner that left came back", gone);
  }
  // Three have room. The one that was used least recently goes.
  for (uint32_t shard : {1, 2, 3}) owners.accepted({"ns", shard}, {"b", 3, 1});
  KJ_REQUIRE(has({"ns", 1}));
  owners.accepted({"ns", 4}, {"b", 3, 1});
  KJ_REQUIRE(owners.size() == 3 && !has({"ns", 2}) && has({"ns", 1}) && has({"ns", 3}) && has({"ns", 4}));
  owners.clear();
  KJ_REQUIRE(!owners.size() && !has({"ns", 1}));
}

void testControlRounds() {
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headers);
  auto config = testMembershipConfig("127.0.0.1:19901");
  config.listIntervalMs = 60000;
  auto membership = newMembership(config, "node-1", config.advertisedAddress, {},
      io.provider->getNetwork(), io.provider->getTimer(), *headers, store.storeConfig());
  auto lease = membership->lease();
  auto rounds = std::make_shared<ControlRounds>([lease] { return lease->nowMs(); });
  membership->noteRounds(rounds);
  auto age = [&] { return rounds->ageMs(ControlRounds::MEMBERS); };
  KJ_REQUIRE(age() < 0);
  membership->start().wait(io.waitScope);
  KJ_REQUIRE(age() >= 0 && age() < 5000, "the listing at startup did not count", age());
  auto running = membership->run();
  auto& timer = io.provider->getTimer();
  auto pause = [&] { timer.afterDelay(300 * kj::MILLISECONDS).wait(io.waitScope); };

  // The answer to the address of a new member is held for 300 ms.
  auto peer = generationPeer(INTER_NODE_GENERATION);
  const auto key = memberHeartbeatKey(peer.nodeId, peer.epoch);
  store.put(key, memberRecordJson(peer));
  store.onGet = [&](const std::string& name) -> kj::Promise<std::optional<uint>> {
    if (name.find(peer.nodeId) != std::string::npos) co_await timer.afterDelay(300 * kj::MILLISECONDS);
    co_return std::nullopt;
  };
  membership->refreshMembers().wait(io.waitScope);
  store.onGet = {};
  KJ_REQUIRE(membership->view().members.contains(peer.nodeId) && age() >= 299, "aged from the last answer", age());
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(age() < 250, "a complete listing did not count", age());

  // Neither a failed listing nor one that had to skip a live member counts.
  store.failListing = true;
  pause();
  KJ_REQUIRE(kj::runCatchingExceptions([&] { membership->refreshMembers().wait(io.waitScope); }) != kj::none);
  KJ_REQUIRE(age() >= 299, "a failed listing counted", age());
  store.failListing = false;
  store.objects.erase(key);  // forget its address, too
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(age() < 250, age());
  pause();
  store.put(key, "unreadable");
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(age() >= 299 && membership->view().unreadableMembers == peer.nodeId,
      "a listing with an unreadable member counted", age());
  store.objects.erase(key);
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(age() < 250, "listings stopped counting", age());

  // The listing shows the node its own heartbeat. It reads that back only when it is not one it wrote.
  unsigned own = 0;
  const auto mine = memberHeartbeatKey("node-1", std::stoull(membership->view().epoch));
  store.onGet = [&](const std::string& name) -> kj::Promise<std::optional<uint>> {
    if (name == mine) ++own;
    co_return std::nullopt;
  };
  for (int i = 0; i < 5; ++i) membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(own == 0, "read its own heartbeat back", own);
  // The same registration in other bytes, as from another version of this process: read once in each listing.
  const auto kept = store.objects.at(mine);
  store.put(mine, kept.bytes + " ");
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(own == 1 && !membership->view().identityTaken, "went by a heartbeat that it did not write", own);
  store.objects[mine] = kept;
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(own == 1, own);
  store.onGet = {};

  // The own retirement is read once for a registration, tried again until there is an answer, and never by the clock.
  // Neither holds up a listing.
  unsigned reads = 0;
  bool refuse = true;
  auto retirement = [&] { return rounds->ageMs(ControlRounds::RETIREMENT); };
  KJ_REQUIRE(retirement() < 0);
  rounds->readOwnRetirement = [&]() -> kj::Promise<void> {
    ++reads;
    co_await timer.afterDelay(200 * kj::MILLISECONDS);
    KJ_REQUIRE(!refuse, "no answer");
  };
  pumpUntil(io, [&] { return reads >= 2; }, 10000, "a second attempt after a failure");
  KJ_REQUIRE(retirement() < 0 && !membership->view().selfExpired, "a read of the retirement that failed counted");
  auto from = monotonicTimeMs();
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(monotonicTimeMs() - from < 250 && age() < 250, "a read of the retirement held up the listing");
  refuse = false;
  pumpUntil(io, [&] { return retirement() == 0; }, 10000, "an answer about the retirement");
  const auto answered = reads;
  timer.afterDelay(1200 * kj::MILLISECONDS).wait(io.waitScope);
  membership->refreshMembers().wait(io.waitScope);
  KJ_REQUIRE(reads == answered && retirement() == 0, "the retirement was read again without a new registration", reads);
  rounds->newGeneration();
  KJ_REQUIRE(retirement() < 0, "a new registration took over the answer about the old one");
  pumpUntil(io, [&] { return retirement() == 0; }, 10000, "an answer for the new registration");
  KJ_REQUIRE(reads == answered + 1, reads);

  // A renewal has a listing that began after the question. One that is under way answers nobody who comes later. All
  // who wait for the next one share it.
  unsigned began = 0;
  rounds->renewCatalog = [&]() -> kj::Promise<void> {
    ++began;
    return timer.afterDelay(100 * kj::MILLISECONDS);
  };
  const auto listed = rounds->begin(ControlRounds::MEMBERS);
  auto first = rounds->renew();
  timer.afterDelay(50 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(began == 1 && !first.poll(io.waitScope), began);
  const auto later = rounds->begin(ControlRounds::MEMBERS);
  auto second = rounds->renew(), third = rounds->renew();
  first.wait(io.waitScope);
  KJ_REQUIRE(rounds->since(listed) && !rounds->since(later), "a late question was answered early");
  second.wait(io.waitScope);
  third.wait(io.waitScope);
  KJ_REQUIRE(rounds->since(later) && began == 2, "a late question got no renewal, or one for each");
  rounds->renewCatalog = nullptr;

  // What the control planes say of their notices comes with each listing, dated at its start. One that says nothing
  // makes the counts void.
  std::vector<ControlRounds::Counts> counts;
  rounds->announced = [&](ControlRounds::Start start, const ControlRounds::Counts& told) {
    KJ_REQUIRE(start.kind == ControlRounds::CHANGES && start.atMs <= rounds->nowMs());
    counts.push_back(told);
  };
  auto told = [&] {
    counts.clear();
    membership->refreshMembers().wait(io.waitScope);
    KJ_REQUIRE(counts.size() == 1, counts.size());
    return counts[0];
  };
  ControlPlaneRecord plane{"apiserver:1", {"10.0.0.9"}};
  auto put = [&](const char* id, std::optional<ChangeCount> changes) {
    plane.changes = changes;
    store.put(controlPlaneRegistrationKey(id), controlPlaneRecordJson(plane));
  };
  KJ_REQUIRE(told().has_value(), "without a control plane there is nothing to read");
  KJ_REQUIRE(counts[0]->empty());
  put("cp-a", ChangeCount{3});
  put("cp-b", ChangeCount{});
  KJ_REQUIRE(told() == ControlRounds::Counts(ChangeCounts{{"cp-a", {3}}, {"cp-b", {}}}));
  put("cp-a", ChangeCount{4, 1});
  KJ_REQUIRE(told() == ControlRounds::Counts(ChangeCounts{{"cp-a", {4, 1}}, {"cp-b", {}}}));
  store.put(controlPlaneRegistrationKey("cp-c"), "unreadable");
  KJ_REQUIRE(told() == ControlRounds::Counts(std::nullopt), "an unreadable registration was left out");
  store.objects.erase(controlPlaneRegistrationKey("cp-c"));
  KJ_REQUIRE(told().has_value());
  put("cp-b", std::nullopt);
  KJ_REQUIRE(told() == ControlRounds::Counts(std::nullopt), "a control plane that does not count was left out");
  rounds->announced = nullptr;
  membership->stop().wait(io.waitScope);

  // The lease clock goes forward by a pause as soon as one answer of the store shows it. What was fresh before the
  // pause is old then, while the local clock alone would still call it fresh.
  auto gauge = std::make_shared<StoreTimeGauge>();
  NodeLease paused(15000, 5000, leaseClockMs, gauge);
  ControlRounds counted([&] { return paused.nowMs(); });
  const auto raw = leaseClockMs();
  const uint64_t date = 1700000000000;
  gauge->answered(raw, date);
  for (auto kind : ControlRounds::KINDS) counted.applied(counted.begin(kind));
  KJ_REQUIRE(!counted.stale(15000).has_value());
  gauge->answered(raw + 10, date + 60000);
  KJ_REQUIRE(counted.stale(15000).has_value() && counted.ageMs(ControlRounds::MEMBERS) > 59000,
      "a pause the store's answers showed", counted.ageMs(ControlRounds::MEMBERS));
}

void testGenerationLate() {
  testRouteRefresh();
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headers);
  auto peer = generationPeer(INTER_NODE_GENERATION);
  const auto key = memberHeartbeatKey(peer.nodeId, peer.epoch);
  store.put(key, memberRecordJson(peer));
  auto config = testMembershipConfig("127.0.0.1:19901");
  auto membership = newMembership(config, "node-1", config.advertisedAddress, {},
      io.provider->getNetwork(), io.provider->getTimer(), *headers, store.storeConfig());
  membership->start().wait(io.waitScope);
  KJ_REQUIRE(membership->view().generationMismatches.empty(), "matching generation can join");
  auto running = membership->run();
  // A different incarnation appears after admission. It remains in placement
  // membership in this first step, but is named in the incompatibility state.
  peer.epoch = 2; peer.instance = "future-instance"; peer.interNodeGeneration = INTER_NODE_GENERATION + 1;
  store.put(memberHeartbeatKey(peer.nodeId, 2), memberRecordJson(peer));
  std::ostringstream logs;
  auto* old = std::cout.rdbuf(logs.rdbuf());
  KJ_DEFER(std::cout.rdbuf(old));
  pumpUntil(io, [&] { return membership->view().generationMismatches.contains(peer.nodeId); }, 3000, "late generation mismatch");
  KJ_REQUIRE(membership->view().members.contains(peer.nodeId));
  KJ_REQUIRE(membership->view().generationMismatches.at(peer.nodeId).interNodeGeneration == INTER_NODE_GENERATION + 1);
  KJ_REQUIRE(membership->view().json().find("\"generationMismatches\":[{\"nodeId\":\"node-legacy\"") != std::string::npos);
  io.provider->getTimer().afterDelay(200 * kj::MILLISECONDS).wait(io.waitScope);
  const auto text = logs.str(); const auto first = text.find("inter-node-generation-mismatch");
  KJ_REQUIRE(first != std::string::npos && text.find("inter-node-generation-mismatch", first + 1) == std::string::npos,
      "repeated refreshes must not repeat the diagnostic");
  store.objects.erase(memberHeartbeatKey(peer.nodeId, 2));
  pumpUntil(io, [&] { return membership->view().generationMismatches.empty(); }, 3000, "mismatch removal");
  membership->stop().wait(io.waitScope);
}

void testGenerationUnreadable() {
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headers);
  const auto peer = generationPeer(INTER_NODE_GENERATION);
  const auto key = memberHeartbeatKey(peer.nodeId, 1);
  store.put(key, "{malformed");
  auto config = testMembershipConfig("127.0.0.1:19911"); config.startupTimeoutMs = 150;
  auto membership = newMembership(config, "node-1", config.advertisedAddress, {},
      io.provider->getNetwork(), io.provider->getTimer(), *headers, store.storeConfig());
  bool failed = false;
  try { membership->start().wait(io.waitScope); } catch (const kj::Exception&) { failed = true; }
  KJ_REQUIRE(failed && membership->view().registrations == 0, "unreadable live generation is not an empty cluster");
  for (const auto& [name, ignored] : store.objects) KJ_REQUIRE(!name.starts_with(memberPrefix("node-1")));
}

// A held control-plane GET must not delay publishing the new member table.
void testMemberTablePublishedBeforeControlPlaneGets() {
  auto io = kj::setupAsyncIo();
  auto headerTable = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headerTable);

  auto membership = newMembership(testMembershipConfig("127.0.0.1:19101"), "node-1", "127.0.0.1:19101", {},
      io.provider->getNetwork(), io.provider->getTimer(), *headerTable, store.storeConfig());
  membership->start().wait(io.waitScope);

  const auto slowKey = controlPlaneRegistrationKey("slow0001");
  bool holding = false;
  kj::Own<kj::PromiseFulfiller<void>> releaseGate;
  store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
    if (key == slowKey && !holding) {
      holding = true;
      auto paf = kj::newPromiseAndFulfiller<void>();
      releaseGate = kj::mv(paf.fulfiller);
      co_await kj::mv(paf.promise);
    }
    co_return std::nullopt;
  };

  auto loop = membership->run();

  // Add both a new cluster member (node-2) and a control-plane registration whose GET will block.
  MemberRecord peer;
  peer.nodeId = "node-2";
  peer.epoch = 1;
  peer.address = "127.0.0.1:19102";
  peer.state = "active";
  peer.instance = "peer-instance-2";
  peer.startedAtUnixMs = 1000;
  peer.writtenAtUnixMs = 1000;
  store.put(memberHeartbeatKey("node-2", 1), memberRecordJson(peer));
  store.put(slowKey, controlPlaneRecordJson({"apiserver:1", {"10.8.0.5"}}));

  // Wait until the control-plane GET is in flight and held by the mock store.
  pumpUntil(io, [&] { return holding; }, 5000, "control-plane GET held");

  // While the control-plane GET is still held, node-2 must already be published in membership->view().members.
  KJ_REQUIRE(membership->view().members.contains("node-2"),
      "held control-plane GET delayed publishing the new member table");
  KJ_REQUIRE(membership->view().controlPlanes.entries().empty(),
      "control-plane registration should still be waiting on the held GET");

  // Releasing the GET lets the control-plane address populate.
  releaseGate->fulfill();
  pumpUntil(io, [&] {
    const auto eps = membership->view().controlPlanes.endpoints();
    return std::find(eps.begin(), eps.end(), "10.8.0.5") != eps.end();
  }, 5000, "control-plane address published after release");

  membership->stop().wait(io.waitScope);
}

// During start(), a failed GET for a listed registration retries until it succeeds, while a 404 or malformed body
// does not hold up startup.
void testStartupRetriesFailedControlPlaneGet() {
  auto io = kj::setupAsyncIo();
  auto headerTable = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headerTable);

  const auto liveKey = controlPlaneRegistrationKey("live0001");
  const auto badKey = controlPlaneRegistrationKey("bad00002");
  const auto goneKey = controlPlaneRegistrationKey("gone0003");
  store.put(liveKey, controlPlaneRecordJson({"apiserver:2", {"10.9.0.1"}}));
  store.put(badKey, "{malformed");
  store.addGhostListedKey(goneKey);

  uint32_t liveGets = 0, goneGets = 0;
  store.onGet = [&](const std::string& key) -> kj::Promise<std::optional<uint>> {
    if (key == liveKey) {
      ++liveGets;
      if (liveGets == 1) co_return std::optional<uint>(503);
    } else if (key == goneKey) {
      ++goneGets;
      co_return std::optional<uint>(404);
    }
    co_return std::nullopt;
  };

  auto membership = newMembership(testMembershipConfig("127.0.0.1:19201"), "node-1", "127.0.0.1:19201", {},
      io.provider->getNetwork(), io.provider->getTimer(), *headerTable, store.storeConfig());
  membership->start().wait(io.waitScope);

  KJ_REQUIRE(liveGets == 2, "start() must retry when the first control-plane GET fails", liveGets);
  KJ_REQUIRE(goneGets >= 1, "404 registration must be attempted without holding up start", goneGets);
  KJ_REQUIRE(membership->view().lists >= 2, membership->view().lists);
  KJ_REQUIRE(membership->view().controlPlanes.refusedCount() >= 1,
      "malformed registration must be refused without holding up start");
  const auto eps = membership->view().controlPlanes.endpoints();
  KJ_REQUIRE(std::find(eps.begin(), eps.end(), "10.9.0.1") != eps.end(),
      "start() must finish with the live control-plane address already present");

  membership->stop().wait(io.waitScope);
}

// What the durable log reports, "the lease of epoch n ended", gives up the shards of n and of no other epoch.
void testLeaseEndedEvent() {
  auto io = kj::setupAsyncIo();
  auto headerTable = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headerTable);
  auto config = testMembershipConfig("127.0.0.1:19301");
  auto membership = newMembership(config, "node-1", "127.0.0.1:19301", {}, io.provider->getNetwork(),
      io.provider->getTimer(), *headerTable, store.storeConfig());
  std::vector<uint64_t> lost;
  membership->onLease([&](uint64_t epoch, bool gone) { if (gone) lost.push_back(epoch); });
  membership->start().wait(io.waitScope);
  auto lease = membership->lease();
  KJ_REQUIRE(membership->view().epoch == "1" && lease->judge(1).verdict == LeaseTracker::Verdict::HELD);

  membership->leaseEnded(1);
  KJ_REQUIRE(lost.empty() && !membership->view().selfExpired, "a lease that is not closed has not ended");
  lease->close(1, "the test closed it");
  membership->leaseEnded(1);
  KJ_REQUIRE(lost == std::vector<uint64_t>({1}) && membership->view().selfExpired &&
      membership->view().leaseFenceReason == "the test closed it");
  membership->leaseEnded(1);
  KJ_REQUIRE(lost.size() == 1, "an epoch is given up once");

  auto loop = membership->run().eagerlyEvaluate([](kj::Exception&&) {});
  pumpUntil(io, [&] { return membership->view().epoch == "2" && !membership->view().selfExpired; }, 10000,
      "a new epoch registered");
  KJ_REQUIRE(lease->judge(2).verdict == LeaseTracker::Verdict::HELD);
  // The log followed late: it still found epoch 1 ended.
  KJ_REQUIRE(lease->judge(1).verdict == LeaseTracker::Verdict::EXPIRED);
  membership->leaseEnded(1);
  KJ_REQUIRE(lost.size() == 1 && !membership->view().selfExpired && lease->judge(2).verdict == LeaseTracker::Verdict::HELD,
      "the report about an earlier epoch must not touch the current one");
  membership->stop().wait(io.waitScope);
}

// A node that leaves removes its heartbeat, and another node may take its shards from then on. So the lease is closed
// before the removal is sent: nobody can confirm under the epoch afterwards.
void testLeaseClosedBeforeRemoval() {
  auto io = kj::setupAsyncIo();
  auto headerTable = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headerTable);
  auto membership = newMembership(testMembershipConfig("127.0.0.1:19401"), "node-1", "127.0.0.1:19401", {},
      io.provider->getNetwork(), io.provider->getTimer(), *headerTable, store.storeConfig());
  membership->start().wait(io.waitScope);
  auto lease = membership->lease();
  bool withdrawn = false;
  membership->onMembers([&] { withdrawn = membership->view().stopping; });
  std::vector<std::pair<bool, LeaseTracker::Verdict>> atRemoval;
  store.onDelete = [&](const std::string& key) {
    if (key == memberHeartbeatKey("node-1", 1)) atRemoval.emplace_back(withdrawn, lease->judge(1).verdict);
  };
  KJ_REQUIRE(lease->judge(1).verdict == LeaseTracker::Verdict::HELD);
  membership->stop().wait(io.waitScope);
  KJ_REQUIRE(!atRemoval.empty(), "the heartbeat was not removed");
  for (auto [closed, verdict] : atRemoval) {
    KJ_REQUIRE(closed, "heartbeat removed before withdrawing admission");
    KJ_REQUIRE(verdict == LeaseTracker::Verdict::EXPIRED, "a confirmation was still possible");
  }
}

// While a loop that the node cannot do without stands still, the node sends no heartbeat and takes no new epoch, so that
// others can take over what it owns. Two lines name the loop.
void testHeartbeatWithheld() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto headerTable = kj::HttpHeaderTable::Builder().build();
  MockS3 store(io, *headerTable);
  auto config = testMembershipConfig("127.0.0.1:19501");
  config.ttlSeconds = 2;
  auto membership = newMembership(config, "node-1", "127.0.0.1:19501", {}, io.provider->getNetwork(), timer,
      *headerTable, store.storeConfig());
  size_t heartbeats = 0;
  store.onPut = [&](const std::string& key) {
    if (key == memberHeartbeatKey("node-1", 1) || key == memberHeartbeatKey("node-1", 2)) ++heartbeats;
  };
  double silentMs = 0;
  membership->dependsOnLoop("the test's loop", [&]() { return silentMs; });
  std::ostringstream lines;
  auto* const output = std::cout.rdbuf(lines.rdbuf());
  KJ_DEFER(std::cout.rdbuf(output));
  const auto said = [&](const std::string& event) {
    const auto text = lines.str(), line = "{\"event\":\"heartbeat-" + event + "\",\"nodeId\":\"node-1\",\"epoch\":\"1\"" +
        ",\"loop\":\"the test's loop\"";
    size_t count = 0;
    for (size_t at = 0; (at = text.find(line, at)) != std::string::npos; ++at) ++count;
    return count;
  };
  const auto pause = [&](uint32_t ms) { timer.afterDelay(ms * kj::MILLISECONDS).wait(io.waitScope); };
  membership->start().wait(io.waitScope);
  auto loop = membership->run().eagerlyEvaluate([](kj::Exception&&) {});
  silentMs = 500;  // not longer than one interval
  pumpUntil(io, [&] { return heartbeats >= 3; }, 10000, "heartbeats");

  // Shorter than the lease: the epoch goes on.
  silentMs = 501;
  pumpUntil(io, [&] { return said("withheld") == 1; }, 5000, "the first heartbeat withheld");
  const auto before = heartbeats;
  pause(700);
  KJ_REQUIRE(heartbeats == before && said("resumed") == 0);
  silentMs = 0;
  pumpUntil(io, [&] { return heartbeats >= before + 2; }, 5000, "heartbeats again");
  KJ_REQUIRE(said("withheld") == 1 && said("resumed") == 1 && membership->view().epoch == "1" &&
      !membership->view().selfExpired);

  // Longer: the epoch ends, and the next one waits for the loop.
  silentMs = 60000;
  pumpUntil(io, [&] { return membership->view().selfExpired; }, 10000, "the end of the lease");
  const auto last = heartbeats;
  pause(1500);
  KJ_REQUIRE(heartbeats == last && membership->view().selfExpired && membership->view().epoch == "1" && said("withheld") == 2);
  silentMs = 0;
  pumpUntil(io, [&] { return membership->view().epoch == "2" && !membership->view().selfExpired; }, 10000, "a new epoch");
  KJ_REQUIRE(said("withheld") == 2 && said("resumed") == 2);
  membership->stop().wait(io.waitScope);
}

// Two threads judge at the same time. Whoever reads the clock first must also be judged first: otherwise the second
// reading looks like a clock that went back, and a healthy epoch is closed for good.
void testLeaseJudgedByTwoThreads() {
  static std::atomic<uint32_t> readings = 0, judged = 0;
  static std::atomic<bool> paused = false;
  NodeLease lease(60000, 1000, []() -> double {
    const double now = 1000 + readings.fetch_add(1);
    // The first judgment stops right after its reading, long enough for the other one to overtake it if it can.
    if (now == 1002) {
      paused = true;
      for (int i = 0; i < 300 && judged == 0; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return now;
  });
  lease.begin(1);
  KJ_REQUIRE(lease.settled(lease.sent(1, false, 0, 0), true) && readings == 2);
  auto judge = [&]() { lease.judge(1); ++judged; };
  std::thread first(judge);
  while (!paused) std::this_thread::yield();
  std::thread second(judge);
  first.join();
  second.join();
  const auto last = lease.judge(1);
  KJ_REQUIRE(last.verdict == LeaseTracker::Verdict::HELD && !lease.summary(1).closed, last.reason);
  // And many at once, with the real clock.
  NodeLease shared(60000, 1000);
  shared.begin(1);
  KJ_REQUIRE(shared.settled(shared.sent(1, false, 0, 0), true));
  std::vector<std::thread> threads;
  for (int i = 0; i < 4; ++i) threads.emplace_back([&]() { for (int n = 0; n < 20000; ++n) shared.judge(1); });
  for (auto& thread : threads) thread.join();
  KJ_REQUIRE(shared.judge(1).verdict == LeaseTracker::Verdict::HELD, shared.summary(1).reason);
}

// The lease clock against the store's time (StoreTimeGauge). A node and its store on simulated clocks: `raw` is this
// machine's lease clock (CLOCK_BOOTTIME), the store's clock is raw + offset; a pause of the machine by its hypervisor
// adds to the offset and (almost) nothing to raw.
double simulatedRaw = 0;
double simulatedClock() { return simulatedRaw; }

struct StoreClockRun {
  double offset = 1772000000000.0 + 437;
  std::shared_ptr<StoreTimeGauge> gauge = std::make_shared<StoreTimeGauge>();
  NodeLease lease;
  double interval;
  double renewedSlot = 0;
  bool renewedOnce = false;
  std::mt19937 random{906};
  StoreClockRun(double ttl, double interval, bool dated = true)
      : lease(ttl, interval, simulatedClock, gauge), interval(interval), dated(dated) {
    simulatedRaw = 1000;
    lease.begin(1);
  }
  bool dated;
  // An answer that arrives now, dated by a store clock `skew` ms off the others, `latency` ms before it arrived.
  void answer(double latency = 0, double skew = 0) {
    const auto stamp = simulatedRaw - latency + offset + skew;
    gauge->answered(simulatedRaw, dated ? uint64_t(stamp / 1000) * 1000 : 0);
  }
  // A heartbeat on the cadence kept by the event loop's clock (which does not count a pause either), answered
  // `latency` later.
  void heartbeat(double latency = 20) {
    const auto slot = simulatedRaw;
    const auto id = renewedOnce ? lease.sent(1, true, 0, slot - renewedSlot) : lease.sent(1, false, 0, 0);
    KJ_REQUIRE(id != 0, "the lease was closed", lease.summary(1).reason);
    simulatedRaw += latency;
    answer(latency / 2);
    if (lease.settled(id, true)) {
      renewedSlot = slot;
      renewedOnce = true;
    }
  }
  LeaseTracker::Verdict verdict() { return lease.judge(1).verdict; }
  // `ms` of ordinary work: an answer every 100 ms (`latency` and `skew` per answer), a heartbeat every interval; the
  // lease is held all along.
  void run(double ms, std::function<double(uint64_t)> latency = {}, std::function<double(uint64_t)> skew = {}) {
    const auto end = simulatedRaw + ms;
    for (uint64_t n = 0; simulatedRaw < end; ++n) {
      simulatedRaw += 100;
      answer(latency ? latency(n) : 0, skew ? skew(n) : 0);
      if (!renewedOnce || simulatedRaw - renewedSlot >= interval) heartbeat();
      const auto judged = lease.judge(1);
      KJ_REQUIRE(judged.verdict == LeaseTracker::Verdict::HELD, "a healthy lease was not held", judged.reason,
          simulatedRaw, gauge->aheadMs());
    }
  }
};

void testLeaseClockStoreTime() {
  using V = LeaseTracker::Verdict;
  // 1. A pause seen only through the store's answers ends the lease with the first of them: the issue's two runs (TTL
  // 6 s, heartbeat 1 s, paused 34.6 s; TTL 15 s, heartbeat 5 s, paused 57.4 s; the guest's clocks counted 0.6 s).
  for (auto [ttl, interval, pause] : {std::tuple{6000., 1000., 34600.}, std::tuple{15000., 5000., 57400.}}) {
    StoreClockRun node(ttl, interval);
    node.run(20000);
    // The first answers' Dates climb to the store's second once: less than a second.
    const auto before = node.gauge->aheadMs();
    KJ_REQUIRE(before < 1000, before);
    node.offset += pause - 600;
    simulatedRaw += 600;
    // By its own clocks alone the node still holds its lease: that is what counted the late upload.
    KJ_REQUIRE(node.verdict() == V::HELD);
    node.answer();  // the store's answer to the upload that was in flight
    const auto judged = node.lease.judge(1);
    KJ_REQUIRE(judged.verdict == V::EXPIRED && node.lease.summary(1).closed, judged.reason);
    const auto step = node.gauge->aheadMs() - before;
    KJ_REQUIRE(step > pause - 600 - 1000 && step <= pause - 600 + 100, step);
  }
  // 2. The short-pause control: paused 7.6 s, TTL 15 s. The lease clock counts the pause, the lease still holds, and the
  // next heartbeat on the cadence renews it (its slot moves with the lease clock).
  {
    StoreClockRun node(15000, 5000);
    node.run(20000);
    node.heartbeat();
    simulatedRaw += 2000;
    node.answer();
    const auto before = node.gauge->aheadMs();
    node.offset += 7500;
    simulatedRaw += 100;
    node.answer();
    KJ_REQUIRE(node.verdict() == V::HELD && node.gauge->aheadMs() - before > 6400, node.gauge->aheadMs() - before);
    node.run(60000);
    KJ_REQUIRE(!node.lease.summary(1).closed && node.lease.summary(1).lateSuccesses == 0);
  }
  // 3. What must not end a lease the local clock holds: the Date's one-second resolution, ordinary jitter, slow answers
  // (dated up to 4 s before they arrive), two store clocks 1.4 s apart answering in turn, and a store clock that steps
  // back 20 s and, ten minutes later, forward again -- an hour of it, TTL 6 s and heartbeat 1 s.
  {
    StoreClockRun node(6000, 1000);
    std::uniform_real_distribution<double> jitter(0, 80);
    node.run(30 * 60000, [&](uint64_t n) { return n % 50 == 7 ? 4000. : jitter(node.random); },
        [](uint64_t n) { return n % 2 ? 700. : -700.; });
    node.offset -= 20000;
    node.run(10 * 60000, [&](uint64_t) { return jitter(node.random); }, [](uint64_t n) { return n % 2 ? 700. : -700.; });
    node.offset += 20000;
    node.run(20 * 60000, [&](uint64_t) { return jitter(node.random); }, [](uint64_t n) { return n % 2 ? 700. : -700.; });
    // Put forward once by the first answers' climb and by the store clocks' difference, and by at most DECAY of the time.
    const auto ahead = node.gauge->aheadMs();
    KJ_REQUIRE(ahead < 1000 + 1400 + StoreTimeGauge::DECAY * 3600000 + 500, ahead);
    KJ_REQUIRE(!node.lease.summary(1).closed && node.lease.summary(1).lateSuccesses == 0);
  }
  // 4. A store without a usable time: nothing is put forward, the local clock alone judges (as without the gauge).
  {
    StoreClockRun node(6000, 1000, false);
    node.run(20000);
    node.offset += 34000;
    node.answer();
    const auto summary = node.gauge->summary();
    KJ_REQUIRE(node.verdict() == V::HELD && summary.aheadMs == 0 && summary.undated == summary.answers);
  }
  // 5. A healthy node survives two failed heartbeats in a row while the store's answers move the lease clock a little
  // (here: the store's clock gains 30 ms on this machine's after the renewal, and the decay is climbed back): the
  // heartbeat on the TTL is still the slot on the TTL, and one the store takes within its interval keeps the epoch.
  for (const double latency : {20., 4000.}) {
    StoreClockRun node(15000, 5000);
    node.run(20000);
    const auto renewed = node.renewedSlot;
    const auto aheadAtRenewal = node.gauge->aheadMs();
    node.offset += 30;
    double next = renewed + 5000;
    while (simulatedRaw < renewed + 15000) {
      simulatedRaw = std::min(simulatedRaw + 100, renewed + 15000);
      node.answer(10);
      if (simulatedRaw >= next && next < renewed + 15000) {
        // The heartbeats on S + I and S + 2I: the store fails them.
        const auto id = node.lease.sent(1, true, simulatedRaw - next, next - renewed);
        KJ_REQUIRE(id != 0);
        KJ_REQUIRE(!node.lease.settled(id, false));
        next += 5000;
      }
      KJ_REQUIRE(node.verdict() != V::EXPIRED, simulatedRaw - renewed, node.lease.summary(1).reason);
    }
    KJ_REQUIRE(next == renewed + 15000);
    KJ_REQUIRE(node.gauge->aheadMs() > aheadAtRenewal, node.gauge->aheadMs(), aheadAtRenewal);
    const auto id = node.lease.sent(1, true, 0, simulatedRaw - renewed);
    KJ_REQUIRE(id != 0);
    for (double waited = 0; waited < latency; waited += 100) {
      simulatedRaw += 100;
      node.answer(10);
      KJ_REQUIRE(node.verdict() == V::WAIT, waited, node.lease.summary(1).reason);
    }
    node.answer(latency / 2);
    KJ_REQUIRE(node.lease.settled(id, true), latency);
    KJ_REQUIRE(node.verdict() == V::HELD && !node.lease.summary(1).closed);
  }
  // 6. A pause past the renewing slot plus TTL plus one interval: the heartbeat on the cadence goes out after it, before
  // any answer of the store moved the lease clock (so it is sent with the lease clock as the pause left it), and
  // renews nothing -- the answer to it is what shows the pause.
  {
    StoreClockRun node(15000, 5000);
    node.run(20000);
    const auto renewed = node.renewedSlot;
    while (simulatedRaw < renewed + 2000) {
      simulatedRaw += 100;
      node.answer(10);
    }
    node.offset += 21000;  // paused 21 s: from S + 2 s to S + 23 s by the store's clock, past S + T + I = S + 20 s
    simulatedRaw = renewed + 5000;
    const auto id = node.lease.sent(1, true, 0, 5000);
    KJ_REQUIRE(id != 0);
    simulatedRaw += 20;
    node.answer(10);
    KJ_REQUIRE(!node.lease.settled(id, true));
    KJ_REQUIRE(node.verdict() == V::EXPIRED && node.lease.summary(1).closed);
  }
}

}  // namespace
}  // namespace coworkerd

int main(int argc, char** argv) {
  using namespace coworkerd;
  try {
    KJ_REQUIRE(argc == 2, "select a membership test case");
    const std::string_view label = argv[1];
    if (label == "directory") testRegistrationDirectory();
    else if (label == "registration-restart") testRegistrationRestart();
    else if (label == "registration-lost-reply") testRegistrationLostReply();
    else if (label == "registration-competition") testRegistrationCompetition();
    else if (label == "registration-delayed") testRegistrationDelayed();
    else if (label == "registration-request") testRegistrationRequest();
    else if (label == "registration-damage") testRegistrationDamage();
    else if (label == "registration-cancellation") testRegistrationCancellation();
    else if (label == "registration-ownership") testRegistrationOwnership();
    else if (label == "gated-replay") testGatedReplay();
    else if (label == "registration-limits") testRegistrationLimits();
    else if (label == "gated-authority") testGatedAuthority();
    else if (label == "gated-candidate") testGatedCandidate();
    else if (label == "gated-read-back") testGatedReadBack();
    else if (label == "verified-epoch") testVerifiedEpoch();
    else if (label == "control-plane-member-order") testMemberTablePublishedBeforeControlPlaneGets();
    else if (label == "control-plane-startup-retry") testStartupRetriesFailedControlPlaneGet();
    else if (label == "lease-ended-event") testLeaseEndedEvent();
    else if (label == "lease-closed-before-removal") testLeaseClosedBeforeRemoval();
    else if (label == "lease-judged-by-two-threads") testLeaseJudgedByTwoThreads();
    else if (label == "lease-clock-store-time") testLeaseClockStoreTime();
    else if (label == "heartbeat-withheld") testHeartbeatWithheld();
    else if (label == "control-rounds") testControlRounds();
    else if (label == "kept-owners") testKeptOwners();
    else if (label == "generation-record") testGenerationRecord();
    else if (label == "generation-wait") testGenerationWait();
    else if (label == "generation-late") testGenerationLate();
    else if (label == "generation-unreadable") testGenerationUnreadable();
    else KJ_FAIL_REQUIRE("unknown membership test case", argv[1]);
  } catch (const kj::Exception& error) {
    std::cerr << error.getDescription().cStr() << '\n';
    return 1;
  }
  std::cout << "membership " << argv[1] << " passed\n";
  return 0;
}
