// coworkerd-apiserver: the control plane's
// API and, as its internal subcommand `tool`, the deployment tool.
#include "config.h"
#include "control.h"
#include "deployment.h"
#include "json.h"
#include "log-cleaning.h"
#include "log-sink.h"
#include "object-store.h"
#include "object-state.h"
#include "sql-http-cancellation.h"
#include "state/bucket-removal.h"
#include "state/periodic-maintenance.h"
#include "state/control-admission.h"
#include "state/deployment-input.h"
#include "state/worker-requests.h"
#include "state/worker-upload.h"
#include "state/credential-requests.h"
#include "state/deployment-status.h"
#include "state/inventory-requests.h"
#include "state/namespace-requests.h"
#include "state/record-json.h"
#include "state/term-chain.h"
#include "../node/data/keys.h"
#include "state/fresh-bucket.h"
#include "state/restore-requests.h"
#include "state/tenant-patch.h"
#include "state/usage-response.h"
#include "state/usage-retention.h"
#include "support.h"
#include "shutdown-signals.h"

#include <capnp/compat/byte-stream.h>
#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <capnp/rpc-twoparty.h>
#include <kj/async-io.h>
#include <kj/async-unix.h>
#include <kj/compat/http.h>
#include <openssl/rand.h>
#include <openssl/sha.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <format>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <queue>
#include <optional>
#include <random>
#include <unistd.h>
#include <sstream>
#include <cerrno>
#include <cstring>
#include <strings.h>
#include <fcntl.h>
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>


namespace fs = std::filesystem;


namespace {

// The configuration, the helpers and the cleaning both daemons share (common/).
using coworkerd::ServerConfig;
using coworkerd::SecretRedactions;
using coworkerd::bearerRefusal;
using coworkerd::cleanReason;
using coworkerd::clockOffsetMsForTest;
using coworkerd::executableArgument;
using coworkerd::executableDirectory;
using coworkerd::jsonEscape;
using coworkerd::launcherSha256;
using coworkerd::monotonicTimeMs;
using coworkerd::readFile;
using coworkerd::redactSecrets;
using coworkerd::runLogClock;
using coworkerd::safeName;
using coworkerd::secretRedactions;
using coworkerd::sendUnauthorized;
using coworkerd::sha256Hex;
using coworkerd::trialClean;
using coworkerd::versionJson;
using coworkerd::versionText;
using coworkerd::wallTimeMsForTest;

// `coworkerd-apiserver tool drain --server URL [--wait] [--timeout-ms N]`: starts the
// Server's exit (POST /__coworkerd/drain). With --wait it follows the exit until the Server
// has revoked its lease (GET /__coworkerd/drain?wait=1 answers just before the process exits)
// and no longer answers. Prints the Server's JSON answers, then a summary line; exits 0 once
// the Server is gone, 1 when it did not start draining or vanished before reporting its end,
// 2 on timeout.
int runDrainTool(int argc, char** argv, bool restart = false) {
  const auto USAGE = restart
      ? "usage: coworkerd-apiserver tool restart --arm --server URL [--token TOKEN]"
      : "usage: coworkerd-apiserver tool drain --server URL [--wait] [--timeout-ms N] [--token TOKEN]";
  std::string server;
  bool wait = false, arm = false;
  uint64_t timeoutMs = 600000;
  // The management token: --token, else COWORKERD_MANAGEMENT_TOKEN.
  std::string token;
  if (const char* value = std::getenv("COWORKERD_MANAGEMENT_TOKEN")) token = value;
  for (int i = 0; i < argc; ++i) {
    std::string flag = argv[i];
    if (restart && flag == "--arm" && !arm) arm = true;
    else if (!restart && flag == "--wait") wait = true;
    else if (flag == "--server" && i + 1 < argc) server = argv[++i];
    else if (!restart && flag == "--timeout-ms" && i + 1 < argc) timeoutMs = std::stoull(argv[++i]);
    else if (flag == "--token" && i + 1 < argc) token = argv[++i];
    else KJ_FAIL_REQUIRE(USAGE, flag.c_str());
  }
  KJ_REQUIRE(!server.empty() && timeoutMs > 0 && (!restart || (arm && !token.empty())), USAGE);
  while (server.ends_with('/')) server.pop_back();
  auto io = kj::setupAsyncIo();
  auto table = kj::HttpHeaderTable::Builder().build();
  auto& timer = io.provider->getTimer();
  auto send = [&](kj::HttpMethod method, const std::string& path, uint64_t limitMs) {
    // A fresh client per call: no pooled connection to a Server that is about to exit.
    auto client = kj::newHttpClient(timer, *table, io.provider->getNetwork(), kj::none);
    kj::HttpHeaders headers(*table);
    if (!token.empty()) headers.addPtr("Authorization", kj::str("Bearer ", token.c_str()));
    auto url = server + path;
    auto request = client->request(method, url.c_str(), headers, uint64_t(0));
    request.body = nullptr;
    auto response = timer.timeoutAfter(limitMs * kj::MILLISECONDS, kj::mv(request.response)).wait(io.waitScope);
    auto text = timer.timeoutAfter(limitMs * kj::MILLISECONDS, response.body->readAllText(64 << 20)).wait(io.waitScope);
    return std::pair<unsigned, std::string>(response.statusCode, text.cStr());
  };
  if (restart) {
    auto [status, body] = send(kj::HttpMethod::POST, "/__coworkerd/restart", 10000);
    std::cout << body << std::endl;
    if (status != 200) return 1;
    // An older server or a proxy can return success on an unknown URL.
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), value);
    auto reply = value.asReader();
    auto expiration = coworkerd::json::field(reply, "expiresAtUnixMs");
    KJ_REQUIRE(expiration.isNumber() && expiration.getNumber() > 0 &&
        coworkerd::json::boolean(reply, "armed") && !coworkerd::json::text(reply, "nodeId").empty() &&
        coworkerd::json::integer(reply, "epoch") > 0, "restart arm was not confirmed");
    return 0;
  }
  const auto started = monotonicTimeMs();
  auto [status, body] = send(kj::HttpMethod::POST, "/__coworkerd/drain", 30000);
  std::cout << body << std::endl;
  if (status != 200) {
    std::cerr << "the Server did not start draining (HTTP " << status << ")"
              << (status == 401 ? ": it requires the management token (--token or COWORKERD_MANAGEMENT_TOKEN)"
                                : "; check that the server supports the drain endpoint") << std::endl;
    return 1;
  }
  if (!wait) return 0;
  std::string record;
  // A Server with its drain turned off (drainTimeoutMs 0) exits at once: there is no end to report.
  const bool immediate = body.find("\"phase\":\"immediate\"") != std::string::npos;
  if (immediate) record = body;
  else try {
    auto remaining = static_cast<uint64_t>(std::max(1.0, double(timeoutMs) - (monotonicTimeMs() - started)));
    auto [finalStatus, finalBody] = send(kj::HttpMethod::GET, "/__coworkerd/drain?wait=1", remaining);
    std::cout << finalBody << std::endl;
    if (finalStatus != 200) { std::cerr << "unexpected answer while following the drain: HTTP " << finalStatus << std::endl; return 1; }
    record = finalBody;
  } catch (const kj::Exception& error) {
    if (error.getType() == kj::Exception::Type::OVERLOADED || monotonicTimeMs() - started >= double(timeoutMs)) {
      std::cerr << "timed out following the drain: " << error.getDescription().cStr() << std::endl;
      return 2;
    }
    std::cerr << "the Server exited before it reported the end of its drain: " << error.getDescription().cStr() << std::endl;
    return 1;
  }
  // The Server exits right after that answer: wait until its address no longer answers.
  const auto until = monotonicTimeMs() + 10000;
  for (;;) {
    try {
      send(kj::HttpMethod::GET, "/__coworkerd/ready", 1000);
    } catch (const kj::Exception&) {
      break;
    }
    if (monotonicTimeMs() > until) { std::cerr << "the Server still answers after its drain ended" << std::endl; return 2; }
    timer.afterDelay(20 * kj::MILLISECONDS).wait(io.waitScope);
  }
  capnp::MallocMessageBuilder message;
  auto json = message.initRoot<capnp::JsonValue>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(record.data(), record.size()), json);
  auto revoke = coworkerd::json::field(json, "revokeStatus");
  auto outcome = coworkerd::json::field(json, "outcome");
  std::cout << "{\"server\":\"" << jsonEscape(server) << "\",\"exited\":true,\"elapsedMs\":" << std::setprecision(17)
            << monotonicTimeMs() - started << ",\"outcome\":\"" << (outcome.isString() ? outcome.getString().cStr() : "")
            << "\",\"revokeStatus\":\"" << jsonEscape(revoke.isString() ? revoke.getString().cStr() : "") << "\"}" << std::endl;
  return 0;
}

// ---- The control plane (/v1 by tenant): `coworkerd-apiserver --config FILE` ----
// The API of docs/control-plane-api.md section 2. The configuration file names the object
// store with the deploy identity (storage), the administrator's credential
// (control.adminCredential or COWORKERD_ADMIN_CREDENTIAL, required), the nodes' management token (management.token
// or COWORKERD_MANAGEMENT_TOKEN: what this sends to the nodes' trial, state and log endpoints) and
// control.listenAddress (default 0.0.0.0:8940). Every /v1/ request takes `Authorization: Bearer <credential>`: the
// administrator's, or a tenant's (scope tenant:<t>, created through the API). Read tenant and
// credential state on demand. The member directory caches node addresses and summaries.
//
//   GET    /v1/status                                        any: the cluster's nodes, versions, this instance
//   GET    /v1/nodes, /v1/nodes/{node}                       admin: each node's stored state summary and suspects
//   GET    /v1/usage?from&to&by=hour                         admin: every tenant's hourly usage
//   POST   /v1/tenants, GET /v1/tenants                      admin
//   GET    /v1/tenants/{t}                                   admin, t: quotas, hostnames, counts, a day's usage
//   PATCH  /v1/tenants/{t}, DELETE /v1/tenants/{t}           admin (the deletion cascades: section 5)
//   POST|GET /v1/tenants/{t}/credentials                     admin; DELETE .../{keyId}: admin, t (revoke)
//   GET    /v1/tenants/{t}/usage?from&to&by=hour             admin, t
//   GET    /v1/tenants/{t}/deployment?writer&sequence         admin, t: progress on one change
//   GET    /v1/tenants/{t}/workers                           t: Workers, versions, active versions, routes, limits
//   GET|PATCH|DELETE /v1/tenants/{t}/workers/{w}             t: look, set limits {"limits":{...}}, remove
//   PUT    .../workers/{w}/versions/{v}[?activate=true]      t: a package (tar: manifest.json, {w}/{v}/...), trial-loaded
//                                                            and published only if it loads; activate also flips it
//   POST   .../workers/{w}/versions/{v}:activate             t: activate (roll back)
//   DELETE .../workers/{w}/versions/{v}                      t: an inactive version, retaining its code for inspection
//   PUT    .../workers/{w}/routes                            t: {"routes":[{"host","pathPrefix"}]}, hostnames checked
//   GET    .../workers/{w}/secrets, PUT|GET|DELETE .../secrets/{name}   t: names and lengths, never a value
//   GET    .../workers/{w}/logs[?since&limit&follow]         t: the Worker's lines from every node, merged by time
//
// Errors are {"code","reason"} with the reason cleaned: the codes of docs/guide/errors.md and
// TENANT_NOT_FOUND (404), FORBIDDEN (403: a tenant credential acting on another tenant, or an administrator's
// endpoint), QUOTA_EXCEEDED (422, the reason names the quota), HOSTNAME_NOT_OWNED (403).

struct ControlSettings {
  std::string listenAddress, token, tokenSource, configFile;
  // Periodic bucket checks and the deadline for initial control admission.
  uint32_t pollIntervalMs = 5000, startupTimeoutMs = 15000;
  std::string secretsKeyFile, secretsKeySource;
  std::string adminCredential, adminSource;
  bool pathRouting = true;
  fs::path temporaryDirectory;
  coworkerd::ObjectStoreConfig storage;
  std::string storageCredentials;
  uint64_t maxUploadBytes = 0;
  uint32_t serverTimeoutMs = 2000;
  uint32_t sqlReplyGraceMs = 10000;
  uint64_t startedAtUnixMs = 0;
  std::string instance;
  // The members: the heartbeats under members/ in the bucket.
  uint32_t memberTtlSeconds = 15, memberGraceMs = 10000;
  // Report the same effective retention as an admitted node.
  uint32_t usageRetentionHours = 744;
  // A deletion's object cleanup removes only objects older than this (control.cleanupGraceMs).
  uint64_t cleanupGraceMs = 3600000;
};

// A path segment of the API: a deployment name (letters, digits, '-', '_' and '.').
bool controlName(const std::string& value) { return safeName(value) && value.size() <= 255; }

std::map<std::string, std::string> controlQuery(const std::string& url) {
  std::map<std::string, std::string> result;
  const auto mark = url.find('?');
  if (mark == std::string::npos) return result;
  std::istringstream fields(url.substr(mark + 1));
  for (std::string field; std::getline(fields, field, '&');) {
    if (field.empty()) continue;
    const auto equals = field.find('=');
    result[field.substr(0, equals)] = equals == std::string::npos ? std::string() : field.substr(equals + 1);
  }
  return result;
}

std::vector<std::string> controlSegments(std::string path) {
  if (auto mark = path.find('?'); mark != std::string::npos) path.resize(mark);
  std::vector<std::string> segments;
  std::istringstream parts(path);
  for (std::string part; std::getline(parts, part, '/');) if (!part.empty()) segments.push_back(part);
  return segments;
}

// The package of a version: a tar archive (ustar; pax "path" records for long names) of
// manifest.json and the files below <workerId>/<versionId>/, unpacked into `directory` (new and empty):
// regular files only, every path relative and normalized, no file written twice, none outside.
size_t unpackPackage(kj::ArrayPtr<const kj::byte> archive, const fs::path& directory, const std::string& workerId,
    const std::string& versionId) {
  auto octal = [](const kj::byte* field, size_t size) {
    uint64_t value = 0;
    size_t i = 0;
    while (i < size && field[i] == ' ') ++i;
    bool digits = false;
    for (; i < size && field[i] >= '0' && field[i] <= '7'; ++i) {
      KJ_REQUIRE(value < (uint64_t(1) << 60), "invalid package: a tar number is too large");
      value = value * 8 + (field[i] - '0');
      digits = true;
    }
    for (; i < size; ++i) KJ_REQUIRE(field[i] == ' ' || field[i] == 0, "invalid package: a tar number is not octal");
    KJ_REQUIRE(digits, "invalid package: a tar number is empty");
    return value;
  };
  auto text = [](const kj::byte* field, size_t size) {
    size_t length = 0;
    while (length < size && field[length]) ++length;
    return std::string(reinterpret_cast<const char*>(field), length);
  };
  const std::string prefix = workerId + "/" + versionId + "/";
  std::set<std::string> written;
  std::optional<std::string> paxPath;
  size_t at = 0;
  bool ended = false;
  while (at + 512 <= archive.size()) {
    const kj::byte* header = archive.begin() + at;
    if (std::all_of(header, header + 512, [](kj::byte b) { return b == 0; })) { ended = true; break; }
    uint64_t sum = 0;
    for (size_t i = 0; i < 512; ++i) sum += (i >= 148 && i < 156) ? ' ' : header[i];
    KJ_REQUIRE(octal(header + 148, 8) == sum, "invalid package: a tar header's checksum is wrong");
    const char type = static_cast<char>(header[156]);
    const uint64_t size = octal(header + 124, 12);
    at += 512;
    const uint64_t padded = (size + 511) / 512 * 512;
    KJ_REQUIRE(padded <= archive.size() - at, "invalid package: a tar entry is truncated");
    const auto content = archive.slice(at, at + size);
    at += padded;
    if (type == 'x') {
      // pax records "<length> <key>=<value>\n"; only the path is used.
      std::string records(reinterpret_cast<const char*>(content.begin()), content.size());
      for (size_t start = 0; start < records.size();) {
        const auto space = records.find(' ', start);
        KJ_REQUIRE(space != std::string::npos && space > start, "invalid package: a pax record");
        const auto length = std::stoull(records.substr(start, space - start));
        KJ_REQUIRE(length > space - start && start + length <= records.size() && records[start + length - 1] == '\n',
            "invalid package: a pax record");
        const auto record = records.substr(space + 1, start + length - space - 2);
        if (record.starts_with("path=")) paxPath = record.substr(5);
        start += length;
      }
      continue;
    }
    std::string name;
    if (paxPath) {
      name = *paxPath;
      paxPath.reset();
    } else {
      name = text(header, 100);
      if (std::string_view(reinterpret_cast<const char*>(header + 257), 5) == "ustar") {
        if (auto before = text(header + 345, 155); !before.empty()) name = before + "/" + name;
      }
    }
    if (type == '5') continue;  // directories are made as their files need them
    KJ_REQUIRE(type == '0' || type == 0, "invalid package: only regular files and directories", int(type));
    KJ_REQUIRE(!name.empty() && name.size() <= 4096 && !name.starts_with("/") &&
        std::none_of(name.begin(), name.end(), [](unsigned char c) { return c < 0x20 || c == 0x7f || c == '\\'; }),
        "invalid package: an unsafe file name");
    for (const auto& segment : controlSegments("/" + name))
      KJ_REQUIRE(segment != "." && segment != "..", "invalid package: an unsafe file name");
    KJ_REQUIRE(name.find("//") == std::string::npos && !name.ends_with("/"), "invalid package: an unsafe file name");
    KJ_REQUIRE(name == "manifest.json" || name.starts_with(prefix),
        "invalid package: its files are manifest.json and those below <worker>/<version>/", prefix.c_str());
    KJ_REQUIRE(written.insert(name).second, "invalid package: a file appears twice");
    KJ_REQUIRE(written.size() <= 30000, "invalid package: more than 30,000 files");
    const auto path = directory / name;
    fs::create_directories(path.parent_path());
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    KJ_REQUIRE(fd >= 0, "cannot unpack the package", strerror(errno));
    auto closing = kj::defer([fd] { ::close(fd); });
    for (size_t done = 0; done < content.size();) {
      const auto n = ::write(fd, content.begin() + done, content.size() - done);
      if (n < 0 && errno == EINTR) continue;
      KJ_REQUIRE(n > 0, "cannot unpack the package", strerror(errno));
      done += n;
    }
  }
  KJ_REQUIRE(ended || at == archive.size(), "invalid package: data after the tar entries");
  KJ_REQUIRE(written.contains("manifest.json"), "invalid package: no manifest.json");
  return written.size();
}

// A response that remembers its status, for the request's log line.
class ControlResponse final: public kj::HttpService::Response {
public:
  explicit ControlResponse(kj::HttpService::Response& inner): inner(inner) {}
  kj::Own<kj::AsyncOutputStream> send(uint statusCode, kj::StringPtr text, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
    status = statusCode;
    return inner.send(statusCode, text, headers, expectedBodySize);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override { return inner.acceptWebSocket(headers); }
  uint status = 0;
  std::string code, caller;

private:
  kj::HttpService::Response& inner;
};

using ControlAdmission = coworkerd::control::ControlAdmission<coworkerd::ObjectStore>;
using TenantWriter = coworkerd::control::BucketWriter<coworkerd::ObjectStore>;

using coworkerd::control::ControlReports;

class ControlService final: public kj::HttpService {
public:
  ControlService(const ControlSettings& settings, coworkerd::ObjectStore& storage,
      kj::Timer& timer, kj::Network& network, const kj::HttpHeaderTable& headerTable,
      ControlAdmission& admission, TenantWriter& writer, const coworkerd::SecretsKey& secretsKey)
      : settings(settings), storage(storage), timer(timer), network(network), headerTable(headerTable),
        memberDirectory(settings.memberTtlSeconds, settings.memberGraceMs), admission(admission), writer(writer),
        maintenance(writer, reports, timer, settings.serverTimeoutMs * kj::MILLISECONDS, settings.cleanupGraceMs),
        credentials(writer), inventory(writer, reports, settings.cleanupGraceMs),
        workers(writer, storage, {&secretsKey, 1}, settings.pathRouting) {}

  // Run independently of tenant activity, including immediately after a
  // control-plane restart. A slow prefix must not stall other maintenance.
  kj::Promise<void> pruneChanges() {
    for (;;) {
      if (admission.active()) {
        try {
          co_await writer.pruneChanges();
        } catch (const kj::Exception& error) {
          if (writer.isStopped()) throw;
          std::cerr << "[control] change pruning interrupted: "
                    << cleanReason(error.getDescription().cStr()) << std::endl;
        }
      }
      co_await timer.afterDelay(5 * kj::MINUTES);
    }
  }

  kj::Promise<void> maintainTenants() {
    for (;;) {
      co_await timer.afterDelay(settings.pollIntervalMs * kj::MILLISECONDS);
      if (!admission.active()) continue;
      try {
        co_await maintenance.tick();
      } catch (const kj::Exception& error) {
        if (writer.isStopped()) throw;
        std::cerr << "[control] tenant maintenance interrupted: "
                  << cleanReason(error.getDescription().cStr()) << std::endl;
      }
    }
  }

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    if (!admission.active() || writer.isStopped())
      return sendJson(response, 503, R"({"code":"STORAGE_UNAVAILABLE","reason":"control plane not admitted"})");
    if (method == kj::HttpMethod::GET && url == "/__coworkerd/ready")
      return sendJson(response, 200, "{\"ready\":true}");
    auto recorded = kj::heap<ControlResponse>(response);
    auto& tracked = *recorded;
    const auto started = monotonicTimeMs();
    std::string path = url.cStr();
    if (auto mark = path.find('?'); mark != std::string::npos) path.resize(mark);
    if (path.size() > 200) path.resize(200);
    const auto methodName = std::string(kj::str(method).cStr());
    return kj::evalNow([&]() { return route(method, url, headers, body, tracked); })
        .catch_([this, &tracked](kj::Exception&& error) -> kj::Promise<void> {
          // Anything unexpected: one cleaned sentence.
          std::cout << "[control] {\"event\":\"failure\",\"reason\":\"" << jsonEscape(cleanReason(error.getDescription().cStr()))
                    << "\"}" << std::endl;
          if (tracked.status) return kj::mv(error);
          // Never convert an incomplete read into a missing resource.
          if (coworkerd::isStorageFailure(error)) return fail(tracked, 503, "STORAGE_UNAVAILABLE", error.getDescription().cStr());
          return fail(tracked, 500, "INTERNAL", error.getDescription().cStr());
        })
        .then([&tracked, started, path = std::move(path), methodName = std::move(methodName)]() {
          // Never the body, the query or a credential: method, path, status, code, the caller's scope, time.
          std::cout << "[control] {\"event\":\"request\",\"method\":\"" << methodName << "\",\"path\":\"" << jsonEscape(path)
                    << "\",\"status\":" << tracked.status << ",\"code\":" << (tracked.code.empty() ? "null" : "\"" + tracked.code + "\"")
                    << ",\"caller\":" << (tracked.caller.empty() ? "null" : "\"" + jsonEscape(tracked.caller) + "\"")
                    << ",\"elapsedMs\":" << std::setprecision(6) << monotonicTimeMs() - started
                    << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
        })
        .attach(kj::mv(recorded));
  }

private:
  using Caller = coworkerd::Caller;
  using ApiAnswer = coworkerd::ApiAnswer;

  kj::Promise<void> route(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, ControlResponse& response) {
    const auto started = wallTimeMsForTest();
    const auto segments = controlSegments(url.cStr());
    const std::string requestTarget(url.begin(), url.size());
    const auto separator = requestTarget.find('?');
    const auto rawQuery = separator == requestTarget.npos ? std::string() : requestTarget.substr(separator + 1);
    const auto query = controlQuery(url.cStr());
    if (segments.size() < 2 || segments[0] != "v1") co_return co_await fail(response, 404, "NOT_FOUND", "no such endpoint");
    // No credential at all: refused before dispatching to any /v1 endpoint.
    bool presented = false;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr) { if (name.size() == 13 && strncasecmp(name.cStr(), "authorization", 13) == 0) presented = true; });
    if (!presented) {
      std::cout << "[control] {\"event\":\"unauthorized\",\"method\":\"" << kj::str(method).cStr() << "\",\"authorization\":\"missing\","
                   "\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
      response.code = "UNAUTHORIZED";
      co_return co_await sendJson(response, 401, "{\"code\":\"UNAUTHORIZED\",\"reason\":\"this endpoint requires Authorization: Bearer <credential> "
          "(the administrator's or a tenant's)\"}", "Bearer realm=\"coworkerd\"");
    }
    auto authenticated = co_await credentials.authenticate(headers, settings.adminCredential, started);
    if (!authenticated.caller && authenticated.refusal.status != 401)
      co_return co_await send(response, authenticated.refusal);
    if (!authenticated.caller) {
      std::string path = requestTarget;
      if (auto mark = path.find('?'); mark != std::string::npos) path.resize(mark);
      if (path.size() > 200) path.resize(200);
      std::cout << "[control] {\"event\":\"unauthorized\",\"method\":\"" << kj::str(method).cStr() << "\",\"path\":\""
                << jsonEscape(path) << "\",\"authorization\":\"" << authenticated.kind << "\",\"observedAtUnixMs\":" << wallTimeMsForTest()
                << "}" << std::endl;
      response.code = "UNAUTHORIZED";
      kj::HttpHeaders extra(headerTable);
      co_return co_await sendJson(response, 401, "{\"code\":\"UNAUTHORIZED\",\"reason\":\"" + jsonEscape(authenticated.refusal.reason) + "\"}",
          "Bearer realm=\"coworkerd\"");
    }
    const Caller caller = *authenticated.caller;
    response.caller = caller.admin ? "admin" : "tenant:" + caller.tenant;
    const auto n = segments.size();
    auto is = [&](kj::HttpMethod expected) { return method == expected; };
    auto adminOnly = [&]() -> kj::Promise<void> {
      return fail(response, 403, "FORBIDDEN", "this endpoint is the administrator's; a tenant credential (" + caller.tenant + ") cannot use it");
    };
    if (n == 2 && segments[1] == "status") {
      if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, "GET");
      co_return co_await sendJson(response, 200, co_await status(caller));
    }
    if (segments[1] == "nodes" && n <= 3) {
      if (!caller.admin) co_return co_await adminOnly();
      if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, "GET");
      if (n == 3 && !controlName(segments[2])) co_return co_await fail(response, 400, "INVALID_REQUEST", "invalid node id");
      co_return co_await nodes(n == 3 ? std::optional<std::string>(segments[2]) : std::nullopt, response);
    }
    if (n == 2 && segments[1] == "usage") {
      if (!caller.admin) co_return co_await adminOnly();
      if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, "GET");
      co_return co_await usage(caller, std::nullopt, query, response);
    }
    if (segments[1] != "tenants") co_return co_await fail(response, 404, "NOT_FOUND", "no such endpoint");
    if (n == 2) {
      if (!caller.admin) co_return co_await adminOnly();
      if (is(kj::HttpMethod::POST)) {
        auto text = co_await readBody(body, response);
        if (text) co_await send(response, co_await coworkerd::control::registerTenant(writer, caller, std::move(*text), started));
        co_return;
      }
      if (is(kj::HttpMethod::GET)) co_return co_await send(response, co_await inventory.list(caller, rawQuery));
      co_return co_await methodNotAllowed(response, "GET, POST");
    }
    const auto tenant = segments[2];
    if (!coworkerd::state::validTenantId(tenant))
      co_return co_await fail(response, 400, "INVALID_REQUEST", "expected a lowercase DNS label as the tenant id");
    if (!caller.mayAct(tenant))
      co_return co_await fail(response, 403, "FORBIDDEN", "a credential of tenant " + caller.tenant + " cannot act on tenant " + tenant);
    maintenance.observe(tenant);
    if (n == 3) {
      if (is(kj::HttpMethod::GET)) co_return co_await send(response, co_await inventory.summary(caller, tenant, started));
      if (!caller.admin) co_return co_await adminOnly();
      if (is(kj::HttpMethod::PATCH)) {
        auto text = co_await readBody(body, response);
        if (text) co_await send(response, co_await coworkerd::control::patchTenant(writer, caller, tenant, std::move(*text), started));
        co_return;
      }
      if (is(kj::HttpMethod::DELETE))
        co_return co_await send(response, co_await removeTenant(tenant, started));
      co_return co_await methodNotAllowed(response, "GET, PATCH, DELETE");
    }
    if (n == 4 && segments[3] == "deployment") {
      if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, "GET");
      // Parse before collapsing repeated query keys. A deletion can be
      // confirmed after the tenant's own manifest has been removed.
      auto change = coworkerd::catalog::deploymentQuery(rawQuery);
      if (!change || !coworkerd::state::validTenantId(tenant))
        co_return co_await fail(response, 400, "INVALID_REQUEST", "expected a tenant id, writer and sequence");
      try {
        co_await memberDirectory.refresh(storage, monotonicTimeMs(), wallTimeMsForTest(), controlName);
      } catch (const kj::Exception& e) {
        // The first listing can fail before there is even a cached view.
        if (!coworkerd::isStorageFailure(e) || !memberDirectory.storeUnavailableSince()) throw;
      }
      co_return co_await sendJson(response, 200,
          memberDirectory.deploymentStatus(*change, tenant, monotonicTimeMs(), caller.admin));
    }
    const auto& area = segments[3];
    // Worker and database edits can stage objects before changing a manifest.
    // Reject them before reading an upload or starting a restore. A SQL query
    // uses the database itself and does not change the manifest.
    if (tenant == coworkerd::DEFAULT_TENANT && !is(kj::HttpMethod::GET) &&
        (area == "workers" || (area == "databases" && !(n == 6 && segments[5] == "query"))))
      co_return co_await fail(response, 403, "FORBIDDEN", "only the internal tool can change the system tenant");
    if (area == "credentials") {
      if (n == 4) {
        if (!caller.admin) co_return co_await adminOnly();
        if (is(kj::HttpMethod::POST)) {
          auto text = co_await readBody(body, response);
          if (text) co_await send(response, co_await credentials.create(caller, tenant, std::move(*text), started));
          co_return;
        }
        if (is(kj::HttpMethod::GET)) co_return co_await send(response, co_await credentials.list(caller, tenant, rawQuery));
        co_return co_await methodNotAllowed(response, "GET, POST");
      }
      if (n == 5) {
        // A tenant revokes its own credentials; the administrator any tenant's.
        if (!is(kj::HttpMethod::DELETE)) co_return co_await methodNotAllowed(response, "DELETE");
        co_return co_await send(response, co_await credentials.revoke(caller, tenant, segments[4], started));
      }
    }
    if (area == "usage" && n == 4) {
      if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, "GET");
      co_return co_await usage(caller, tenant, query, response);
    }
    if (area == "database-restores" && n == 5) {
      if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, "GET");
      co_return co_await send(response, co_await coworkerd::control::readRestoreProgress(
          writer, caller, tenant, segments[4]));
    }
    if (area == "databases" && n == 6 && segments[5] == "query") {
      if (!is(kj::HttpMethod::POST)) co_return co_await methodNotAllowed(response, "POST");
      co_return co_await sqlQuery(caller, tenant, segments[4], query, body, response);
    }
    if (area == "databases" && n == 7 && segments[5] == "time-travel" &&
        (segments[6] == "info" || segments[6] == "restore")) {
      std::optional<std::string> input;
      if (segments[6] == "restore") {
        if (!is(kj::HttpMethod::POST)) co_return co_await methodNotAllowed(response, "POST");
        input = co_await readBody(body, response);
        if (!input) co_return;
      } else if (!is(kj::HttpMethod::GET)) {
        co_return co_await methodNotAllowed(response, "GET");
      }
      coworkerd::control::RestoreRequests<coworkerd::ObjectStore> restore(writer,
          [this](std::string path, std::string body) { return restorePeer(std::move(path), std::move(body)); });
      co_return co_await send(response, co_await restore.handle(caller, tenant, segments[4], rawQuery, std::move(input)));
    }
    if (area == "databases" && n <= 5) {
      if (is(kj::HttpMethod::GET)) {
        std::optional<std::string> name;
        if (n == 5) name = segments[4];
        auto result = co_await coworkerd::control::readTenantNamespaces(writer, caller, tenant, std::nullopt, name);
        co_return co_await send(response, result.response);
      }
      if (n == 4) co_return co_await methodNotAllowed(response, "GET");
      if (is(kj::HttpMethod::POST))
        co_return co_await send(response, co_await coworkerd::control::createTenantDatabase(
            writer, caller, tenant, segments[4], started));
      if (is(kj::HttpMethod::DELETE))
        co_return co_await send(response, co_await coworkerd::control::deleteTenantNamespace(
            writer, caller, tenant, std::nullopt, segments[4], started));
      co_return co_await methodNotAllowed(response, "GET, POST, DELETE");
    }
    if (area == "workers" && (n == 6 || n == 7) && segments[5] == "namespaces") {
      if (n == 7 && is(kj::HttpMethod::DELETE))
        co_return co_await send(response, co_await coworkerd::control::deleteTenantNamespace(
            writer, caller, tenant, segments[4], segments[6], started));
      if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, n == 6 ? "GET" : "GET, DELETE");
      std::optional<std::string> name;
      if (n == 7) name = segments[6];
      auto result = co_await coworkerd::control::readTenantNamespaces(writer, caller, tenant, segments[4], name);
      if (!result.activeId) co_return co_await send(response, result.response);
      auto head = std::move(result.response.body);
      head.pop_back();
      co_return co_await send(response, co_await namespaceAnswer(tenant, std::move(head), *result.activeId));
    }
    if (area == "workers") {
      if (n == 4) {
        if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, "GET");
        co_return co_await send(response, co_await workers.inspect(caller, tenant, std::nullopt));
      }
      if (!coworkerd::apiName(segments[4]))
        co_return co_await fail(response, 400, "INVALID_REQUEST", "invalid Worker name");
      coworkerd::control::WorkerTarget target{tenant, segments[4], started};
      if (n == 5) {
        if (is(kj::HttpMethod::GET))
          co_return co_await send(response, co_await workers.inspect(caller, tenant, target.worker));
        if (is(kj::HttpMethod::PATCH)) {
          auto text = co_await readBody(body, response, 8192, "Worker limits take at most 8 KiB");
          if (text) co_await send(response, co_await workers.limits(caller, target, std::move(*text)));
          co_return;
        }
        if (is(kj::HttpMethod::DELETE))
          co_return co_await send(response, co_await workers.remove(caller, target));
        co_return co_await methodNotAllowed(response, "GET, PATCH, DELETE");
      }
      if (n == 6 && segments[5] == "routes") {
        if (!is(kj::HttpMethod::PUT)) co_return co_await methodNotAllowed(response, "PUT");
        auto text = co_await readBody(body, response);
        if (text) co_await send(response, co_await workers.routes(caller, target, std::move(*text)));
        co_return;
      }
      if (n == 6 && segments[5] == "logs") {
        if (!is(kj::HttpMethod::GET)) co_return co_await methodNotAllowed(response, "GET");
        co_return co_await logs(coworkerd::workerFullId(tenant, target.worker), query, response);
      }
      if ((n == 6 || n == 7) && segments[5] == "secrets") {
        std::optional<std::string> name;
        if (n == 7) name = segments[6];
        if (is(kj::HttpMethod::GET))
          co_return co_await send(response, co_await workers.inspect(caller, tenant, target.worker, true, name));
        if (!name) co_return co_await methodNotAllowed(response, "GET");
        if (is(kj::HttpMethod::PUT)) {
          if (!coworkerd::environmentName(*name))
            co_return co_await fail(response, 400, "INVALID_REQUEST", "invalid secret name");
          auto bytes = co_await readAtMost(body, coworkerd::MAX_SECRET_BYTES);
          if (!bytes) co_return co_await fail(response, 422, "SECRET_REFUSED", "secret value exceeds 5 KiB");
          std::string value(reinterpret_cast<const char*>(bytes->begin()), bytes->size());
          co_return co_await send(response, co_await workers.putSecret(caller, target, *name, std::move(value)));
        }
        if (is(kj::HttpMethod::DELETE))
          co_return co_await send(response, co_await workers.remove(caller, target, name));
        co_return co_await methodNotAllowed(response, "GET, PUT, DELETE");
      }
      if (n == 7 && segments[5] == "versions" && !segments[6].ends_with(":activate") && is(kj::HttpMethod::DELETE))
        co_return co_await send(response, co_await workers.deleteVersion(caller, target, segments[6]));
    }
    if (area == "workers" && n == 7 && segments[5] == "versions" && segments[6].ends_with(":activate")) {
      if (!is(kj::HttpMethod::POST)) co_return co_await methodNotAllowed(response, "POST");
      auto version = segments[6].substr(0, segments[6].size() - 9);
      if (!coworkerd::control::validUploadTarget(tenant, segments[4], version))
        co_return co_await fail(response, 400, "INVALID_REQUEST", "invalid activation target");
      auto text = co_await readBody(body, response);
      if (text) co_await send(response, co_await activateStored(caller, tenant, segments[4], version, std::move(*text)));
      co_return;
    }
    if (area == "workers" && n == 7 && segments[5] == "versions" && is(kj::HttpMethod::PUT)) {
      std::optional<std::string> activate;
      if (auto it = query.find("activate"); it != query.end()) activate = it->second;
      co_return co_await send(response, co_await upload(caller, tenant, segments[4], segments[6], activate, body));
    }
    co_return co_await fail(response, 404, "NOT_FOUND", "no such endpoint");
  }

  kj::Promise<std::optional<std::string>> readBody(kj::AsyncInputStream& body, ControlResponse& response,
      uint64_t limit = 64 * 1024, const char* reason = "the request body is at most 64 KiB") {
    auto bytes = co_await readAtMost(body, limit);
    if (!bytes) {
      co_await fail(response, 413, "REQUEST_TOO_LARGE", reason);
      co_return std::nullopt;
    }
    co_return std::string(reinterpret_cast<const char*>(bytes->begin()), bytes->size());
  }
  // A body of at most `limit` bytes: read with one byte more, so that one of exactly `limit` bytes is taken (KJ's
  // read with a limit fails once the bytes read reach it). None when the body is longer.
  static kj::Promise<std::optional<kj::Array<kj::byte>>> readAtMost(kj::AsyncInputStream& body, uint64_t limit) {
    std::optional<kj::Array<kj::byte>> bytes;
    try { bytes = co_await body.readAllBytes(limit + 1); } catch (const kj::Exception&) {}
    if (bytes && bytes->size() > limit) bytes.reset();
    co_return bytes;
  }

  // Only an administrator reaches this handler. A reservation can predate
  // revision one and outlive the entire directory, even on a retry.
  kj::Promise<ApiAnswer> removeTenant(std::string id, uint64_t started) {
    using namespace coworkerd;
    if (id == DEFAULT_TENANT)
      co_return ApiAnswer::error(403, "FORBIDDEN", "only the internal tool can change the system tenant");
    try {
      auto registered = co_await state::readTenantRecord(storage, {id, false}, state::decodeTenantRegistration);
      if (!registered) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "there is no tenant " + id);
      control::BucketRemoval<ObjectStore> removal(writer);
      co_await removal.removeTenant(id, started);
      co_return ApiAnswer::ok(R"({"tenant":)" + json::quote(id) + R"(,"deleted":true})");
    } catch (const kj::Exception& error) {
      co_return control::tenantRequest::failure(error);
    }
  }

  // POST :activate keeps the stored routes. Bind the label to one verified
  // definition for this request and recheck it on each winning base.
  kj::Promise<ApiAnswer> activateStored(Caller caller, std::string tenant, std::string worker, std::string version,
      std::string body) {
    using namespace coworkerd;
    using namespace coworkerd::control;
    if (!writer.servesApi() || tenant == DEFAULT_TENANT || !caller.mayAct(tenant))
      co_return ApiAnswer::error(403, "FORBIDDEN", "wrong tenant scope");
    WorkerUpload request{tenant, worker, version, true, settings.pathRouting, 0, 0};
    try {
      request.limits = workerLimitsBody(body);
    } catch (const kj::Exception&) {
      co_return ApiAnswer::error(400, "INVALID_REQUEST", "activation takes one optional limits object");
    }
    std::optional<ApiAnswer> rejected;
    try {
      state::CodeKey key{tenant, state::CodeKey::DEFINITION, {}};
      {
        auto current = co_await writer.read(tenant);
        if (!current) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "no such tenant");
        if (current->status != "active") co_return ApiAnswer::error(409, "CONFLICT", "tenant is closing");
        auto entry = current->workers.find(worker);
        if (entry == current->workers.end() || !entry->second.versions.contains(version))
          co_return ApiAnswer::error(404, "VERSION_NOT_FOUND", "the version was never uploaded");
        key.hash = entry->second.versions.at(version).definitionHash;
      }
      std::shared_ptr<const VersionDefinition> target;
      {
        auto reply = co_await storage.get(state::key(key));
        requireStorage(reply.status == 200, "cannot read stored version");
        try {
          target = std::make_shared<const VersionDefinition>(state::readDefinition({key, std::move(reply.bytes)}));
        } catch (const std::invalid_argument&) {
          failStorage("invalid stored version");
        }
      }
      const auto id = workerFullId(tenant, worker);
      requireStorage(target->workerId == id && target->versionId == version, "wrong stored version");
      const auto pin = versionPin(*target);
      TrialService service{storage, timer, network, headerTable, settings.token, settings.memberTtlSeconds,
          settings.memberGraceMs, [this] { return admission.active() && !writer.isStopped(); }};
      bool unchanged = false;
      ActivationBudget budget;
      auto result = co_await writer.activate(tenant, worker, settings.pathRouting, [&](const state::Manifest& base) {
        auto entry = base.workers.find(worker);
        if (entry == base.workers.end() || !entry->second.versions.contains(version) ||
            entry->second.versions.at(version).definitionHash != pin.definitionHash)
          failConflict("stored version changed during activation");
        Revision edit{base};
        if (auto reason = workerNamespaces(edit, *target, true)) {
          rejected = ApiAnswer::error(reason->status, reason->code, reason->reason);
          failConflict("namespace edit refused");
        }
        if (auto reason = request.activateIn(edit.manifest, pin, writer.defaultHostname())) {
          rejected = ApiAnswer::error(reason->status, reason->code, reason->reason);
          failConflict("activation refused");
        }
        unchanged = edit.manifest.workers.at(worker) == entry->second;
        return edit;
      }, [&](const state::Manifest& base, const state::Manifest& proposal) -> kj::Promise<void> {
        auto verdict = co_await budget.run(proposal, worker,
            [&] { return tryActivation(service, base, proposal, target, {}); });
        if (verdict.refusal) {
          rejected = trialFailure(verdict);
          failConflict("trial refused");
        }
      });
      requireStorage(!writer.isStopped(), "control writer stopped during activation");
      co_return ApiAnswer::ok(R"({"operation":"activate","workerId":)" + json::quote(id) +
          R"(,"versionId":)" + json::quote(version) + R"(,"unchanged":)" + (unchanged ? "true" : "false") +
          R"(,"revision":)" + json::quote(std::to_string(result.manifest.revision)) +
          R"(,"change":)" + result.changeJson() + "}");
    } catch (const kj::Exception& error) {
      if (rejected) co_return std::move(*rejected);
      co_return tenantRequest::failure(error);
    }
  }

  // Unpack once. Only immutable content and the requested edit survive
  // into the trial and the conditional publication.
  kj::Promise<ApiAnswer> upload(Caller caller, std::string tenant, std::string worker, std::string version,
      std::optional<std::string> activate, kj::AsyncInputStream& body) {
    using namespace coworkerd::control;
    std::optional<WorkerUpload> request;
    std::optional<DeploymentVersion> prepared;
    {
      auto received = co_await receiveUpload(writer, caller, tenant, worker, version, activate, settings.maxUploadBytes, body);
      if (auto refusal = std::get_if<ApiAnswer>(&received)) co_return std::move(*refusal);
      auto& archive = std::get<UploadArchive>(received);
      auto pattern = (settings.temporaryDirectory / "coworkerd-control-XXXXXX").string();
      if (!mkdtemp(pattern.data())) co_return ApiAnswer::error(500, "INTERNAL", "cannot make an upload directory");
      const fs::path directory(pattern);
      KJ_DEFER({ std::error_code ignored; fs::remove_all(directory, ignored); });
      try {
        auto size = archive.bytes.size();
        auto files = unpackPackage(archive.bytes.asPtr(), directory, worker, version);
        archive.bytes = nullptr;
        auto input = coworkerd::readDeploymentManifest(directory / "manifest.json", tenant);
        if (!input.limits.empty()) {
          if (!archive.activate) co_return ApiAnswer::error(400, "INVALID_REQUEST",
              "an upload without activation takes no limits");
          const auto id = coworkerd::workerFullId(tenant, worker);
          if (input.limits.size() != 1 || !input.limits.contains(id))
            co_return ApiAnswer::error(400, "INVALID_REQUEST", "the package's limits may only name Worker " + id);
        }
        request = WorkerUpload::parse(input, tenant, worker, version, archive.activate, settings.pathRouting, size, files);
        auto code = coworkerd::readDeploymentCode(input, directory);
        prepared = DeploymentVersion::prepare(tenant, worker, version, *input.versions.begin()->second, code);
      } catch (const kj::Exception&) {
        co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid Worker package");
      } catch (const fs::filesystem_error&) {
        co_return ApiAnswer::error(500, "INTERNAL", "cannot unpack the Worker package");
      }
    }
    TrialService service{storage, timer, network, headerTable, settings.token, settings.memberTtlSeconds,
        settings.memberGraceMs, [this] { return admission.active() && !writer.isStopped(); }};
    co_return co_await publishUpload(writer, std::move(caller), std::move(*request), *prepared,
        [&](const auto& base, const auto& proposal, const auto& target) {
      return tryActivation(service, base, proposal, std::make_shared<const coworkerd::VersionDefinition>(target), {});
    });
  }

  // The members (the live heartbeats under members/, each one's address read once per epoch) and each member's
  // ETag-cached .summary and .suspects objects.
  struct Member { std::string id, address, state, epoch; uint64_t startedAtUnixMs = 0; int64_t heartbeatAgeMs = -1; };
  coworkerd::MemberStateDirectory memberDirectory;
  // The members last listed: while the object store cannot be listed they stand in for one-off node calls
  // (live logs, SQL statements, namespace inspection).
  std::optional<std::vector<Member>> listedMembers;
  kj::Promise<std::vector<Member>> members() {
    std::vector<Member> result;
    std::optional<std::string> failure;
    try {
      for (auto& member : co_await coworkerd::readStoreMembers(storage, settings.memberTtlSeconds, settings.memberGraceMs,
          &memberDirectory.recordsCache())) {
        if (!controlName(member.id)) continue;
        result.push_back({member.id, member.address, member.state, std::to_string(member.epoch), member.startedAtUnixMs,
            member.heartbeatAgeMs});
      }
    } catch (const kj::Exception& error) {
      failure = error.getDescription().cStr();
    }
    if (failure) {
      if (listedMembers) co_return *listedMembers;
      coworkerd::failStorage("object store request failed: the members cannot be listed (" + *failure + ")");
    }
    listedMembers = result;
    co_return result;
  }

  struct Fetched { bool ok = false, connected = false; uint status = 0; std::string body, error; };
  kj::Promise<Fetched> fetch(std::string url) {
    Fetched result;
    try {
      auto client = kj::newHttpClient(timer, headerTable, network, kj::none);
      kj::HttpHeaders headers(headerTable);
      headers.setPtr(kj::HttpHeaderId::CONNECTION, "close");
      if (!settings.token.empty()) headers.addPtr("Authorization", kj::str("Bearer ", settings.token.c_str()));
      auto call = client->request(kj::HttpMethod::GET, url.c_str(), headers, uint64_t(0));
      call.body = nullptr;
      auto work = [&]() -> kj::Promise<void> {
        auto answer = co_await call.response;
        auto text = co_await answer.body->readAllText(64 << 20);
        result.status = answer.statusCode;
        result.body = text.cStr();
      };
      co_await timer.timeoutAfter(settings.serverTimeoutMs * kj::MILLISECONDS, work());
      result.ok = result.status == 200;
      if (!result.ok) result.error = "HTTP " + std::to_string(result.status);
    } catch (const kj::Exception& error) {
      result.error = cleanReason(error.getDescription().cStr());
    }
    co_return result;
  }

  // Keep one namespace and one deadline across all pre-execution refusals.
  // An older peer parses the extra path segment as an invalid database name.
  kj::Promise<void> sqlQuery(Caller caller, const std::string& tenant, const std::string& database,
      const std::map<std::string, std::string>& query, kj::AsyncInputStream& body, ControlResponse& response) {
    const auto deadline = timer.now() + coworkerd::SQL_DEADLINE_MS * kj::MILLISECONDS;
    auto exceeded = [&]() {
      return fail(response, 503, "SQL_LIMIT_EXCEEDED", coworkerd::SQL_DEADLINE_REASON);
    };
    auto asked = query.find("resultsFormat");
    std::string format = asked == query.end() ? "ARRAY_OF_OBJECTS" : asked->second;
    if (format != "ARRAY_OF_OBJECTS" && format != "ROWS_AND_COLUMNS")
      co_return co_await fail(response, 400, "INVALID_REQUEST", "resultsFormat is ARRAY_OF_OBJECTS or ROWS_AND_COLUMNS");
    auto target = co_await coworkerd::control::readTenantNamespaces(writer, caller, tenant, std::nullopt, database)
        .exclusiveJoin(timer.atTime(deadline).then([] { return coworkerd::control::NamespaceAnswer{}; }));
    if (timer.now() >= deadline) co_return co_await exceeded();
    if (target.response.status != 200) co_return co_await send(response, std::move(target.response));
    if (!target.activeId) co_return co_await fail(response, 409, "CONFLICT", "database is not active");
    auto path = "/__coworkerd/databases/" + tenant + "/" + database + "/" + *target.activeId +
        "/query?resultsFormat=" + format;
    auto text = co_await readBody(body, response, 1 << 20, "a statement is at most 1 MiB")
        .exclusiveJoin(timer.atTime(deadline).then([] { return std::optional<std::string>(); }));
    if (!text) {
      if (!response.status) co_await exceeded();
      co_return;
    }
    auto list = co_await members().exclusiveJoin(timer.atTime(deadline).then([] { return std::vector<Member>(); }));
    std::optional<Fetched> refused;
    for (const auto& member: list) {
      if (timer.now() >= deadline) co_return co_await exceeded();
      if (member.state != "active") continue;
      auto answer = co_await ask(member.address, path, *text, deadline, true);
      if (!answer.ok) {
        if (answer.connected)
          co_return co_await fail(response, 503, "RESULT_UNCERTAIN", "the SQL request was sent but its response was lost");
        continue;
      }
      if (answer.status >= 400 && refusedBeforeSql(answer.body)) {
        refused = std::move(answer);
        continue;
      }
      co_return co_await sendJson(response, answer.status, answer.body);
    }
    if (timer.now() >= deadline) co_return co_await exceeded();
    if (refused) co_return co_await sendJson(response, refused->status, refused->body);
    co_return co_await fail(response, 503, "STORAGE_UNAVAILABLE", "no active node answered the SQL request");
  }

  static bool refusedBeforeSql(const std::string& body) {
    try {
      capnp::MallocMessageBuilder message;
      auto value = message.initRoot<capnp::JsonValue>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), value);
      auto code = coworkerd::json::text(value.asReader(), "code");
      auto reason = coworkerd::json::text(value.asReader(), "reason");
      return code == "PEER_UNAVAILABLE" || code == "SERVER_DRAINING" ||
          (code == "DO_UNAVAILABLE" && !reason.empty() && reason != coworkerd::SQL_RESET_REASON) ||
          code == "DO_OWNER_EXPIRED" || code == "DO_OWNER_DRAINING" || code == "DO_SHARD_EPOCH_MISMATCH";
    } catch (const kj::Exception&) {
      return false;
    }
  }

  kj::Promise<std::optional<std::string>> restorePeer(std::string path, std::string body) {
    // Only the destination copy has an empty body. Share the normal CLI
    // restore budget across members, including explicit non-owner replies.
    const bool copy = body.empty();
    const auto deadline = timer.now() + 600 * kj::SECONDS;
    for (const auto& member: co_await coworkerd::readStoreMembers(storage, settings.memberTtlSeconds,
        settings.memberGraceMs, &memberDirectory.recordsCache())) {
      if (timer.now() >= deadline || !admission.active() || writer.isStopped()) break;
      if (member.state != "active" || !controlName(member.id)) continue;
      auto answer = co_await ask(member.address, path, body, deadline, false);
      if (!answer.ok) {
        if (copy && answer.connected) break;
        continue;
      }
      if (answer.status == 200) co_return std::move(answer.body);
      if (answer.status == 409 || answer.status == 404) {
        capnp::MallocMessageBuilder message;
        auto root = message.initRoot<capnp::JsonValue>();
        KJ_REQUIRE(coworkerd::state::decodeRecordJson(answer.body, root).has_value(), "invalid restore refusal");
        auto value = coworkerd::json::field(root, "code");
        KJ_REQUIRE(value.isString(), "missing restore response code");
        auto code = value.getString();
        if (copy && answer.status == 409 && code == "RESTORE_NOT_OWNER") continue;
        if (!copy && answer.status == 404 && code == "RESTORE_POINT_NOT_FOUND") co_return std::nullopt;
      }
      if (copy) break;
    }
    coworkerd::failStorage("no storage member confirmed the restore request");
  }

  // A management POST returns the status and body or the dispatch boundary.
  kj::Promise<Fetched> ask(std::string address, std::string path, std::string body,
      kj::TimePoint deadline, bool sql) {
    Fetched result;
    try {
      auto work = [&]() -> kj::Promise<void> {
        // Establish the connection before creating the request. Only a failure before this boundary proves that
        // no SQL was sent; a lost response after it must never replay a potentially committed write.
        auto target = co_await network.parseAddress(address.c_str());
        auto stream = co_await target->connect();
        if (timer.now() >= deadline) co_return;
        // An abandoned SQL relay must signal a full disconnect to its peer.
        // A normal TCP FIN would let the peer continue writing its reply.
        auto reset = kj::defer([&] {
          KJ_IF_SOME(fd, stream->getFd()) {
            const linger resetOnClose{1, 0};
            (void)::setsockopt(fd, SOL_SOCKET, SO_LINGER, &resetOnClose, sizeof(resetOnClose));
          }
        });
        const auto remaining = (deadline - timer.now()) / kj::MILLISECONDS;
        result.connected = true;
        auto client = kj::newHttpClient(headerTable, *stream);
        kj::HttpHeaders headers(headerTable);
        headers.setPtr(kj::HttpHeaderId::HOST, address.c_str());
        headers.setPtr(kj::HttpHeaderId::CONNECTION, "close");
        headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
        if (!settings.token.empty()) headers.addPtr("Authorization", kj::str("Bearer ", settings.token.c_str()));
        if (sql) headers.addPtr(coworkerd::SQL_REMAINING_HEADER, kj::str(remaining));
        auto call = client->request(kj::HttpMethod::POST, path.c_str(), headers, body.size());
        if (!body.empty()) co_await call.body->write(kj::arrayPtr(body.data(), body.size()).asBytes());
        call.body = nullptr;
        auto answer = co_await call.response;
        auto text = co_await answer.body->readAllText(8 << 20);
        result.status = answer.statusCode;
        result.body.assign(text.begin(), text.size());
        reset.cancel();
      };
      co_await timer.timeoutAt(deadline + (sql ? settings.sqlReplyGraceMs : 0) * kj::MILLISECONDS, work());
      result.ok = result.status != 0;
      if (!result.ok) result.error = "no answer";
    } catch (const kj::Exception& error) {
      result.error = cleanReason(error.getDescription().cStr());
    }
    co_return result;
  }

  kj::Promise<std::string> status(const Caller& caller) {
    const auto nowUnixMs = wallTimeMsForTest();
    auto list = co_await memberDirectory.refresh(storage, monotonicTimeMs(), nowUnixMs, controlName);
    std::string out = "{\"apiserver\":{\"version\":" + versionJson() + ",\"instance\":\"" + jsonEscape(settings.instance) +
        "\",\"startedAtUnixMs\":" + std::to_string(settings.startedAtUnixMs);
    // Two fields of 0.3 stay, null: /v1 only adds fields (the endpoint and the revision of a store 0.4 does not have).
    if (caller.admin) out += ",\"etcdEndpoint\":null,\"storageEndpoint\":\"" +
        jsonEscape(settings.storage.endpoint) + "\",\"pathRouting\":" + (settings.pathRouting ? "true" : "false");
    out += "},\"caller\":" + std::string(caller.admin ? "{\"admin\":true}" : "{\"admin\":false,\"tenant\":\"" + caller.tenant + "\"}") +
        ",\"etcdRevision\":null,\"storage\":{\"tenantsRevision\":null,\"credentialsRevision\":null,\"client\":" +
        storage.stats().json();
    if (caller.admin && !writer.exhaustedCounter().empty())
      out += ",\"lastCounterError\":" + coworkerd::json::quote(writer.exhaustedCounter());
    out += "},\"nodes\":[";
    for (size_t i = 0; i < list.size(); ++i)
      out += (i ? "," : "") + coworkerd::renderNodeSummaryJson(list[i], false, !caller.admin, nowUnixMs);
    co_return out + "]}";
  }

  kj::Promise<void> nodes(std::optional<std::string> only, ControlResponse& response) {
    const auto nowUnixMs = wallTimeMsForTest();
    auto list = co_await memberDirectory.refresh(storage, monotonicTimeMs(), nowUnixMs, controlName);
    if (only) {
      std::erase_if(list, [&](const coworkerd::EvaluatedMember& item) { return item.member.id != *only; });
      if (list.empty()) co_return co_await fail(response, 404, "NODE_NOT_FOUND", "node " + *only + " is not a member (no live member key)");
    }
    std::string out = only ? std::string() : "{\"nodes\":[";
    for (size_t i = 0; i < list.size(); ++i)
      out += (i ? "," : "") + coworkerd::renderNodeSummaryJson(list[i], true, false, nowUnixMs);
    co_return co_await sendJson(response, 200, only ? out : out + "]}");
  }

  // Namespace inspection is advisory. Keep one tip per shard across pages
  // and fetch just the displayed term, even if its end mark was listed last.
  kj::Promise<std::map<uint32_t, coworkerd::state::TermChain>> shardTips(const std::string& namespaceId) {
    const auto prefix = coworkerd::state::dataPrefix(namespaceId) + "shards/";
    std::map<uint32_t, coworkerd::state::TermChain> tips;
    coworkerd::ListingProgress progress(coworkerd::ListingProgress::Scope::INCREMENTAL);
    std::string token;
    do {
      auto page = co_await storage.listPage(prefix, 1000, std::move(token));
      progress.advance(page.nextToken);
      for (const auto& item: page.objects) {
        auto rest = std::string_view(item.key).substr(prefix.size());
        auto slash = rest.find('/');
        if (slash == rest.npos || !slash || (slash > 1 && rest.front() == '0') ||
            !rest.substr(slash).starts_with("/terms/")) continue;
        uint32_t shard;
        auto parsed = std::from_chars(rest.data(), rest.data() + slash, shard);
        if (parsed.ec != std::errc{} || parsed.ptr != rest.data() + slash) continue;
        auto position = coworkerd::state::parseTermPosition(rest.substr(slash + 7));
        if (position) tips[shard].observe(*position, item.etag, item.lastModifiedUnixMs);
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    co_return tips;
  }

  // The owners of a namespace's shards and the numbers the nodes report, appended to `head` (which is left open).
  kj::Promise<coworkerd::ApiAnswer> namespaceAnswer(const std::string& tenant, std::string head,
      const std::string& namespaceId) {
    std::string owners = "[", problem;
    uint64_t objects = 0, bytes = 0;
    size_t taken = 0;
    try {
      auto tips = co_await shardTips(namespaceId);
      for (const auto& [shard, tip]: tips) {
        if (tip.damaged) {
          problem = "incomplete shard ownership chain";
          continue;
        }
        auto answer = co_await storage.get(coworkerd::data::key(
            coworkerd::data::TermKey{{namespaceId, shard}, tip.number, coworkerd::data::TermKey::TERM}));
        if (answer.status != 200) continue;
        capnp::MallocMessageBuilder message;
        auto value = message.initRoot<capnp::JsonValue>();
        auto tokens = coworkerd::state::decodeRecordJson(answer.bytes, value);
        if (!tokens) continue;
        auto reader = value.asReader();
        auto matches = [&](const char* field, uint64_t n) {
          auto number = coworkerd::json::field(reader, field);
          return number.isNumber() && (*tokens)(number) == std::to_string(n);
        };
        if (!matches("format", coworkerd::state::integration::FORMAT) || !matches("shard", shard) ||
            !matches("term", tip.number) || coworkerd::json::text(reader, "namespaceId") != namespaceId)
          continue;
        auto nodeId = coworkerd::json::text(reader, "nodeId");
        if (!coworkerd::nodeIdName(nodeId)) continue;
        owners += std::string(taken++ ? "," : "") + "{\"shard\":" + std::to_string(shard) +
            ",\"nodeId\":\"" + jsonEscape(nodeId) + "\",\"epoch\":\"" + std::to_string(tip.number) +
            "\",\"released\":" + (tip.ended ? "true" : "false") + ",\"epochUpdatedAtUnixMs\":" +
            (tip.acquired ? std::to_string(tip.acquired) : "null") + "}";
      }
    } catch (const kj::Exception& error) {
      problem = cleanReason(error.getDescription().cStr());
    }
    owners += ']';
    // The objects and the bytes: every node's state endpoint, summed over the nodes that answered.
    std::vector<Member> list;
    size_t answered = 0;
    try { list = co_await members(); } catch (const kj::Exception&) {}
    if (!list.empty()) {
      kj::Vector<kj::Promise<Fetched>> pending;
      for (const auto& member : list) pending.add(fetch("http://" + member.address + "/__coworkerd/state"));
      auto states = co_await kj::joinPromises(pending.releaseAsArray());
      for (const auto& fetched : states) {
        if (!fetched.ok) continue;
        ++answered;
        try {
          capnp::MallocMessageBuilder message;
          auto value = message.initRoot<capnp::JsonValue>();
          capnp::JsonCodec().decodeRaw(kj::arrayPtr(fetched.body.data(), fetched.body.size()), value);
          auto log = coworkerd::json::field(value.asReader(), "durableLog");
          if (!log.isObject()) continue;
          auto spaces = coworkerd::json::field(log, "namespaces");
          if (!spaces.isArray()) continue;
          for (auto entry : spaces.getArray()) {
            if (coworkerd::json::text(entry, "namespaceId") != namespaceId) continue;
            auto count = coworkerd::json::field(entry, "objects");
            if (count.isNumber()) objects += uint64_t(count.getNumber());
            bytes += coworkerd::json::integer(entry, "bytes");
          }
        } catch (const kj::Exception&) {
          continue;
        }
      }
    }
    head += ",\"shardsTaken\":" + std::to_string(taken) + ",\"owners\":" + owners + ",\"objects\":" +
        std::to_string(objects) + ",\"bytes\":\"" + std::to_string(bytes) + "\",\"approximate\":true,\"atUnixMs\":" +
        std::to_string(wallTimeMsForTest()) + ",\"nodesAnswered\":" + std::to_string(answered) + ",\"nodes\":" +
        std::to_string(list.size());
    if (!problem.empty()) head += std::string(",\"problem\":\"") + jsonEscape(problem) + "\"";
    co_return coworkerd::ApiAnswer::ok(head + "}");
  }

  kj::Promise<void> usage(const Caller& caller, std::optional<std::string> tenant,
      const std::map<std::string, std::string>& query, ControlResponse& response) {
    std::set<std::string> nodes;
    for (const auto& member: co_await members()) nodes.insert(member.id);
    co_await send(response, co_await inventory.usage(caller, std::move(tenant), query, wallTimeMsForTest(),
        std::move(nodes)));
  }

  struct LogLine { uint64_t atUnixMs, seq; std::string nodeId, json; };
  struct LogCursor { std::string address, epoch; uint64_t next = 0; bool started = false; };
  struct LogBatch { std::vector<LogLine> lines; std::string nodes; };
  kj::Promise<LogBatch> collect(const std::string& worker, uint64_t since, uint64_t limit,
      std::map<std::string, LogCursor>& cursors, const std::vector<Member>& list) {
    kj::Vector<kj::Promise<Fetched>> pending;
    for (const auto& member : list) {
      auto& cursor = cursors[member.id];
      cursor.address = member.address;
      std::string url = "http://" + member.address + "/__coworkerd/logs?worker=" + worker + "&limit=" + std::to_string(limit);
      url += cursor.started ? "&after=" + std::to_string(cursor.next) : "&since=" + std::to_string(since);
      pending.add(fetch(url));
    }
    auto answers = co_await kj::joinPromises(pending.releaseAsArray());
    LogBatch batch;
    for (size_t i = 0; i < list.size(); ++i) {
      const auto& member = list[i];
      auto& cursor = cursors[member.id];
      if (i) batch.nodes += ',';
      batch.nodes += "{\"nodeId\":\"" + jsonEscape(member.id) + "\",\"reachable\":" + (answers[i].ok ? "true" : "false");
      if (!answers[i].ok) {
        batch.nodes += ",\"problem\":\"" + jsonEscape(answers[i].error) + "\"}";
        continue;
      }
      try {
        capnp::MallocMessageBuilder message;
        auto json = message.initRoot<capnp::JsonValue>();
        capnp::JsonCodec().decodeRaw(kj::arrayPtr(answers[i].body.data(), answers[i].body.size()), json);
        const auto epoch = coworkerd::json::text(json, "epoch");
        // A node that restarted numbers its lines from 1 again: its new lines from now on.
        const bool restarted = cursor.started && epoch != cursor.epoch;
        cursor.epoch = epoch;
        auto next = coworkerd::json::field(json, "next");
        if (next.isNumber()) cursor.next = static_cast<uint64_t>(next.getNumber());
        cursor.started = true;
        if (!restarted) {
          for (auto entry : coworkerd::json::field(json, "lines").getArray()) {
            auto at = coworkerd::json::field(entry, "atUnixMs"), seq = coworkerd::json::field(entry, "seq");
            std::string text = capnp::JsonCodec().encodeRaw(entry).cStr();
            text.pop_back();
            text += ",\"nodeId\":\"" + jsonEscape(member.id) + "\"}";
            batch.lines.push_back({at.isNumber() ? static_cast<uint64_t>(at.getNumber()) : 0,
                seq.isNumber() ? static_cast<uint64_t>(seq.getNumber()) : 0, member.id, std::move(text)});
          }
        }
        for (const char* name : {"keptLines", "droppedLines", "truncatedLines", "evictedLines", "bufferBytes", "next"}) {
          auto value = coworkerd::json::field(json, name);
          if (!value.isNull()) batch.nodes += std::string(",\"") + name + "\":" + capnp::JsonCodec().encodeRaw(value).cStr();
        }
        batch.nodes += "}";
      } catch (const kj::Exception& error) {
        batch.nodes += ",\"problem\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"}";
      }
    }
    std::sort(batch.lines.begin(), batch.lines.end(), [](const LogLine& a, const LogLine& b) {
      return std::tie(a.atUnixMs, a.nodeId, a.seq) < std::tie(b.atUnixMs, b.nodeId, b.seq);
    });
    co_return batch;
  }

  kj::Promise<void> logs(std::string worker, const std::map<std::string, std::string>& query, ControlResponse& response) {
    uint64_t since = 0, limit = 200;
    bool valid = true;
    auto number = [&](const char* name, uint64_t& out) {
      auto found = query.find(name);
      if (found == query.end()) return;
      const auto& text = found->second;
      valid = valid && !text.empty() && text.size() <= 19 && std::all_of(text.begin(), text.end(), [](char c) { return c >= '0' && c <= '9'; });
      if (valid) out = std::stoull(text);
    };
    number("since", since);
    number("limit", limit);
    auto follow = query.find("follow");
    const bool following = follow != query.end() && (follow->second == "1" || follow->second == "true" || follow->second.empty());
    valid = valid && limit > 0 && limit <= 5000 && (follow == query.end() || following || follow->second == "0" || follow->second == "false");
    for (const auto& [key, value] : query) valid = valid && (key == "since" || key == "limit" || key == "follow");
    if (!valid)
      co_return co_await fail(response, 400, "INVALID_REQUEST", "GET .../logs[?since=<unix ms>][&limit=1..5000][&follow]");
    std::map<std::string, LogCursor> cursors;
    auto list = co_await members();
    auto first = co_await collect(worker, since, limit, cursors, list);
    // The newest `limit` lines of all nodes together.
    if (first.lines.size() > limit) first.lines.erase(first.lines.begin(), first.lines.end() - static_cast<long>(limit));
    if (!following) {
      std::string out = "{\"workerId\":\"" + jsonEscape(worker) + "\",\"nodes\":[" + first.nodes + "],\"lines\":[";
      for (size_t i = 0; i < first.lines.size(); ++i) out += (i ? "," : "") + first.lines[i].json;
      co_return co_await sendJson(response, 200, out + "]}");
    }
    // Server-sent events: every line as `data: <JSON>`; a comment every 15 s keeps idle connections open.
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "text/event-stream");
    headers.addPtrPtr("Cache-Control", "no-cache");
    auto stream = response.send(200, "OK", headers);
    std::string text = "event: nodes\ndata: [" + first.nodes + "]\n\n";
    for (const auto& line : first.lines) text += "data: " + line.json + "\n\n";
    co_await stream->write(kj::arrayPtr(text.data(), text.size()).asBytes());
    auto lastMembers = monotonicTimeMs(), lastWrite = monotonicTimeMs();
    for (;;) {
      co_await timer.afterDelay(500 * kj::MILLISECONDS);
      if (monotonicTimeMs() - lastMembers > 5000) {
        // Members that joined since start with their lines from now on.
        auto now = co_await members();
        for (const auto& member : now) if (!cursors.contains(member.id)) since = wallTimeMsForTest();
        list = std::move(now);
        lastMembers = monotonicTimeMs();
      }
      auto batch = co_await collect(worker, since, 5000, cursors, list);
      text.clear();
      for (const auto& line : batch.lines) text += "data: " + line.json + "\n\n";
      if (text.empty() && monotonicTimeMs() - lastWrite < 15000) continue;
      if (text.empty()) text = ": keep-alive\n\n";
      co_await stream->write(kj::arrayPtr(text.data(), text.size()).asBytes());
      lastWrite = monotonicTimeMs();
    }
  }

  kj::Promise<void> send(ControlResponse& response, const ApiAnswer& result) {
    if (result.status == 200) return sendJson(response, 200, result.body);
    // Preserve the attempted identity on uncertainty and the node's
    // public load diagnostic on rejection. Neither supplies a receipt.
    if (!result.body.empty() && ((result.status == 503 && result.code == "DEPLOYMENT_OUTCOME_UNKNOWN") ||
        (result.status == 422 && result.code == "LOAD_FAILED"))) {
      response.code = result.code;
      return sendJson(response, result.status, result.body);
    }
    return fail(response, result.status, result.code.c_str(), result.reason);
  }
  kj::Promise<void> fail(ControlResponse& response, uint status, const char* code, const std::string& reason) {
    response.code = code;
    return sendJson(response, status, "{\"code\":\"" + std::string(code) + "\",\"reason\":\"" + jsonEscape(cleanReason(reason)) + "\"}");
  }
  kj::Promise<void> methodNotAllowed(ControlResponse& response, const char* allowed) {
    return fail(response, 405, "METHOD_NOT_ALLOWED", std::string("allowed: ") + allowed);
  }
  kj::Promise<void> sendJson(kj::HttpService::Response& response, uint status, std::string body, const char* authenticate = nullptr) {
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    if (authenticate) headers.addPtrPtr("WWW-Authenticate", authenticate);
    const char* text = status == 200 ? "OK" : status == 400 ? "Bad Request" : status == 401 ? "Unauthorized" : status == 403 ? "Forbidden"
        : status == 404 ? "Not Found" : status == 405 ? "Method Not Allowed" : status == 409 ? "Conflict" : status == 413 ? "Payload Too Large"
        : status == 422 ? "Unprocessable Content" : status == 500 ? "Internal Server Error" : "Service Unavailable";
    auto owned = kj::heap<std::string>(std::move(body));
    auto stream = response.send(status, text, headers, owned->size());
    co_await stream->write(kj::arrayPtr(owned->data(), owned->size()).asBytes());
  }

  const ControlSettings& settings;
  coworkerd::ObjectStore& storage;
  kj::Timer& timer;
  kj::Network& network;
  const kj::HttpHeaderTable& headerTable;
  ControlAdmission& admission;
  TenantWriter& writer;
  ControlReports reports;
  coworkerd::control::PeriodicMaintenance<coworkerd::ObjectStore, ControlReports> maintenance;
  coworkerd::control::CredentialRequests<coworkerd::ObjectStore> credentials;
  coworkerd::control::InventoryRequests<coworkerd::ObjectStore, ControlReports> inventory;
  coworkerd::control::WorkerRequests<coworkerd::ObjectStore> workers;
};

// What this control plane registers as its own addresses in the object store (members/control-plane-<id>): its listen
// address's host, or every address of this host when it listens on all of them.
std::vector<std::string> controlAddresses(const std::string& listenAddress) {
  auto host = listenAddress.substr(0, listenAddress.rfind(':'));
  if (host.starts_with('[') && host.ends_with(']')) host = host.substr(1, host.size() - 2);
  if (!host.empty() && host != "0.0.0.0" && host != "::" && host != "*") return {host};
  std::vector<std::string> addresses;
  ifaddrs* interfaces = nullptr;
  if (getifaddrs(&interfaces) != 0) return addresses;
  for (auto* entry = interfaces; entry != nullptr; entry = entry->ifa_next) {
    if (entry->ifa_addr == nullptr) continue;
    char text[INET6_ADDRSTRLEN] = {};
    if (entry->ifa_addr->sa_family == AF_INET)
      inet_ntop(AF_INET, &reinterpret_cast<const sockaddr_in*>(entry->ifa_addr)->sin_addr, text, sizeof(text));
    else if (entry->ifa_addr->sa_family == AF_INET6)
      inet_ntop(AF_INET6, &reinterpret_cast<const sockaddr_in6*>(entry->ifa_addr)->sin6_addr, text, sizeof(text));
    else continue;
    std::string address = text;
    if (address.find('%') != std::string::npos) continue;  // a scoped link-local address: never a cluster's own
    if (std::find(addresses.begin(), addresses.end(), address) == addresses.end() && addresses.size() < 64) addresses.push_back(address);
  }
  freeifaddrs(interfaces);
  return addresses;
}

kj::Promise<void> checkBucketForever(TenantWriter& writer, kj::Timer& timer, uint32_t intervalMs) {
  for (;;) {
    co_await timer.afterDelay(intervalMs * kj::MILLISECONDS);
    try {
      co_await writer.check();
    } catch (const kj::Exception& error) {
      if (writer.isStopped() || !coworkerd::isStorageFailure(error)) throw;
    }
  }
}

// This control plane renews its own address registration in the object store (members/control-plane-<id>) every
// CONTROL_PLANE_RENEW_MS so nodes keep its addresses in their cluster egress deny set.
constexpr uint32_t CONTROL_PLANE_RENEW_MS = 10000;
kj::Promise<void> renewControlPlaneForever(ControlAdmission& admission, kj::Timer& timer) {
  const auto& key = admission.registrationKey();
  uint64_t failures = 0;
  for (;;) {
    co_await timer.afterDelay(CONTROL_PLANE_RENEW_MS * kj::MILLISECONDS);
    std::string failure;
    try {
      co_await timer.timeoutAfter(CONTROL_PLANE_RENEW_MS * kj::MILLISECONDS, admission.refresh());
      failures = 0;
      continue;
    } catch (const kj::Exception& error) {
      if (!admission.active()) throw;
      failure = cleanReason(error.getDescription().cStr());
    }
    ++failures;
    if (failures == 1 || failures % 60 == 0)
      std::cout << "[control] {\"event\":\"registration-renew-failed\",\"key\":\"" << jsonEscape(key)
                << "\",\"failures\":" << failures << ",\"reason\":\"" << jsonEscape(failure) << "\"}" << std::endl;
  }
}

// Stale control-plane address registrations left by crashed instances are removed once far past expiry (24 hours by
// the store's clock), at startup and once an hour after.
constexpr uint64_t CONTROL_PLANE_PRUNE_INTERVAL_MS = 3600000;
kj::Promise<void> pruneControlPlanesForever(coworkerd::ObjectStore& storage, kj::Timer& timer,
    ControlAdmission& admission, TenantWriter& writer) {
  auto expired = [](const auto& item) {
    return item.lastModifiedUnixMs && item.pageDateUnixMs > item.lastModifiedUnixMs &&
        item.pageDateUnixMs - item.lastModifiedUnixMs > coworkerd::CONTROL_PLANE_PRUNE_AGE_MS;
  };
  for (;;) {
    uint64_t pruned = 0;
    std::string failure;
    try {
      // This is the dedicated address prefix, independent of the number
      // of tenants. Complete the listing before removing anything.
      auto listing = co_await timer.timeoutAfter(10 * kj::SECONDS,
          storage.list(coworkerd::state::controlPlanePrefix()));
      for (const auto& listed: coworkerd::readControlPlaneListing(listing)) {
        if (listed.key == admission.registrationKey() || !expired(listed)) continue;
        // A renewal can record the same bytes and ETag with a newer time.
        auto current = co_await timer.timeoutAfter(5 * kj::SECONDS, storage.headObject(listed.key));
        // LIST strips the quotes. HEAD preserves them for If-Match.
        if (!current || listed.etag.empty() || current->etag != '"' + listed.etag + '"' || !expired(*current)) continue;
        co_await timer.timeoutAfter(5 * kj::SECONDS, writer.check());
        KJ_REQUIRE(admission.active(), "control admission stopped");
        co_await timer.timeoutAfter(5 * kj::SECONDS, storage.remove(listed.key));
        ++pruned;
      }
    } catch (const kj::Exception& error) {
      if (writer.isStopped() || !admission.active()) throw;
      failure = cleanReason(error.getDescription().cStr());
    }
    if (pruned > 0 || !failure.empty()) {
      std::cout << "[control] {\"event\":\"control-plane-prune\",\"pruned\":" << pruned
                << (failure.empty() ? std::string() : ",\"reason\":\"" + jsonEscape(failure) + "\"")
                << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
    }
    co_await timer.afterDelay(CONTROL_PLANE_PRUNE_INTERVAL_MS * kj::MILLISECONDS);
  }
}

int runControlPlane(const std::vector<std::string>& args) {
  ControlSettings settings;
  for (size_t i = 0; i < args.size(); ++i) {
    if (args[i] == "--config" && i + 1 < args.size()) settings.configFile = args[++i];
    else if (args[i].starts_with("--config=")) settings.configFile = args[i].substr(9);
    else KJ_FAIL_REQUIRE("unknown argument; usage: coworkerd-apiserver --config FILE", args[i].c_str());
  }
  KJ_REQUIRE(!settings.configFile.empty(), "control requires --config FILE");
  settings.configFile = fs::absolute(settings.configFile).string();
  auto config = ServerConfig::load(settings.configFile);
  KJ_REQUIRE(config.desiredState.objectStore.backend == "s3" && !config.desiredState.objectStore.endpoint.empty(),
      "the control plane keeps no state of its own: the desired state is the object store's -- set storage.endpoint (and "
      "storage.credentialsFile, the deploy identity)");
  // The test clock offset (clockOffsetMsForTest): the usage's hours as the nodes with the same offset count them.
  clockOffsetMsForTest = config.clockOffsetMsForTest;
  // The secrets key seals every secret's value before it is written (COWORKERD_SECRETS_KEY_FILE overrides the file's).
  settings.secretsKeyFile = config.secretsKeyFile;
  settings.secretsKeySource = settings.secretsKeyFile.empty() ? "unset" : "config";
  if (const char* file = std::getenv("COWORKERD_SECRETS_KEY_FILE"); file != nullptr && *file) {
    settings.secretsKeyFile = file;
    settings.secretsKeySource = "environment";
  }
  KJ_REQUIRE(!settings.secretsKeyFile.empty(), "the control plane seals secrets' values with the cluster's secrets key: set "
      "secrets.keyFile (or COWORKERD_SECRETS_KEY_FILE)");
  auto secretsKey = coworkerd::SecretsKey::load(settings.secretsKeyFile);
  settings.pollIntervalMs = config.controlPollIntervalMs;
  settings.startupTimeoutMs = config.desiredState.startupTimeoutMs;
  settings.storage = config.desiredState.objectStore;
  settings.memberTtlSeconds = config.membership.ttlSeconds;
  settings.memberGraceMs = config.membership.livenessGraceMs;
  settings.usageRetentionHours = coworkerd::state::effectiveUsageRetentionHours(config.usage.retentionHours);
  settings.cleanupGraceMs = config.controlCleanupGraceMs;
  settings.storageCredentials = !config.storageCredentialsFile.empty() ? "file" : !settings.storage.accessKey.empty() ? "inline"
      : std::getenv("AWS_ACCESS_KEY_ID") ? "environment" : "none";
  settings.listenAddress = config.controlListenAddress.empty() ? "0.0.0.0:8940" : config.controlListenAddress;
  settings.pathRouting = config.controlPathRouting;
  // The nodes' management token (what this sends to their trial, state and log endpoints).
  settings.token = config.managementToken;
  settings.tokenSource = settings.token.empty() ? "unset" : "config";
  if (const char* token = std::getenv("COWORKERD_MANAGEMENT_TOKEN"); token != nullptr && *token) {
    ServerConfig::checkToken(token, "COWORKERD_MANAGEMENT_TOKEN");
    settings.token = token;
    settings.tokenSource = "environment";
  }
  // The administrator's credential of /v1.
  settings.adminCredential = config.controlAdminCredential;
  settings.adminSource = settings.adminCredential.empty() ? "" : "config";
  if (const char* admin = std::getenv("COWORKERD_ADMIN_CREDENTIAL"); admin != nullptr && *admin) {
    ServerConfig::checkToken(admin, "COWORKERD_ADMIN_CREDENTIAL");
    settings.adminCredential = admin;
    settings.adminSource = "environment";
  }
  KJ_REQUIRE(!settings.adminCredential.empty(), "the control plane deploys code and requires the administrator's credential: "
      "set control.adminCredential or COWORKERD_ADMIN_CREDENTIAL");
  const char* temporary = std::getenv("TMPDIR");
  settings.temporaryDirectory = !config.controlTemporaryDirectory.empty() ? fs::path(config.controlTemporaryDirectory)
      : temporary && *temporary ? fs::path(temporary) : fs::path("/tmp");
  settings.maxUploadBytes = config.controlMaxUploadBytes;
  settings.serverTimeoutMs = config.controlServerTimeoutMs;
  settings.sqlReplyGraceMs = config.durableLog.confirmTimeoutMs + 5000;
  KJ_REQUIRE(fs::is_directory(settings.temporaryDirectory), "the control plane's temporary directory does not exist",
      settings.temporaryDirectory.string().c_str());
  settings.startedAtUnixMs = wallTimeMsForTest();
  {
    char host[256] = {};
    gethostname(host, sizeof(host) - 1);
    settings.instance = std::string(host[0] ? host : "apiserver") + ":" + std::to_string(::getpid());
  }

  // Capture shutdown before the event loop starts; a signal before next() stays queued.
  coworkerd::ShutdownSignals shutdown;
  auto io = kj::setupAsyncIo();
  auto headerTable = kj::HttpHeaderTable::Builder().build();
  auto& timer = io.provider->getTimer();
  coworkerd::ObjectStore storage(settings.storage, io.provider->getNetwork(), timer);
  auto address = io.provider->getNetwork().parseAddress(settings.listenAddress.c_str()).wait(io.waitScope);
  auto listener = address->listen();
  // Port zero asks the OS to choose an unused port; report and advertise the
  // bound endpoint, so callers need not reserve and release a port first.
  if (settings.listenAddress.ends_with(":0"))
    settings.listenAddress.replace(settings.listenAddress.rfind(':') + 1, std::string::npos,
        std::to_string(listener->getPort()));
  std::string registrationId;
  {
    std::array<unsigned char, 16> random{};
    KJ_REQUIRE(RAND_bytes(random.data(), random.size()) == 1, "cannot name this control plane's registration");
    constexpr const char* HEX = "0123456789abcdef";
    registrationId.reserve(32);
    for (auto byte : random) { registrationId += HEX[byte >> 4]; registrationId += HEX[byte & 15]; }
  }
  const auto announced = controlAddresses(settings.listenAddress);
  ControlAdmission admission(storage, {registrationId, {}, {}, coworkerd::state::MemberFeatures::CONTROL_PLANE},
      {settings.instance, announced});
  const auto& registrationKey = admission.registrationKey();
  const auto started = monotonicTimeMs();
  for (;;) {
    try {
      timer.timeoutAfter(std::min<uint32_t>(settings.startupTimeoutMs, 5000) * kj::MILLISECONDS,
          admission.refresh()).wait(io.waitScope);
      break;
    } catch (const kj::Exception& error) {
      if (admission.isStopped() || !coworkerd::isStorageFailure(error) ||
          monotonicTimeMs() - started >= settings.startupTimeoutMs) throw;
    }
    timer.afterDelay(250 * kj::MILLISECONDS).wait(io.waitScope);
  }
  TenantWriter writer(storage, admission.bucket(), admission.member(), {"*", {}, settings.cleanupGraceMs,
      coworkerd::state::ManifestLimits{}.encodedBytes, [&] { return admission.active(); },
      [&](coworkerd::state::NamespaceRegistration) -> kj::Promise<void> {
        // This process owns no local shards. Nodes observe the deletion
        // notice independently. The control plane waits only for local stop.
        coworkerd::requireStorage(admission.active(), "control admission expired during namespace removal");
        co_return;
      }, &timer});
  writer.check().wait(io.waitScope);
  ControlService service(settings, storage, timer, io.provider->getNetwork(), *headerTable, admission, writer, secretsKey);
  kj::HttpServer server(timer, *headerTable, [&](kj::AsyncIoStream& connection) -> kj::Own<kj::HttpService> {
    return kj::heap<coworkerd::SqlHttpCancellation>(service, connection);
  });
  std::cout << "[control] {\"event\":\"configuration\",\"version\":" << versionJson() << ",\"configFile\":\""
            << jsonEscape(settings.configFile) << "\",\"listenAddress\":\"" << jsonEscape(settings.listenAddress)
            << "\",\"storage\":{\"endpoint\":\""
            << jsonEscape(settings.storage.endpoint) << "\",\"bucket\":\"" << jsonEscape(settings.storage.bucket)
            << "\",\"credentials\":\"" << settings.storageCredentials << "\"},\"adminCredential\":\"set\",\"adminCredentialSource\":\""
            << settings.adminSource << "\",\"managementToken\":\"" << (settings.token.empty() ? "unset" : "set") << "\",\"tokenSource\":\""
            << settings.tokenSource << "\",\"pathRouting\":" << (settings.pathRouting ? "true" : "false")
            << ",\"temporaryDirectory\":\"" << jsonEscape(settings.temporaryDirectory.string())
            << "\",\"maxUploadBytes\":" << settings.maxUploadBytes << ",\"serverTimeoutMs\":" << settings.serverTimeoutMs
            << ",\"cleanupGraceMs\":" << settings.cleanupGraceMs
            << ",\"membership\":{\"backend\":\"objectStore\",\"ttlSeconds\":"
            << settings.memberTtlSeconds << ",\"livenessGraceMs\":" << settings.memberGraceMs << "},\"usage\":{\"retentionHours\":"
            << settings.usageRetentionHours << "},\"clockOffsetMsForTest\":"
            << clockOffsetMsForTest << ",\"desiredState\":{\"pollIntervalMs\":"
            << settings.pollIntervalMs << ",\"secretsKeyFile\":\"" << jsonEscape(settings.secretsKeyFile) << "\",\"secretsKeySource\":\""
            << settings.secretsKeySource << "\",\"secretsKey\":\"" << secretsKey.fingerprint() << "\",\"state\":{\"clusterId\":\"" << admission.bucket().clusterId << "\"}"
            << "}}" << std::endl;
  std::cout << "[control] {\"event\":\"register\",\"key\":\"" << jsonEscape(registrationKey) << "\",\"addresses\":[";
  for (size_t i = 0; i < announced.size(); ++i) std::cout << (i ? ",\"" : "\"") << jsonEscape(announced[i]) << "\"";
  std::cout << "]}" << std::endl;
  std::cout << "[control] ready http=" << settings.listenAddress << std::endl;
  auto stop = shutdown.next(io.unixEventPort);
  server.listenHttp(*listener).exclusiveJoin(stop.ignoreResult()).exclusiveJoin(runLogClock(timer))
      .exclusiveJoin(renewControlPlaneForever(admission, timer))
      .exclusiveJoin(pruneControlPlanesForever(storage, timer, admission, writer))
      .exclusiveJoin(service.maintainTenants())
      .exclusiveJoin(service.pruneChanges())
      .exclusiveJoin(checkBucketForever(writer, timer, settings.pollIntervalMs)).wait(io.waitScope);
  writer.stop();
  try {
    timer.timeoutAfter(2 * kj::SECONDS, admission.withdraw()).wait(io.waitScope);
  } catch (const kj::Exception& error) {
    std::cerr << "[control] registration removal failed: " << cleanReason(error.getDescription().cStr()) << std::endl;
  }
  std::cout << "[control] {\"event\":\"stopped\"}" << std::endl;
  return 0;
}

constexpr const char* USAGE =
    "usage: coworkerd-apiserver --config FILE  (the control plane's API, default 0.0.0.0:8940)\n"
    "       coworkerd-apiserver --version\n"
    "       coworkerd-apiserver tool <init|apply|upsert|remove|show|compile|secret|rotate|drain|restart> ...\n";

}  // namespace

int main(int argc, char** argv) {
  std::unique_ptr<coworkerd::AsyncLog> logging;
  try {
    executableArgument = argc > 0 ? argv[0] : "coworkerd-apiserver";
    std::vector<std::string> args(argv + 1, argv + argc);
    if (args.size() == 1 && (args[0] == "--version" || args[0] == "version")) {
      std::cout << versionText("coworkerd-apiserver");
      return 0;
    }
    if (args.empty() || (args.size() == 1 && (args[0] == "--help" || args[0] == "-h" || args[0] == "help"))) {
      (args.empty() ? std::cerr : std::cout) << USAGE;
      return args.empty() ? 2 : 0;
    }
    if (args[0] != "tool") {
      // The control plane: its own process, with the asynchronous log sink of the Servers.
      logging = std::make_unique<coworkerd::AsyncLog>();
      return runControlPlane(args);
    }
    // The deployment tool (`tool`), kept for the tests and for this daemon.
    kj::UnixEventPort::captureSignal(SIGTERM);
    kj::UnixEventPort::captureSignal(SIGINT);
    if (args.size() >= 2 && args[1] == "rotate") return coworkerd::runRotationTool(argc - 3, argv + 3);
    if (args.size() >= 2 && args[1] == "restart") return runDrainTool(argc - 3, argv + 3, true);
    if (args.size() >= 2 && args[1] == "drain") return runDrainTool(argc - 3, argv + 3);
    if (args.size() >= 2) return coworkerd::runDeploymentTool(argc - 2, argv + 2);
    std::cerr << USAGE;
    return 2;
  } catch (const kj::Exception& error) {
    std::cerr << "coworkerd-apiserver failed: " << error.getDescription().cStr() << std::endl;
    return 1;
  } catch (const std::exception& error) {
    std::cerr << "coworkerd-apiserver failed: " << error.what() << std::endl;
    return 1;
  }
}
