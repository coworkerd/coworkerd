#include "control.h"
#include "deployment.h"
#include "deployment-limits.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "state/control-admission.h"
#include "state/tool-deployment.h"
#include "object-store.h"
#include "object-state.h"
#include "state/activation-trial.h"
#include "state/tool-init.h"
#include "state/inventory-requests.h"
#include "state/worker-requests.h"
#include "state/tenant-ids.h"
#include "state/tenant-trial.h"
#include "code-package.h"
#include "support.h"

#include <capnp/message.h>

#include <termios.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <functional>
#include <iostream>
#include <sstream>

namespace coworkerd {
namespace {
using namespace json;

uint64_t nowUnixMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
}

// A secret's value of fewer bytes than this occurs in reasons by chance ("1" in a revision number): only a longer one
// found in a failure's reason withholds the reason.
constexpr size_t WITHHELD_MIN_BYTES = 8;

// A refusal reads as one sentence: "coworkerd-apiserver failed: <reason>".
[[noreturn]] void refuse(const std::string& reason) {
  kj::throwFatalException(kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__, kj::str(reason.c_str())));
}

struct ToolOptions {
  // The tenant whose Workers the change names; the manifest's names are read in it.
  std::string tenant = DEFAULT_TENANT;
  std::filesystem::path manifest, codeRoot;
  uint64_t pauseMs = 0;
  uint32_t maxRetries = 0;
  std::vector<std::string> workers;  // remove
  // Trial loads: on unless --no-trial. A named Server (--trial-server
  // URL) or else the cluster's members, Home first; a member's advertised
  // address may be mapped to the address this tool dials (--trial-address-map).
  bool trial = true;
  std::string trialServer;
  uint32_t trialTimeoutMs = 5000;
  std::map<std::string, std::string> trialAddressMap;
  // Where the members are: the heartbeats under members/ in `memberStore`, live within the TTL and grace of the
  // listing's Date.
  uint32_t memberTtlSeconds = 15, memberGraceMs = 10000;
  ObjectStore* memberStore = nullptr;
  // The Servers' management token, sent with every trial load: --token, else
  // COWORKERD_MANAGEMENT_TOKEN.
  std::string token;
  bool controlPlane = false;
  uint64_t cleanupGraceMs = 3600000;
};

struct Plan {
  std::vector<std::string> workers;
  std::set<std::string> trialLoaded;
};

// Trial loads: after the immutable parts are published and before the
// flip, one Server loads each new version (POST /__coworkerd/trial-load). A
// version that does not load stops the change: nothing is flipped, the
// published objects stay (immutable, harmless).

struct TrialContext {
  kj::Network& network;
  const kj::HttpHeaderTable& headers;
  std::string token;
};

// Both views belong to one write attempt. A retry must re-plan and
// trial against the new base, even if the Worker label is unchanged.
struct TenantTrials {
  const state::Manifest& before;
  const state::Manifest& edit;
  state::ManifestLimits limits;
  const std::function<bool()>& admitted;
  control::TrialResult& result;

  void checkAdmission() const {
    requireStorage(admitted && admitted(), "control admission expired during trial");
  }
};
struct TrialAttempt {
  bool answered = false;
  uint status = 0;
  std::string body, error;
  double elapsedMs = 0;
};

double millisecondsSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
}

// Awaited at once by postTrial, which owns the referenced values.
kj::Promise<void> exchangeTrial(TrialContext& context, kj::Timer& timer, const std::string& url, const std::string& body,
    const char* mediaType, TrialAttempt& attempt) {
  auto http = kj::newHttpClient(timer, context.headers, context.network, kj::none);
  kj::HttpHeaders headers(context.headers);
  headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, mediaType);
  headers.setPtr(kj::HttpHeaderId::CONNECTION, "close");
  if (!context.token.empty()) headers.addPtr("Authorization", kj::str("Bearer ", context.token.c_str()));
  auto call = http->request(kj::HttpMethod::POST, url.c_str(), headers, body.size());
  co_await call.body->write(kj::arrayPtr(body.data(), body.size()).asBytes());
  call.body = nullptr;
  auto response = co_await call.response;
  auto text = co_await response.body->readAllText(1 << 20);
  attempt.status = response.statusCode;
  attempt.body.assign(text.begin(), text.size());
  attempt.answered = true;
}

kj::Promise<TrialAttempt> postTrial(TrialContext& context, kj::Timer& timer, std::string url,
    const std::string& body, const char* mediaType, uint32_t timeoutMs) {
  const auto started = std::chrono::steady_clock::now();
  TrialAttempt attempt;
  try {
    co_await timer.timeoutAfter(timeoutMs * kj::MILLISECONDS, exchangeTrial(context, timer, url, body, mediaType, attempt));
  } catch (const kj::Exception& error) {
    attempt.answered = false;
    attempt.error = error.getDescription().cStr();
  }
  attempt.elapsedMs = millisecondsSince(started);
  co_return attempt;
}

struct TrialMember { std::string id, address; };

// The cluster's nodes: the live heartbeats on the object store.
kj::Promise<std::vector<TrialMember>> trialMembers(const ToolOptions& options) {
  KJ_REQUIRE(options.memberStore != nullptr, "the members are on the object store: the trial loads need it (--storage-endpoint)");
  std::vector<TrialMember> live;
  for (auto& member : co_await readStoreMembers(*options.memberStore, options.memberTtlSeconds, options.memberGraceMs)) {
    if (member.state != "active") continue;
    live.push_back({member.id, member.address});
  }
  co_return live;
}

// The verdict's JSON as the Server sent it, re-encoded (so a damaged answer
// cannot break this tool's output), and its outcome.
struct TrialVerdict { bool valid = false, ok = false; std::string category, message, serverId, json; };

TrialVerdict readTrialVerdict(const std::string& body, const VersionDefinition& version, const TenantTrials& tenant) {
  TrialVerdict verdict;
  try {
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), json);
    {
      KJ_REQUIRE(json.isObject(), "invalid trial verdict");
      std::set<std::string_view> fields;
      for (auto entry: json.getObject()) {
        auto name = entry.getName();
        auto text = std::string_view(name.begin(), name.size());
        KJ_REQUIRE(text.find('\0') == text.npos && fields.insert(text).second, "ambiguous trial verdict");
      }
    }
    auto ok = field(json, "ok");
    KJ_REQUIRE(ok.isBoolean(), "trial verdict without ok");
    verdict.ok = ok.getBoolean();
    auto category = field(json, "category"), detail = field(json, "message"), server = field(json, "nodeId");
    if (category.isString()) verdict.category = category.getString().cStr();
    if (detail.isString()) verdict.message = detail.getString().cStr();
    if (server.isString()) verdict.serverId.assign(server.getString().begin(), server.getString().size());
    KJ_REQUIRE(verdict.ok == verdict.category.empty(), "inconsistent trial verdict");
    if (verdict.category != "UNAVAILABLE") {
      auto matches = [&](const char* name, const std::string& expected) {
        auto value = field(json, name);
        return value.isString() && value.getString() == kj::StringPtr(expected.data(), expected.size());
      };
      auto base = std::to_string(tenant.before.revision);
      KJ_REQUIRE(matches("workerId", version.workerId) && matches("versionId", version.versionId) &&
          matches("definitionHash", version.definitionHash) && matches("requestedRevision", base) &&
          matches("viewRevision", base), "trial verdict for another target");
    }
    verdict.json = capnp::JsonCodec().encodeRaw(json).cStr();
    verdict.valid = true;
  } catch (const kj::Exception&) {}
  return verdict;
}

// Trials of every version whose pointer this change moves; adds the "trial"
// field to the report, or writes the refusal's record to `out` and refuses.
kj::Promise<void> runTrials(kj::Timer& timer, TrialContext& context, const char* operation,
    const DeploymentInput& desired, TenantTrials tenant, Plan& plan, const ToolOptions& options,
    std::ostream& report, std::ostream& out) {
  if (!options.trial) { report << ",\"trial\":{\"enabled\":false}"; co_return; }
  const auto phaseStarted = nowUnixMs();
  std::string records;
  size_t skipped = 0;
  {
    tenant.checkAdmission();
    const auto& old = tenant.before;
    const auto& next = tenant.edit;
    KJ_REQUIRE(old.status == "active" && next.status == "active" && old.tenantId == options.tenant &&
        old.tenantId == next.tenantId && old.revision == next.revision &&
        old.computation == next.computation && old.outbound == next.outbound, "trial base changed");
  }
  std::vector<std::shared_ptr<const VersionDefinition>> versions;
  for (const auto& id : plan.workers) {
    const auto& version = desired.versions.at(id + "@" + desired.active.at(id).versionId);
    {
      auto name = workerNameOf(id);
      const auto& pointer = tenant.edit.workers.at(name).active;
      KJ_REQUIRE(tenantOf(id) == tenant.edit.tenantId && id == version->workerId && pointer &&
          pointer->versionId == version->versionId && pointer->definitionHash == version->definitionHash &&
          desired.active.at(id) == versionPin(*version), "trial target changed");
      auto was = tenant.before.workers.find(name);
      if (was != tenant.before.workers.end() && was->second.active == pointer &&
          tenant.before.defaultLimits == tenant.edit.defaultLimits) continue;
    }
    if (!version->hasCode()) { ++skipped; continue; }  // static assets only: nothing to load
    versions.push_back(version);
  }
  std::vector<TrialMember> members;
  if (!options.trialServer.empty()) members.push_back({"", options.trialServer});
  else if (!versions.empty()) members = co_await trialMembers(options);
  tenant.checkAdmission();
  auto fail = [&](const std::string& reason, const std::string& record, bool rejected = false) {
    tenant.result.refusal = rejected
        ? control::TenantRefusal{422, "LOAD_FAILED", "node rejected the proposed Worker"}
        : control::TenantRefusal{503, "TRIAL_UNAVAILABLE", "no node could try the proposed Worker"};
    out << "{\"operation\":\"" << operation << "\",\"flipped\":false,\"trial\":{\"enabled\":true,\"server\":"
        << (options.trialServer.empty() ? std::string("\"members\"") : quote(options.trialServer))
        << ",\"timeoutMs\":" << options.trialTimeoutMs << ",\"versions\":[" << records
        << (records.empty() || record.empty() ? "" : ",") << record << "],\"startedAtUnixMs\":" << phaseStarted
        << ",\"finishedAtUnixMs\":" << nowUnixMs() << "},\"reason\":" << quote(reason) << '}' << std::endl;
    refuse(reason);
  };
  if (!versions.empty() && members.empty())
    fail(options.controlPlane ? "no member of the cluster can run the trial load (no node has registered); start a node first"
        : "no member of the cluster can run the trial load (no node has registered); deploy with --no-trial "
        "(for example the initial deployment, before any node runs) or name a node with --trial-server URL", "");
  for (const auto& version : versions) {
    bool routed = !tenant.edit.workers.at(workerNameOf(version->workerId)).routes.empty();
    auto body = state::ActivationTrial::encode(versionPin(*version), options.trialTimeoutMs,
        tenant.edit, tenant.limits);
    // Home first, as the Servers place this Worker: the isolate the trial
    // leaves behind is where its requests go.
    std::vector<TrialMember> order = members;
    if (options.trialServer.empty()) {
      std::vector<std::string> ids;
      for (const auto& member : members) ids.push_back(member.id);
      order.clear();
      for (const auto& id : rendezvousOrder(version->workerId, ids))
        for (const auto& member : members) if (member.id == id) order.push_back(member);
    }
    std::string attempts, problems;
    TrialVerdict decided;
    double elapsedMs = 0;
    std::string chosen;
    for (const auto& member : order) {
      auto address = member.address;
      if (auto mapped = options.trialAddressMap.find(address); mapped != options.trialAddressMap.end()) address = mapped->second;
      const auto url = options.trialServer.empty() ? "http://" + address + "/__coworkerd/trial-load"
          : (address.ends_with("/__coworkerd/trial-load") ? address : address + "/__coworkerd/trial-load");
      tenant.checkAdmission();
      auto attempt = co_await postTrial(context, timer, url, body,
          state::ActivationTrial::MEDIA_TYPE, options.trialTimeoutMs + 2000);
      tenant.checkAdmission();
      auto verdict = attempt.answered && attempt.status == 200 ?
          readTrialVerdict(attempt.body, *version, tenant) : TrialVerdict();
      std::string problem = !attempt.answered ? "unreachable: " + attempt.error
          : attempt.status == 401 ? "HTTP 401: the node requires the management token (--token or COWORKERD_MANAGEMENT_TOKEN)"
          : attempt.status != 200 ? "HTTP " + std::to_string(attempt.status)
          : (!verdict.valid || (!member.id.empty() && verdict.serverId != member.id)) ? "unreadable answer"
          : verdict.category == "UNAVAILABLE" ? "could not try: " + verdict.message : "";
      attempts += std::string(attempts.empty() ? "" : ",") + "{\"server\":" + quote(member.id.empty() ? url : member.id) +
          ",\"url\":" + quote(url) + ",\"elapsedMs\":" + std::to_string(attempt.elapsedMs) +
          ",\"status\":" + std::to_string(attempt.status) + ",\"problem\":" + (problem.empty() ? "null" : quote(problem)) + "}";
      if (!problem.empty()) {
        problems += std::string(problems.empty() ? "" : "; ") + (member.id.empty() ? url : member.id) + ": " + problem;
        continue;
      }
      decided = verdict;
      elapsedMs = attempt.elapsedMs;
      chosen = member.id.empty() ? url : member.id;
      break;
    }
    const auto label = version->workerId + "@" + version->versionId;
    auto record = "{\"workerId\":" + quote(version->workerId) + ",\"versionId\":" + quote(version->versionId) +
        ",\"definitionHash\":" + quote(version->definitionHash) + ",\"routed\":" + (routed ? "true" : "false") +
        ",\"server\":" + (chosen.empty() ? std::string("null") : quote(chosen)) + ",\"elapsedMs\":" + std::to_string(elapsedMs) +
        ",\"attempts\":[" + attempts + "],\"verdict\":" + (decided.valid ? decided.json : std::string("null")) + "}";
    if (!decided.valid) {
      fail(options.trialServer.empty()
          ? "none of the " + std::to_string(members.size()) + " members could run the trial load of " + label +
              " (" + problems + "); nothing flipped" + (options.controlPlane ? std::string()
              : ". Name a reachable node with --trial-server URL, or deploy with --no-trial")
          : "the trial node could not run the trial load of " + label + " (" + problems + "); nothing flipped", record);
    }
    if (!decided.ok) {
      tenant.result.category = decided.category;
      tenant.result.message = decided.message;
      fail("trial load of " + label + " failed on node " + decided.serverId + ": " + decided.category + ": " + decided.message +
          "; nothing flipped (the version was not published: it does not load)", record, true);
    }
    records += std::string(records.empty() ? "" : ",") + record;
    plan.trialLoaded.insert(version->workerId);
  }
  report << ",\"trial\":{\"enabled\":true,\"server\":" << (options.trialServer.empty() ? std::string("\"members\"") : quote(options.trialServer))
         << ",\"timeoutMs\":" << options.trialTimeoutMs << ",\"versions\":[" << records << "],\"skippedWithoutCode\":" << skipped
         << ",\"startedAtUnixMs\":" << phaseStarted << ",\"finishedAtUnixMs\":" << nowUnixMs() << "}";
}

// Secrets: secret put <worker> <name> (value on standard input), secret delete
// <worker> <name>, secret list <worker>. A value is sealed with the cluster's secrets key before it is written into
// the tenant's manifest. Nothing here prints, logs or reports a value: output carries names, lengths and times.

// The value as `wrangler secret put` reads it: a line typed without echo on a
// terminal, otherwise all of standard input; trailing whitespace removed.
std::string readSecretValue() {
  std::string value;
  if (isatty(STDIN_FILENO)) {
    std::cerr << "Enter the secret value: " << std::flush;
    termios saved{};
    const bool terminal = tcgetattr(STDIN_FILENO, &saved) == 0;
    if (terminal) { auto quiet = saved; quiet.c_lflag &= ~static_cast<tcflag_t>(ECHO); tcsetattr(STDIN_FILENO, TCSAFLUSH, &quiet); }
    std::getline(std::cin, value);
    if (terminal) tcsetattr(STDIN_FILENO, TCSAFLUSH, &saved);
    std::cerr << std::endl;
  } else {
    // Bounded: anything longer than the limit is refused without being kept.
    char buffer[4096];
    while (true) {
      const auto count = ::read(STDIN_FILENO, buffer, sizeof(buffer));
      if (count < 0 && errno == EINTR) continue;
      KJ_REQUIRE(count >= 0, "cannot read the secret value from standard input");
      if (count == 0) break;
      value.append(buffer, static_cast<size_t>(count));
      if (value.size() > 64 * 1024) { value.clear(); refuse("secret value exceeds 5 KiB"); }
    }
  }
  while (!value.empty() && (value.back() == ' ' || value.back() == '\t' || value.back() == '\n' ||
      value.back() == '\r' || value.back() == '\v' || value.back() == '\f')) value.pop_back();
  return value;
}

[[noreturn]] void refuseSecretUsage(const std::string& operation) {
  // Never echo the arguments: a value passed by mistake must not reach the output.
  if (operation == "put")
    refuse("secret put reads the value from standard input and takes no value argument or option; usage: "
        "coworkerd-apiserver tool secret put <worker> <name> [--tenant T] [--storage-endpoint URL] [--secrets-key-file FILE] "
        "< value-file (or type it when prompted)");
  refuse("usage: coworkerd-apiserver tool secret put|delete <worker> <name> [--tenant T] [--storage-endpoint URL] "
      "[--storage-bucket B] [--secrets-key-file FILE] [--max-retries N], or coworkerd-apiserver tool secret list <worker> "
      "[--tenant T] [--storage-endpoint URL] (--endpoint URL is accepted and unused)");
}

// The object store and the secrets key of a tool invocation: the options' values, else the environment's.
struct StoreArguments {
  ObjectStoreConfig config;
  std::string keyFile;
};
StoreArguments storeArguments() {
  StoreArguments arguments;
  if (auto value = std::getenv("COWORKERD_STORAGE_ENDPOINT")) arguments.config.endpoint = value;
  if (auto value = std::getenv("COWORKERD_STORAGE_BUCKET")) arguments.config.bucket = value;
  if (auto value = std::getenv("COWORKERD_OBJECT_DIRECTORY")) {
    arguments.config.backend = "directory";
    arguments.config.directory = value;
  }
  if (auto value = std::getenv("COWORKERD_SECRETS_KEY_FILE"); value != nullptr && *value) arguments.keyFile = value;
  return arguments;
}
std::optional<SecretsKey> loadKey(const std::string& file) {
  if (file.empty()) return std::nullopt;
  return SecretsKey::load(file);
}

// A command binds one object client to the marker it reads. Only init
// has permission to create the marker. Edits participate in change recovery.
using ToolWriter = control::BucketWriter<ObjectStore>;
kj::Promise<kj::Own<ToolWriter>> bindTool(ObjectStore& storage, const std::string& bucket, state::Access access) {
  state::MemberFeatures local{state::newChangeWriter().writer, {}, {state::RECOVERY_FEATURE}, state::MemberFeatures::TOOL};
  state::integration::SetupStore markers(storage);
  auto error = co_await state::checkBucket(markers, state::integration::FORMAT, std::nullopt, access, local);
  if (error) refuse("cannot read bucket " + bucket + ": missing or incompatible format");
  local.clusterId = *markers.localClusterId();
  state::Bucket expected{state::integration::FORMAT, local.clusterId};
  auto count = [&storage, id = local.clusterId] { return control::countToolNotice(storage, id, nowUnixMs()); };
  if (access == state::Access::REWRITE) co_await count();
  // There is no tool member record in 0.7. Bind the command to this
  // cluster for its lifetime. checkWriter revalidates REWRITE before PUT.
  auto writer = kj::heap<ToolWriter>(storage, expected, local, ToolWriter::Options{
      "*", {}, ToolOptions{}.cleanupGraceMs, state::ManifestLimits{}.encodedBytes,
      [access] { return access == state::Access::REWRITE; },
      [](state::NamespaceRegistration) -> kj::Promise<void> { KJ_UNREACHABLE; }, nullptr, count});
  co_await writer->check();
  co_return kj::mv(writer);
}

// Only a configuration for this store can admit an ordinary tenant's
// default-host routes. Other routes are decided by prepareRouteEdit.
bool toolPathRouting(const ObjectStoreConfig& store, const ToolOptions& options) {
  if (options.tenant == DEFAULT_TENANT) return false;
  auto path = std::getenv("COWORKERD_CONFIG");
  if (!path || !*path) return false;
  auto config = ServerConfig::load(path);
  auto& configured = config.desiredState.objectStore;
  KJ_REQUIRE(configured.backend == store.backend && configured.endpoint == store.endpoint &&
      configured.bucket == store.bucket, "control configuration is for another store");
  return config.controlPathRouting;
}

kj::Promise<void> deployBatch(control::ToolDeployment::Mode mode, ObjectStore& storage,
    const ObjectStoreConfig& config, kj::Timer& timer, const ToolOptions& options, TrialContext& trials,
    std::optional<SecretsKey> key) {
  using namespace control;
  const auto started = nowUnixMs();
  const auto& id = options.tenant;
  auto name = mode == ToolDeployment::APPLY ? "apply" : "upsert";
  auto writer = co_await bindTool(storage, config.bucket, state::Access::REWRITE);
  bool pathRouting = toolPathRouting(config, options);
  std::span<const SecretsKey> keys;
  if (key) keys = {&*key, 1};
  WorkerRequests requests(*writer, storage, keys, pathRouting);
  auto batch = [&] {
    auto input = readDeploymentManifest(options.manifest, id);
    auto files = readDeploymentCode(input, options.codeRoot.empty() ? options.manifest.parent_path() : options.codeRoot);
    return ToolDeployment(id, mode, std::move(input), files);
  }();
  Plan plan;
  for (const auto& [worker, pin]: batch.desired().active) plan.workers.push_back(worker);
  std::map<std::string, WorkerLimits> tried;
  std::function<bool()> admitted = [&] { return !writer->isStopped(); };
  std::ostringstream report;
  unsigned attempts = 0;
  uint64_t revision = 0, submitted = 0;
  std::vector<std::string> removed;
  auto published = co_await writer->activateBatch(id, batch.targets(), pathRouting,
      [&](const state::Manifest& base) { return batch.propose(base); },
      [&](const state::Manifest& base, const state::Manifest& edit) -> kj::Promise<void> {
    ++attempts;
    revision = base.revision;
    for (const auto& [worker, limits]: tried) {
      if (activationTrialLimits(edit, worker) != limits) failConflict("activation limits changed during trial load");
    }
    co_await requests.checkDeployment(base, edit, batch.targets());
    removed.clear();
    for (const auto& [worker, entry]: base.workers) {
      auto& next = edit.workers.at(worker);
      if ((entry.active || !entry.routes.empty()) && !next.active && next.routes.empty())
        removed.push_back(workerFullId(id, worker));
    }
    report.str("");
    plan.trialLoaded.clear();
    TrialResult result;
    co_await runTrials(timer, trials, name, batch.desired(), TenantTrials{base, edit, {}, admitted, result},
        plan, options, report, std::cout);
    for (const auto& worker: plan.trialLoaded) tried[worker] = activationTrialLimits(edit, worker);
    if (options.pauseMs && attempts == 1) {
      std::cerr << "deployment paused before write; trial-loaded-workers: " << plan.trialLoaded.size() << std::endl;
      co_await timer.afterDelay(options.pauseMs * kj::MILLISECONDS);
    }
    submitted = nowUnixMs();
  }, options.maxRetries + 1);
  requireStorage(published.change && published.manifest.tenantId == id, "missing deployment receipt");
  auto current = published.manifest.revision;
  std::cout << R"({"operation":)" << quote(name) << R"(,"tenant":)" << quote(id)
            << R"(,"revision":)" << quote(std::to_string(current)) << R"(,"change":)" << published.changeJson()
            << R"(,"readRevision":)" << quote(std::to_string(revision))
            << R"(,"changed":)" << (current != revision ? "true" : "false")
            << R"(,"attempts":)" << attempts << R"(,"retries":)" << attempts - 1 << R"(,"workers":[)";
  for (size_t i = 0; i < plan.workers.size(); ++i) std::cout << (i ? "," : "") << quote(plan.workers[i]);
  std::cout << R"(],"removed":[)";
  for (size_t i = 0; i < removed.size(); ++i) std::cout << (i ? "," : "") << quote(removed[i]);
  std::cout << R"(],"startedAtUnixMs":)" << started << R"(,"submittedAtUnixMs":)" << submitted
            << R"(,"committedAtUnixMs":)" << nowUnixMs() << report.str() << '}' << std::endl;
}

kj::Promise<void> removeDeployment(ObjectStore& storage, const std::string& bucket, kj::Timer& timer,
    const ToolOptions& options) {
  using namespace control;
  auto writer = co_await bindTool(storage, bucket, state::Access::REWRITE);
  WorkerRequests requests(*writer, storage, {}, true);
  WorkerManagement<ObjectStore> management(*writer);
  std::set<std::string> names;
  for (const auto& id: options.workers) {
    KJ_REQUIRE(tenantOf(id) == options.tenant && names.insert(workerNameOf(id)).second,
        "expected distinct Workers in one tenant");
  }
  std::optional<unsigned> remaining = options.maxRetries + 1;
  bool paused = false;
  while (*remaining) {
    auto head = co_await writer->read(options.tenant);
    if (!head) refuse("no such tenant");
    auto view = co_await requests.removalSnapshot(std::move(*head), names, false);
    bool changedBase = false;
    std::optional<ApiAnswer> refusal;
    auto edit = removeWorkers(options.tenant, names, nowUnixMs(), state::MemberFeatures::TOOL,
        view, refusal, changedBase);
    PublishedTenant published;
    try {
      if (options.pauseMs && !paused) {
        edit(view.manifest);
        std::cerr << "deployment paused before write; trial-loaded-workers: 0" << std::endl;
        co_await timer.afterDelay(options.pauseMs * kj::MILLISECONDS);
        paused = true;
      }
      published = co_await management.publish(options.tenant, std::move(edit), remaining);
    } catch (const kj::Exception&) {
      if (refusal) refuse(refusal->reason);
      throw;
    }
    if (changedBase) continue;
    KJ_REQUIRE(published.change.has_value() && published.manifest.tenantId == options.tenant, "missing removal receipt");
    std::cout << R"({"operation":"remove","tenant":)" << quote(options.tenant)
              << R"(,"revision":)" << quote(std::to_string(published.manifest.revision))
              << R"(,"change":)" << published.changeJson() << R"(,"removed":[)";
    bool first = true;
    for (const auto& name: names) {
      std::cout << (first ? "" : ",") << quote(workerFullId(options.tenant, name));
      first = false;
    }
    std::cout << "]}" << std::endl;
    co_return;
  }
  refuse("tenant changed during Worker removal");
}

kj::Promise<void> inspectDeployment(ObjectStore& storage, const std::string& bucket,
    std::optional<SecretsKey> key, std::optional<std::string> tenant, std::optional<std::string> secretsOf) {
  using namespace control;
  auto bound = co_await bindTool(storage, bucket, state::Access::READ);
  auto& writer = *bound;
  std::span<const SecretsKey> keys;
  if (key) keys = {&*key, 1};
  if (secretsOf) {
    auto head = co_await writer.read(*tenant);
    if (!head) refuse("no such tenant");
    auto answer = inspectSecrets(*head, keys, *secretsOf, {}, state::MemberFeatures::TOOL);
    if (answer.status != 200) refuse(answer.reason);
    std::cout << answer.body << std::endl;
    co_return;
  }

  // Spool the public result, one tenant at a time. A failed later page
  // must not present the first page as a complete inventory.
  auto file = std::tmpfile();
  KJ_REQUIRE(file != nullptr, "cannot open the temporary inventory");
  KJ_DEFER(std::fclose(file));
  ControlReports reports;
  WorkerRequests workers(writer, storage, keys, true);
  bool first = true;
  co_await InventoryRequests<ObjectStore, ControlReports>::visitTool(writer, reports, std::move(tenant),
      [&](const state::Manifest& m) -> kj::Promise<void> {
    auto answer = co_await workers.show(m);
    if (answer.status != 200) refuse(answer.reason);
    if (!first) { KJ_REQUIRE(std::fputc(',', file) != EOF, "cannot write the inventory"); }
    first = false;
    KJ_REQUIRE(std::fwrite(answer.body.data(), 1, answer.body.size(), file) == answer.body.size(),
        "cannot write the inventory");
  });
  KJ_REQUIRE(std::fseek(file, 0, SEEK_SET) == 0, "cannot rewind the inventory");
  std::cout << R"({"tenants":[)";
  char buffer[16384];
  while (auto n = std::fread(buffer, 1, sizeof(buffer), file)) std::cout.write(buffer, n);
  KJ_REQUIRE(!std::ferror(file), "cannot read the inventory");
  std::cout << "]}" << std::endl;
}

int runSecretTool(int argc, char** argv) {
  if (argc < 1) refuseSecretUsage("");
  const std::string operation = argv[0];
  if (operation != "put" && operation != "delete" && operation != "list") refuseSecretUsage("");
  const size_t positionals = operation == "list" ? 1 : 2;
  std::vector<std::string> names;
  std::string tenant = DEFAULT_TENANT;
  auto arguments = storeArguments();
  uint32_t maxRetries = 8;
  for (int index = 1; index < argc; ++index) {
    const std::string argument = argv[index];
    // The address of the store 0.3 kept the deployment state in: accepted, unused.
    if (argument == "--endpoint" && index + 1 < argc) { ++index; continue; }
    if (argument == "--storage-endpoint" && index + 1 < argc) { arguments.config.endpoint = argv[++index]; continue; }
    if (argument == "--storage-bucket" && index + 1 < argc) { arguments.config.bucket = argv[++index]; continue; }
    if (argument == "--storage-region" && index + 1 < argc) { arguments.config.region = argv[++index]; continue; }
    if (argument == "--secrets-key-file" && index + 1 < argc) { arguments.keyFile = argv[++index]; continue; }
    if (argument == "--tenant" && index + 1 < argc) {
      tenant = argv[++index];
      if (!tenantName(tenant)) refuse("expected a lowercase DNS label as the tenant id");
      continue;
    }
    if (argument == "--max-retries" && index + 1 < argc) {
      const std::string text = argv[++index];
      if (text.empty() || text.size() > 3 || !std::all_of(text.begin(), text.end(), [](unsigned char c) { return std::isdigit(c); }))
        refuseSecretUsage(operation);
      maxRetries = static_cast<uint32_t>(std::stoul(text));
      continue;
    }
    if (argument.starts_with("-") || names.size() == positionals) refuseSecretUsage(operation);
    names.push_back(argument);
  }
  if (names.size() != positionals || arguments.config.endpoint.empty()) refuseSecretUsage(operation);
  // Not echoed either: a value typed in place of a name must not reach the output.
  if (!deploymentSafeName(names[0])) refuse("invalid workerId (letters, digits, '-', '_' and '.')");
  if (positionals == 2 && !environmentName(names[1]))
    refuse("invalid secret name (a JavaScript identifier of ASCII letters, digits, '_' and '$')");
  std::string value;
  if (operation == "put") value = readSecretValue();
  auto io = kj::setupAsyncIo();
  ObjectStore storage(arguments.config, io.provider->getNetwork(), io.provider->getTimer());
  if (operation == "list") {
    inspectDeployment(storage, arguments.config.bucket, loadKey(arguments.keyFile), tenant, names[0]).wait(io.waitScope);
    return 0;
  }
  try {
    auto key = loadKey(arguments.keyFile);
    if (!key && operation == "put") refuse("secret put requires a secrets key file");
    auto writer = bindTool(storage, arguments.config.bucket, state::Access::REWRITE).wait(io.waitScope);
    std::span<const SecretsKey> keys;
    if (key) keys = {&*key, 1};
    control::WorkerRequests requests(*writer, storage, keys, true);
    auto answer = requests.toolSecret({tenant, names[0], nowUnixMs()}, names[1],
        operation == "put" ? std::optional(value) : std::nullopt, maxRetries).wait(io.waitScope);
    if (answer.status != 200) refuse(answer.reason.empty() ? answer.code : answer.reason);
    std::cout << answer.body << std::endl;
  } catch (const kj::Exception& error) {
    // Defence in depth: a failure description never quotes the value.
    std::string description = error.getDescription().cStr();
    if (operation == "put" && value.size() >= WITHHELD_MIN_BYTES && (description.find(value) != std::string::npos ||
        description.find(base64(value)) != std::string::npos))
      refuse("secret put failed (detail withheld: it would quote the value)");
    throw;
  }
  return 0;
}
}  // namespace

// ---------------------------------------------------------------------------
kj::Promise<control::TrialResult> control::tryActivation(TrialService& service,
    const state::Manifest& base, const state::Manifest& proposed,
    std::shared_ptr<const VersionDefinition> target, state::ManifestLimits limits) {
  KJ_REQUIRE(target.get() != nullptr && base.tenantId != DEFAULT_TENANT, "invalid API trial target");
  ToolOptions options;
  options.tenant = base.tenantId;
  options.controlPlane = true;
  options.memberStore = &service.storage;
  options.memberTtlSeconds = service.ttlSeconds;
  options.memberGraceMs = service.graceMs;
  TrialContext transport{service.network, service.headers, service.managementToken};
  DeploymentInput input;
  input.versions.emplace(target->key(), target);
  input.active.emplace(target->workerId, versionPin(*target));
  Plan plan;
  plan.workers.push_back(target->workerId);
  std::ostringstream report, failure;
  TrialResult result;
  try {
    co_await runTrials(service.timer, transport, "activate", input,
        TenantTrials{base, proposed, limits, service.admitted, result}, plan, options, report, failure);
  } catch (const kj::Exception&) {
    if (!result.refusal) throw;
    result.record = failure.str();
    co_return result;
  }
  result.loaded = !plan.trialLoaded.empty();
  result.record = R"({"operation":"activate")" + report.str() + '}';
  co_return result;
}

int runDeploymentTool(int argc, char** argv) {
  KJ_REQUIRE(argc > 0, "usage: coworkerd-apiserver tool <init|apply|upsert|remove|show|compile> [--storage-endpoint URL] "
      "[--storage-bucket B] [--setup-file FILE] [--enable-change-recovery] [--tenant T] [--manifest PATH] [--worker ID]... [--no-trial | --trial-server URL] "
      "[--trial-timeout-ms N] [--trial-address-map ADVERTISED=DIALED]... [--membership objectStore [--membership-ttl-seconds N] "
      "[--membership-grace-ms N]] [--token TOKEN], or coworkerd-apiserver tool secret <put|delete|list> ...");
  const std::string operation = argv[0];
  // Its own parser: no argument of a secret command is ever echoed.
  if (operation == "secret") return runSecretTool(argc - 1, argv + 1);
  ToolOptions options;
  bool tenantGiven = false, enableRecovery = false;
  std::optional<std::filesystem::path> setupFile;
  std::optional<uint32_t> maxRetries;
  auto arguments = storeArguments();
  auto& objectConfig = arguments.config;
  if (auto value = std::getenv("COWORKERD_MANAGEMENT_TOKEN")) options.token = value;
  auto number = [](const char* text, uint64_t limit, const char* name) {
    size_t end = 0;
    auto value = std::stoull(text, &end);
    KJ_REQUIRE(end == std::string(text).size() && value <= limit, "invalid numeric option", name);
    return value;
  };
  for (int index = 1; index < argc; index += 2) {
    std::string flag = argv[index];
    if (flag == "--enable-change-recovery") {
      KJ_REQUIRE(operation == "init" && !enableRecovery, "--enable-change-recovery requires init");
      enableRecovery = true;
      --index;
      continue;
    }
    if (flag == "--no-trial") { options.trial = false; --index; continue; }
    KJ_REQUIRE(index + 1 < argc, "missing deployment option value", argv[index]);
    // The address of the store 0.3 kept the members in: accepted, unused (the members are on the object store).
    if (flag == "--endpoint") continue;
    else if (flag == "--membership") {
      KJ_REQUIRE(std::string(argv[index + 1]) == "objectStore", "--membership takes objectStore (the members are on the object store)",
          argv[index + 1]);
    }
    else if (flag == "--membership-ttl-seconds")
      options.memberTtlSeconds = static_cast<uint32_t>(number(argv[index + 1], 86400, "membership-ttl-seconds"));
    else if (flag == "--membership-grace-ms")
      options.memberGraceMs = static_cast<uint32_t>(number(argv[index + 1], 3600000, "membership-grace-ms"));
    else if (flag == "--tenant") {
      // The tenant whose Workers the manifest names; without it, the default tenant.
      options.tenant = argv[index + 1];
      KJ_REQUIRE(tenantName(options.tenant), "expected a lowercase DNS label as the tenant id", argv[index + 1]);
      tenantGiven = true;
    }
    else if (flag == "--setup-file") {
      KJ_REQUIRE(operation == "init" && !setupFile && *argv[index + 1], "--setup-file requires init and one file");
      setupFile = argv[index + 1];
    }
    else if (flag == "--manifest") options.manifest = argv[index + 1];
    else if (flag == "--code-directory") options.codeRoot = argv[index + 1];
    else if (flag == "--storage-endpoint") objectConfig.endpoint = argv[index + 1];
    else if (flag == "--storage-bucket") objectConfig.bucket = argv[index + 1];
    else if (flag == "--storage-region") objectConfig.region = argv[index + 1];
    else if (flag == "--secrets-key-file") arguments.keyFile = argv[index + 1];
    else if (flag == "--object-directory") {
      objectConfig.backend = "directory";
      objectConfig.directory = argv[index + 1];
    }
    else if (flag == "--pause-before-flip-ms") options.pauseMs = number(argv[index + 1], 60000, "pause-before-flip-ms");
    else if (flag == "--max-retries") maxRetries = number(argv[index + 1], 100, "max-retries");
    // The transaction size of 0.3's deployment state: a tenant's change is one object now, whatever its size. Accepted, unused.
    else if (flag == "--max-txn-ops") number(argv[index + 1], 100000, "max-txn-ops");
    else if (flag == "--token") options.token = argv[index + 1];
    else if (flag == "--trial-server") {
      const std::string url = argv[index + 1];
      KJ_REQUIRE(url.starts_with("http://") && url.size() > 7, "--trial-server takes an http:// URL", url.c_str());
      options.trialServer = url.ends_with('/') ? url.substr(0, url.size() - 1) : url;
    } else if (flag == "--trial-timeout-ms") {
      options.trialTimeoutMs = static_cast<uint32_t>(number(argv[index + 1], 60000, "trial-timeout-ms"));
      KJ_REQUIRE(options.trialTimeoutMs > 0, "--trial-timeout-ms must be positive");
    } else if (flag == "--trial-address-map") {
      // ADVERTISED=DIALED: a member advertises an address this tool cannot
      // dial (another network, a port forward); the trial goes to DIALED.
      const std::string pair = argv[index + 1];
      const auto equals = pair.find('=');
      KJ_REQUIRE(equals != std::string::npos && equals > 0 && equals + 1 < pair.size(),
          "--trial-address-map takes ADVERTISED=DIALED", pair.c_str());
      options.trialAddressMap[pair.substr(0, equals)] = pair.substr(equals + 1);
    }
    else if (flag == "--worker") {
      KJ_REQUIRE(deploymentSafeName(argv[index + 1]), "invalid workerId", argv[index + 1]);
      options.workers.push_back(argv[index + 1]);
    } else KJ_FAIL_REQUIRE("unknown deployment option", flag.c_str());
  }
  // A Worker's name on the command line is its name in the tenant.
  for (auto& worker : options.workers) worker = workerFullId(options.tenant, worker);
  if (operation == "compile") {
    KJ_REQUIRE(!options.manifest.empty(), "compile requires --manifest");
    auto input = readDeploymentManifest(options.manifest, options.tenant);
    readDeploymentCode(input, options.codeRoot.empty() ? options.manifest.parent_path() : options.codeRoot);
    // A manifest names secrets but holds no values; their presence is checked when deploying.
    auto state = DeploymentState::fromInput(input, 0, 0, false);
    auto problem = state.firstProblem();
    KJ_REQUIRE(problem.empty(), problem.c_str());
    KJ_REQUIRE(!state.routes().empty(), "at least one route is required");
    std::cout << "{\"definitions\":[";
    size_t index = 0;
    for (const auto& [label, version] : input.versions) {
      if (index++) std::cout << ',';
      std::cout << definitionJson(*version);
    }
    std::cout << "]}" << std::endl;
    return 0;
  }
  KJ_REQUIRE(!objectConfig.endpoint.empty() || objectConfig.backend == "directory",
      "the desired state is in the object store: --storage-endpoint URL (or COWORKERD_STORAGE_ENDPOINT)");
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  auto& timer = io.provider->getTimer();
  ObjectStore storage(objectConfig, io.provider->getNetwork(), timer);
  if (operation == "init") {
    KJ_REQUIRE(objectConfig.backend == "s3", "cluster setup requires an object store");
    KJ_REQUIRE(!enableRecovery || setupFile, "enabling recovery requires the original setup file");
    // Only this explicit command asserts the operator's setup window.
    // A negative read cannot release it after an uncertain create.
    try {
      control::SetupProposal proposal(setupFile, std::cerr);
      const bool resume = proposal.dispatched();
      control::ToolInit init(storage, proposal);
      init.run(options.cleanupGraceMs, enableRecovery).wait(io.waitScope);
      std::cout << "{\"operation\":\"init\",\"bucket\":" << quote(objectConfig.bucket)
                << ",\"format\":\"" << (resume ? "present" : "created") << "\",\"clusterId\":"
                << quote(proposal.bucket().clusterId) << ",\"client\":" << storage.stats().json() << "}" << std::endl;
      return 0;
    } catch (const kj::Exception& error) {
      refuse("bucket " + objectConfig.bucket + " stays reserved. Finish the same setup or discard the bucket and "
          "the setup file together. " + error.getDescription().cStr());
    }
  }
  if (operation == "show") {
    inspectDeployment(storage, objectConfig.bucket, loadKey(arguments.keyFile),
        tenantGiven ? std::optional(options.tenant) : std::nullopt, {}).wait(io.waitScope);
    return 0;
  }
  if (operation == "remove") {
    KJ_REQUIRE(!options.workers.empty(), "remove requires --worker");
    options.maxRetries = maxRetries.value_or(8);
    removeDeployment(storage, objectConfig.bucket, timer, options).wait(io.waitScope);
    return 0;
  }
  options.memberStore = &storage;
  if (operation == "apply" || operation == "upsert") {
    KJ_REQUIRE(!options.manifest.empty(), "apply and upsert require --manifest");
    KJ_REQUIRE(options.workers.empty(), "--worker is only for remove");
    // apply keeps the original whole-state contract: a conflict fails without retry.
    options.maxRetries = maxRetries.value_or(operation == "apply" ? 0 : 8);
    TrialContext trials{io.provider->getNetwork(), *headers, options.token};
    using Batch = control::ToolDeployment;
    deployBatch(operation == "apply" ? Batch::APPLY : Batch::UPSERT, storage, objectConfig, timer, options,
        trials, loadKey(arguments.keyFile)).wait(io.waitScope);
  } else KJ_FAIL_REQUIRE("unknown deployment operation", operation.c_str());
  return 0;
}
}  // namespace coworkerd
