#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/server-core.h"

#include "catalog/gateway-ingress.h"
#include "catalog/trial-input.h"
#include "catalog/worker-loads.h"
#include "trial-verdict.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "deployment.h"
#include "process-pool.h"
#include "json.h"
#include "tenancy.h"
#include "catalog/availability.h"
#include "catalog/runtime-consumers.h"
#include "catalog/worker-source.h"
#include "state/activation-trial.h"
#include "state/manifest.h"

#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/array.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/string.h>
#include <kj/time.h>
#include <kj/timer.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace {

// ---------------------------------------------------------------------------
// Trial load: POST /__coworkerd/trial-load, served on the HTTP listener
// and on the peer listener (a member's advertised address). Both listeners
// use one authenticated service on CONTROL. A file deployment's JSON names a
// published version, {"workerId","versionId","definitionHash"}, with optional
// "contentHash" (lets the definition be fetched from the object store),
// "revision" (the file deployment revision this Server's view must reach
// first), "timeoutMs" (whole trial, default 5000) and "routed"
// (the Worker has routes, so its default export must serve fetch), and "limits"
// (the prospective CPU/memory budget; absent fields select node defaults). The answer
// is 200 with a verdict, 400 for a malformed request.
//
// A bucket deployment uses application/x-ndjson. Line one carries workerId,
// contentHash, revision (the base) and timeoutMs in at most 8192 bytes
// including LF. The rest is the exact proposed manifest at base + 1 with
// the base computation id, up to one manifest read budget. Excess is 413.
// The node derives routes, limits and version pins from this private view.
// The two slots cover concurrent writers from body read through dispatch.
// Further attempts get 503 without buffering a third view.
//
// Verdict categories: MISSING_MODULE, SYNTAX_ERROR, TOP_LEVEL_THROW,
// TOP_LEVEL_AWAIT (a top-level await that never settles: workerd refuses it
// at once), ENTRYPOINT_MISSING, COMPATIBILITY_FLAG (a node:* module the
// version's flags do not provide), UNSUPPORTED_NODE_MODULE (Node compatibility is on but
// the module is unavailable with these settings), INVALID_MODULE (Wasm or data that cannot be
// compiled or decoded), LIMIT_EXCEEDED (CPU or memory, while loading),
// TIMEOUT (while loading), LOAD_FAILED (anything else, e.g. the process died
// without a culprit), and UNAVAILABLE (this Server could not try: no
// definition, secrets or code in time, no process, another definition).
// Messages are cleaned: no absolute path, no value of the version's secrets
// or variables, no JSON input, at most 400 bytes.

struct TrialRequest {
  std::string workerId, versionId, definitionHash, contentHash;
  uint64_t revision = 0;
  uint32_t timeoutMs = 5000;
  bool routed = false;
  // File-backed trials carry explicit limits. Catalog trials derive them
  // from the private edit and its selected binding closure.
  std::optional<coworkerd::WorkerLimits> limits;
  std::optional<coworkerd::state::Manifest> edit;
};

class TrialService final {
public:
  static constexpr const char* PATH = "/__coworkerd/trial-load";
  TrialService(ServerCore& server, kj::Timer& timer, capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers)
      : server(server), timer(timer), factory(factory), headers(headers) {}

  static constexpr uint64_t BODY_LIMIT = 8192;
  kj::Promise<void> serve(kj::HttpMethod method, const kj::HttpHeaders& requestHeaders,
      kj::AsyncInputStream& body, kj::HttpService::Response& response) {
    if (method != kj::HttpMethod::POST) {
      co_return co_await send(response, 405, "Method Not Allowed", "{\"error\":\"trial-load requires POST\"}");
    }
    if (auto* catalog = server.catalogIngress()) {
      using namespace coworkerd::catalog;
      auto type = requestHeaders.get(kj::HttpHeaderId::CONTENT_TYPE);
      if (type == kj::none || KJ_ASSERT_NONNULL(type) != coworkerd::state::ActivationTrial::MEDIA_TYPE)
        co_return co_await invalidTrial(response);
      if (pending >= MAX_TRIALS) {
        co_return co_await send(response, 503, "Service Unavailable", "{\"error\":\"trial capacity reached\"}");
      }
      std::optional<std::string> answer;
      {
        ++pending;
        KJ_DEFER(--pending);
        TrialInput input = TrialInputError::INVALID;
        try {
          input = co_await timer.timeoutAfter(60 * kj::SECONDS, readTrial(body, catalog->manifestReadBudget()));
        } catch (const kj::Exception&) {}
        if (auto error = std::get_if<TrialInputError>(&input)) {
          if (*error == TrialInputError::TOO_LARGE)
            co_return co_await send(response, 413, "Payload Too Large", "{\"error\":\"trial record too large\"}");
          co_return co_await invalidTrial(response);
        }
        auto& trial = std::get<coworkerd::state::ActivationTrial>(input);
        auto& pin = trial.target;
        TrialRequest request{std::move(pin.workerId), std::move(pin.versionId), std::move(pin.definitionHash),
            std::move(pin.contentHash), trial.edit.revision, trial.timeoutMs, trial.routed, {}, std::move(trial.edit)};
        answer = co_await run(std::move(request));
      }
      if (!answer) co_return co_await invalidTrial(response);
      co_return co_await send(response, 200, "OK", std::move(*answer));
    }
    // At most BODY_LIMIT bytes (read with one more: KJ's limit fails once it is reached).
    kj::Maybe<kj::String> read;
    try { read = co_await body.readAllText(BODY_LIMIT + 1); } catch (const kj::Exception&) {}
    if (read == kj::none || KJ_ASSERT_NONNULL(read).size() > BODY_LIMIT) {
      co_return co_await send(response, 413, "Payload Too Large",
          "{\"error\":\"invalid trial request\",\"reason\":\"a trial request is at most 8192 bytes\"}");
    }
    auto text = kj::mv(KJ_ASSERT_NONNULL(read));
    TrialRequest request;
    std::string invalid;
    try { request = parse(text); }
    catch (const kj::Exception& error) { invalid = error.getDescription().cStr(); }
    if (!invalid.empty()) {
      co_return co_await send(response, 400, "Bad Request",
          "{\"error\":\"invalid trial request\",\"reason\":\"" + jsonEscape(invalid) + "\"}");
    }
    auto answer = co_await run(std::move(request));
    co_return co_await send(response, 200, "OK", std::move(answer.value()));
  }

private:
  ServerCore& server;
  kj::Timer& timer;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headers;
  static constexpr unsigned MAX_TRIALS = 2;
  unsigned pending = 0;

  kj::Promise<void> invalidTrial(kj::HttpService::Response& response) {
    return send(response, 400, "Bad Request", "{\"error\":\"invalid trial request\"}");
  }

  static TrialRequest parse(kj::StringPtr text) {
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(text.asArray(), json);
    KJ_REQUIRE(json.isObject(), "the body must be a JSON object");
    TrialRequest request;
    for (auto entry : json.getObject()) {
      const std::string name = entry.getName().cStr();
      auto value = entry.getValue();
      auto string = [&]() { KJ_REQUIRE(value.isString(), "expected a string", name.c_str()); return std::string(value.getString().cStr()); };
      if (name == "workerId") request.workerId = string();
      else if (name == "versionId") request.versionId = string();
      else if (name == "definitionHash") request.definitionHash = string();
      else if (name == "contentHash") request.contentHash = string();
      else if (name == "revision") {
        auto digits = value.isString() ? string() : std::string();
        if (value.isNumber()) digits = std::to_string(static_cast<uint64_t>(value.getNumber()));
        KJ_REQUIRE(!digits.empty() && digits.size() <= 19 &&
            std::all_of(digits.begin(), digits.end(), [](unsigned char c) { return c >= '0' && c <= '9'; }), "invalid revision");
        request.revision = std::stoull(digits);
      } else if (name == "timeoutMs") {
        KJ_REQUIRE(value.isNumber() && value.getNumber() >= 1 && value.getNumber() <= 60000, "timeoutMs must be 1..60000");
        request.timeoutMs = static_cast<uint32_t>(value.getNumber());
      } else if (name == "routed") {
        KJ_REQUIRE(value.isBoolean(), "routed must be a boolean");
        request.routed = value.getBoolean();
      } else if (name == "limits") {
        request.limits = coworkerd::readWorkerLimits(value);
      } else KJ_FAIL_REQUIRE("unknown field", name.c_str());
    }
    KJ_REQUIRE(coworkerd::workerFullName(request.workerId) && safeName(request.versionId), "invalid workerId or versionId");
    KJ_REQUIRE(validSha256(request.definitionHash), "invalid definitionHash");
    KJ_REQUIRE(request.contentHash.empty() || validSha256(request.contentHash), "invalid contentHash");
    return request;
  }

  static int64_t micros(double ms) { return static_cast<int64_t>(std::max(0.0, ms) * 1000); }
  static constexpr double VIEW_WAIT_MS = 1000;

  kj::Promise<std::string> probe(const VersionDefinition& version,
      const std::shared_ptr<coworkerd::ProcessCall>& process, const std::string& invocationId,
      double deadline, const coworkerd::WorkerLimits* limits, std::shared_ptr<const WorkerSource> source) {
    std::optional<WorkerLoads::Probe> load;
    auto opened = [&] {
      try {
        return server.openTrial(version, process, invocationId, deadline, limits, source, load);
      } catch (const ProcessUnavailable& error) {
        // Nothing was sent (the secret dictionary could not take the values): this node's condition, not the code's.
        auto failure = KJ_EXCEPTION(DISCONNECTED, "not sent", error.reason.c_str());
        failure.setDetail(TRIAL_NOT_SENT_DETAIL, kj::heapArray<kj::byte>(0));
        kj::throwFatalException(kj::mv(failure));
      }
    }();
    auto ready = kj::mv(opened.ready);
    auto getHttp = opened.dispatcher.getHttpServiceRequest().send();
    auto service = factory.capnpToKj(getHttp.getHttp());
    auto client = kj::newHttpClient(*service);
    kj::HttpHeaders requestHeaders(headers);
    auto call = client->request(kj::HttpMethod::GET, "http://coworkerd-trial/", requestHeaders, uint64_t(0));
    auto exit = process->onExit().then([]() -> kj::HttpClient::Response { KJ_UNREACHABLE; });
    auto response = co_await timer.timeoutAfter(micros(deadline - monotonicTimeMs()) * kj::MICROSECONDS,
        kj::mv(call.response).exclusiveJoin(kj::mv(exit)));
    auto body = co_await timer.timeoutAfter(micros(deadline - monotonicTimeMs()) * kj::MICROSECONDS,
        response.body->readAllText(65536));
    KJ_REQUIRE(response.statusCode == 200, "the runtime answered the trial with an HTTP error", response.statusCode);
    co_return std::string(body.cStr());
  }


  kj::Promise<std::optional<std::string>> run(TrialRequest request) {
    const auto started = monotonicTimeMs();
    const auto startedAtUnixMs = wallTimeMsForTest();
    const double deadline = started + request.timeoutMs;
    const auto& config = server.placementConfig();
    TrialVerdict verdict;
    auto logPrefix = [&] {
      return coworkerd::catalog::trialLogPrefix(config.serverId, request.workerId, request.versionId);
    };
    std::string proposalLog;
    std::string invocationId, processId, entrypoint = "null", culprit;
    uint64_t generation = 0;
    bool dispatched = false, coldLoad = false, quarantined = false;
    double waitMs = 0, codeMs = 0, probeMs = 0, loadMs = -1;
    std::vector<std::string> secrets, variables;

    std::shared_ptr<const VersionDefinition> version;
    std::shared_ptr<const WorkerSource> source;
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    std::string waiting;
    auto* catalog = server.catalogIngress();
    if (request.edit.has_value() != (catalog != nullptr) || (catalog && request.limits)) {
      waiting = "the matching deployment";
      if (catalog) proposalLog = coworkerd::catalog::TrialDiagnostic{"request-mismatch"}.fields();
    } else if (catalog) {
      waiting = "a verified tenant proposal";
      VersionPin pin{request.workerId, request.versionId, request.contentHash, request.definitionHash};
      auto computation = request.edit->computation;
      coworkerd::catalog::TrialDiagnostic failure;
      try {
        auto prepared = co_await timer.timeoutAfter(micros(deadline - monotonicTimeMs()) * kj::MICROSECONDS,
            catalog->trial(pin, std::move(*request.edit), &failure));
        if (auto error = std::get_if<coworkerd::catalog::Refusal>(&prepared)) {
          proposalLog = failure.fields(error->code);
          if (error->status == 400) {
            std::cout << logPrefix() << R"(,"ok":false,"status":400)" << proposalLog << '}' << std::endl;
            co_return std::nullopt;
          }
        } else {
          auto& result = std::get<coworkerd::catalog::ReceivedWorker>(prepared);
          if (!result.placement || !result.source) failure.kind = "incomplete";
          else if (result.source->bound().pin != pin) failure.kind = "version-mismatch";
          else if (result.source->tenant()->manifest.revision != request.revision) failure.kind = "revision-mismatch";
          else if (result.source->tenant()->manifest.computation != computation) failure.kind = "computation-mismatch";
          else if (monotonicTimeMs() >= deadline) failure.kind = "deadline";
          else {
            placement = std::move(result.placement);
            source = std::move(result.source);
            version = std::shared_ptr<const VersionDefinition>(source, &source->version());
            waiting.clear();
          }
        }
      } catch (const kj::Exception& error) {
        failure = coworkerd::catalog::TrialDiagnostic::timedTrialException(error);
      } catch (const std::exception&) {
        failure.kind = "exception";
      }
      if (!waiting.empty() && proposalLog.empty()) proposalLog = failure.fields();
    } else {
      // The definition by its hash: this Server's index, else (with the
      // content hash) the object store, where it is published before its
      // key; else wait for this Server's view to apply the key. A version
      // with secrets also waits for the view to reach the revision the tool
      // read (the values it validated reach the runtime with the definition);
      // a version without needs nothing else from the view. A revision this
      // Server has not applied yet makes it read the desired state at once
      // rather than at its next poll -- also when the definition is not found:
      // a view behind the tool's may still name the label with another
      // definition (a tenant deleted and created again since this Server's last
      // poll), which refuses the fetch until the view forgets it, so the fetch
      // is tried again after that read. Normally all of this takes
      // milliseconds; a Server cut off from the object store gives up after
      // VIEW_WAIT_MS, so that the tool soon tries another.
      const double viewDeadline = std::min(deadline, started + VIEW_WAIT_MS);
      bool fetched = false, refreshed = false;
      while (true) {
        version = server.definitionByHash(request.definitionHash);
        if (!version && !request.contentHash.empty() && !fetched) {
          fetched = true;
          std::string reason;
          version = co_await server.resolveVersion({request.workerId, request.versionId, request.contentHash,
              request.definitionHash}, viewDeadline, reason);
        }
        waiting = !version ? "the definition" :
            !version->secrets.empty() && server.deploymentRevision() < request.revision
                ? "deployment revision " + std::to_string(request.revision) + " (the version's secrets)" :
            !server.missingSecrets(*version).empty() ? "the values of the version's secrets" : "";
        if (waiting.empty() || monotonicTimeMs() >= viewDeadline) break;
        if (!refreshed && (version || server.deploymentRevision() < request.revision)) {
          refreshed = true;
          if (!version) fetched = false;
          co_await server.refreshDesiredState().exclusiveJoin(timer.afterDelay(
              static_cast<int64_t>(std::max(0.0, viewDeadline - monotonicTimeMs()) * 1000) * kj::MICROSECONDS));
          continue;
        }
        co_await timer.afterDelay(5 * kj::MILLISECONDS);
      }
    }
    waitMs = monotonicTimeMs() - started;
    // Not getting as far as loading is this Server's condition, not a
    // verdict on the code: UNAVAILABLE, and the tool tries another member.
    if (!waiting.empty()) {
      verdict = {"UNAVAILABLE", "", catalog ? "cannot verify the tenant proposal before loading" :
          "timed out before loading: this Server does not have " + waiting};
    } else if (version->workerId != request.workerId || version->versionId != request.versionId) {
      if (catalog) proposalLog = coworkerd::catalog::TrialDiagnostic{"version-mismatch"}.fields();
      verdict = {"UNAVAILABLE", "", "the definition hash names another Worker version"};
    } else if (!version->hasCode()) {
      verdict.message = "nothing to load: the version serves static assets only";
    } else {
      std::tie(secrets, variables) = server.trialRedactions(*version, source.get());
      const auto codeStarted = monotonicTimeMs();
      std::string unavailable;
      if (!source) unavailable = co_await server.ensureCode(*version, deadline);
      codeMs = monotonicTimeMs() - codeStarted;
      // A trial carries the version's secrets as a call does: they must fit in this node's secret dictionary.
      const auto secretsRefused = unavailable.empty() ? server.admitSecrets(*version, false, source.get()) : std::nullopt;
      std::shared_ptr<coworkerd::ProcessCall> process;
      if (unavailable.empty() && !secretsRefused && (!placement || catalog->trialCurrent(*placement))) {
        process = server.trialProcess(version->workerId, source.get());
        if (!process && placement) {
          auto startedWait = monotonicTimeMs();
          if (co_await server.waitForTrial(*source, *placement, deadline) &&
              monotonicTimeMs() < deadline && catalog->trialCurrent(*placement)) {
            process = server.trialProcess(version->workerId, source.get());
          }
          waitMs += monotonicTimeMs() - startedWait;
        }
      }
      if (!unavailable.empty()) {
        verdict = {"UNAVAILABLE", "", monotonicTimeMs() >= deadline ? "timed out before loading: fetching the code" : unavailable};
      } else if (secretsRefused) {
        verdict = {"UNAVAILABLE", "", *secretsRefused};
      } else if (!process) {
        verdict = {"UNAVAILABLE", "", server.trialsQuarantined() ? "no ready quarantine process" : "no ready workerd process"};
      } else {
        invocationId = server.nextTrialInvocationId();
        processId = process->processId;
        generation = process->generation;
        dispatched = true;
        const auto probeStarted = monotonicTimeMs();
        auto applied = source ? source->bound().limits :
            request.limits.value_or(server.effectiveLimits(request.workerId));
        if (!applied.cpuMs) applied.cpuMs = server.cpuLimitMs();
        if (!applied.memoryMiB) applied.memoryMiB = server.memoryLimitMiB();
        applied.cpuMs = std::min(applied.cpuMs, 300000u);
        std::string report, failure, notSent;
        bool timedOut = false;
        try {
          report = co_await probe(*version, process, invocationId, deadline,
              request.limits ? &*request.limits : nullptr, source);
        } catch (const kj::Exception& error) {
          if (error.getDetail(TRIAL_NOT_SENT_DETAIL) != kj::none) notSent = "this node's secret dictionary cannot take the version's secret values now";
          else failure = error.getDescription().cStr();
          timedOut = monotonicTimeMs() >= deadline;
        }
        bool exited = false;
        if (!failure.empty() && !timedOut) {
          // The connection to workerd failed: let the pool observe the exit
          // (it reads the culprit then), bounded.
          std::string ended;
          try { co_await timer.timeoutAfter(1000 * kj::MILLISECONDS, process->onExit()); }
          catch (const kj::Exception& error) { ended = error.getDescription().cStr(); }
          exited = ended.find("exited") != std::string::npos;
          if (exited) culprit = server.culpritOf(invocationId);
        }
        // The probe ends here, whatever happened: its process call is released,
        // and on a timeout the request into workerd is cancelled.
        const bool cpuExceeded = process->cpuLimitExceeded(), memoryExceeded = process->memoryLimitExceeded();
        process->finish();
        probeMs = monotonicTimeMs() - probeStarted;
        if (!notSent.empty()) {
          dispatched = false;
          verdict = {"UNAVAILABLE", "", notSent};
        } else if (timedOut) {
          verdict = {"TIMEOUT", "", "timed out while loading (" + std::to_string(request.timeoutMs) + " ms); the probe was cancelled"};
        } else if (culprit == "fatal") {
          quarantined = server.quarantined(version->workerId);
          verdict = {"LOAD_FAILED", "fatal", "the workerd process ended with a V8 fatal error attributed to this trial"};
        } else if (!culprit.empty()) {
          quarantined = server.quarantined(version->workerId);
          verdict = {"LIMIT_EXCEEDED", culprit, culprit == "memory"
              ? "memory limit exceeded while loading: the workerd process died of a fatal out-of-memory and this version was its culprit"
              : "CPU limit exceeded while loading: the workerd process was killed and this version was its culprit"};
        } else if (!failure.empty()) {
          verdict = {"LOAD_FAILED", "", exited ? "the workerd process exited during the trial (no culprit recorded)"
              : "the trial could not reach the runtime: " + failure};
        } else {
          capnp::MallocMessageBuilder message;
          auto json = message.initRoot<capnp::JsonValue>();
          capnp::JsonCodec().decodeRaw(kj::arrayPtr(report.data(), report.size()), json);
          using coworkerd::json::field;
          auto flag = [&](const char* name) { auto value = field(json, name); return value.isBoolean() && value.getBoolean(); };
          auto string = [&](const char* name) { auto value = field(json, name); return value.isString() ? std::string(value.getString().cStr()) : std::string(); };
          coldLoad = flag("coldLoad");
          if (auto value = field(json, "loadMs"); value.isNumber()) loadMs = value.getNumber();
          if (!verdict.category.empty()) {
            // The durable half could not be admitted; retain the retryable verdict.
          } else if (flag("ok")) {
            const auto kind = string("defaultKind");
            std::vector<std::string> named;
            if (auto list = field(json, "namedEntrypoints"); list.isArray())
              for (auto item : list.getArray()) if (item.isString()) named.push_back(item.getString().cStr());
            std::ostringstream out;
            out << "{\"hasDefault\":" << (flag("hasDefault") ? "true" : "false") << ",\"defaultKind\":"
                << (kind.empty() ? "null" : "\"" + jsonEscape(kind) + "\"") << ",\"namedEntrypoints\":[";
            for (size_t i = 0; i < named.size(); ++i) out << (i ? "," : "") << "\"" << jsonEscape(named[i]) << "\"";
            out << "]}";
            entrypoint = out.str();
            std::string names;
            for (const auto& name : named) names += (names.empty() ? "" : ", ") + name;
            const bool usableDefault = kind == "class" || kind == "object" ||
                (flag("nativeHttpValidated") && flag("hasDefault") && flag("entrypointUsable"));
            if (usableDefault) verdict.message = "the default export serves fetch (" + kind + ")";
            else if (flag("hasDefault")) verdict = {"ENTRYPOINT_MISSING", "", "the default export has no fetch handler"};
            else if (request.routed) verdict = {"ENTRYPOINT_MISSING", "", "there is no default export, and the Worker has routes"};
            else if (!named.empty()) verdict.message = "no default export; named entrypoints serve fetch: " + names;
            else verdict = {"ENTRYPOINT_MISSING", "", "there is no default export and no other entrypoint that serves fetch"};
            // Every Durable Object class the version declares is an exported class that extends DurableObject or has fetch.
            if (auto classes = field(json, "durableObjectClasses"); verdict.category.empty() && classes.isArray()) {
              for (auto entry : classes.getArray()) {
                auto usable = field(entry, "usable"), name = field(entry, "name"), why = field(entry, "reason");
                if (usable.isBoolean() && usable.getBoolean()) continue;
                verdict = {"ENTRYPOINT_MISSING", "", "the Durable Object class " + std::string(name.isString() ? name.getString().cStr() : "?") +
                    " " + (why.isString() ? why.getString().cStr() : "cannot be used")};
                break;
              }
            }
            // A rejected class must not warm the check for the next call.
            if (usableDefault && verdict.category.empty()) {
              server.confirmLoaded(*process, server.loadRevision(*version, source.get()), "");
            }
          } else if (flag("capacityRejected")) {
            dispatched = false;
            verdict = {"UNAVAILABLE", "", "native process admission budget is full; nothing executed"};
          } else {
            verdict = classifyTrialFailure(string("stage"), string("name"), string("message"), cpuExceeded, memoryExceeded,
                    applied.cpuMs, applied.memoryMiB, coworkerd::nodeCompatibilityEnabled(version->compatibilityDate, version->compatibilityFlags));
          }
        }
      }
    }
    verdict.message = trialClean(verdict.message, secrets, variables);
    const auto elapsedMs = monotonicTimeMs() - started;
    const bool ok = verdict.category.empty();
    auto quoted = [](const std::string& value) { return value.empty() ? std::string("null") : "\"" + jsonEscape(value) + "\""; };
    std::ostringstream out;
    out << std::setprecision(6) << "{\"nodeId\":\"" << jsonEscape(config.serverId) << "\",\"workerId\":\"" << request.workerId
        << "\",\"versionId\":\"" << request.versionId << "\",\"definitionHash\":\"" << request.definitionHash
        << "\",\"ok\":" << (ok ? "true" : "false") << ",\"category\":" << quoted(verdict.category)
        << ",\"limit\":" << quoted(verdict.limit) << ",\"message\":" << quoted(verdict.message)
        << ",\"culprit\":" << (culprit.empty() ? "null" : "\"confirmed\"") << ",\"quarantined\":" << (quarantined ? "true" : "false")
        << ",\"dispatched\":" << (dispatched ? "true" : "false") << ",\"invocationId\":" << quoted(invocationId)
        << ",\"processId\":" << quoted(processId) << ",\"processGeneration\":" << (dispatched ? std::to_string(generation) : "null")
        << ",\"coldLoad\":" << (dispatched && verdict.category != "TIMEOUT" ? (coldLoad ? "true" : "false") : "null")
        << ",\"entrypoint\":" << entrypoint << ",\"routed\":" << (request.routed ? "true" : "false")
        << ",\"timeoutMs\":" << request.timeoutMs << ",\"elapsedMs\":" << elapsedMs << ",\"waitMs\":" << waitMs
        << ",\"codeMs\":" << codeMs << ",\"probeMs\":" << probeMs << ",\"loadMs\":" << (loadMs < 0 ? std::string("null") : std::to_string(loadMs))
        << ",\"requestedRevision\":\"" << request.revision << "\",\"viewRevision\":"
        << (catalog && !source ? "null" : quoted(std::to_string(catalog ? request.revision : server.deploymentRevision())))
        << ",\"startedAtUnixMs\":" << startedAtUnixMs << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << '}';
    auto answer = out.str();
    server.recordTrial(verdict.category, dispatched, coldLoad, answer);
    // The log line names the category and the message's length, never the message.
    std::cout << logPrefix() << R"(,"definitionHash":")" << request.definitionHash << "\",\"ok\":" << (ok ? "true" : "false")
              << ",\"category\":" << quoted(verdict.category) << ",\"limit\":" << quoted(verdict.limit)
              << proposalLog << ",\"messageBytes\":" << verdict.message.size() << ",\"dispatched\":" << (dispatched ? "true" : "false")
              << ",\"invocationId\":" << quoted(invocationId) << ",\"processId\":" << quoted(processId)
              << ",\"coldLoad\":" << (coldLoad ? "true" : "false") << ",\"elapsedMs\":" << elapsedMs
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << '}' << std::endl;
    co_return answer;
  }

  kj::Promise<void> send(kj::HttpService::Response& response, uint status, kj::StringPtr statusText, std::string text) {
    kj::HttpHeaders responseHeaders(headers);
    responseHeaders.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto body = response.send(status, statusText, responseHeaders, text.size());
    co_await body->write(kj::arrayPtr(reinterpret_cast<const kj::byte*>(text.data()), text.size()));
  }
};

}  // namespace
