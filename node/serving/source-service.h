#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/server-core.h"

#include "asset-layer.h"
#include "tenant-line.h"
#include "process-pool.h"
#include "async-log.h"
#include "json.h"
#include "tenancy.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/string.h>
#include <kj/time.h>
#include <kj/timer.h>

#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace {

class SourceService final: public kj::HttpService, public kj::HttpServerCallbacks {
public:
  SourceService(ServerCore& server, kj::LowLevelAsyncIoProvider& provider, kj::Timer& timer, const kj::HttpHeaderTable& headerTable)
      : server(server), provider(provider), timer(timer), headerTable(headerTable) {}

  // Cold reloads can coincide with HTTP idle expiry. KJ owns the Connection header;
  // use its callback to close source connections after each complete response.
  bool shouldClose() override { return true; }

  kj::Promise<void> request(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders&,
      kj::AsyncInputStream& body,
      Response& response) override {
    return serve(method, url, body, response).catch_([this, &response](kj::Exception&& error) {
      std::cerr << "[server] source request failed: "
                << cleanReason(error.getDescription().cStr()) << std::endl;
      return response.sendError(404, "Coworkerd source not found", headerTable);
    });
  }

  std::string logJson() const {
    return "{\"posts\":" + std::to_string(logPosts) + ",\"lines\":" + std::to_string(logLines) + ",\"cutLines\":" +
        std::to_string(logCutLines) + ",\"refusedPosts\":" + std::to_string(logRefusedPosts) + ",\"eventsOverBudget\":" +
        std::to_string(server.logEventsOverBudgetCount()) + "}";
  }

private:
  // The threaded kernel sends console lines with their Worker and invocation identity.
  static constexpr size_t MAX_LOG_POST_BYTES = 16 * 1024 * 1024, MAX_LOG_APPEND_BYTES = 2 * 1024 * 1024;
  static constexpr const char* LOG_EVENT_EXCEEDED = "Log size limit exceeded: more than 256 KB of lines in one event (a request, "
      "a request to a Durable Object, or a message of a WebSocket connection); the event's later lines are not kept";
  kj::Promise<void> log(kj::StringPtr url, kj::AsyncInputStream& body, Response& response) {
    const auto processId = queryParameter(url, "processId", true, "/v1/log");
    auto text = co_await body.readAllText(MAX_LOG_POST_BYTES);
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.cStr(), text.size()), json);
    const auto workerId = coworkerd::json::text(json, "workerId"), versionId = coworkerd::json::text(json, "versionId");
    const auto invocationField = coworkerd::json::field(json, "invocationId");
    const std::string invocationId = invocationField.isString() ? invocationField.getString().cStr() : "";
    if (!coworkerd::workerFullName(workerId) || !safeName(versionId) || versionId.size() > 255 ||
        !(invocationId.empty() || (safeName(invocationId) && invocationId.size() <= 255))) {
      ++logRefusedPosts;
      KJ_FAIL_REQUIRE("a log post names an invalid Worker, version or invocation");
    }
    auto entries = coworkerd::json::field(json, "lines");
    KJ_REQUIRE(entries.isArray(), "a log post holds {workerId, versionId, invocationId, lines}");
    if (!invocationId.empty()) server.observeSocketLogEvents(invocationId);
    std::string lines;
    uint64_t kept = 0, cut = 0;
    ServerCore::LogBudget own;
    // messageBytes: the full size of a message its server already cut (the drainer marks the line truncated).
    auto append = [&](const std::string& name, std::string_view text, uint64_t messageBytes = 0) {
      auto line = coworkerd::tenantLineText(workerId, versionId, name, jsonEscape(std::string(text)),
          messageBytes > text.size() ? messageBytes : 0);
      if (lines.size() + line.size() > MAX_LOG_APPEND_BYTES) { ++cut; return; }
      lines += line;
      ++kept;
    };
    for (auto entry : entries.getArray()) {
      auto level = coworkerd::json::field(entry, "level"), text = coworkerd::json::field(entry, "message");
      if (!level.isString() || !text.isString()) { ++cut; continue; }
      const std::string name(level.getString().cStr());
      if (name != "debug" && name != "info" && name != "log" && name != "warn" && name != "error") { ++cut; continue; }
      const std::string_view value(text.getString().begin(), text.getString().size());
      bool warn = false;
      if (!server.chargeLogLine(invocationId, value.size(), own, warn)) {
        ++cut;
        if (warn) append("warn", LOG_EVENT_EXCEEDED);
        continue;
      }
      const auto sent = coworkerd::json::field(entry, "messageBytes");
      append(name, value, sent.isNumber() && sent.getNumber() > 0 ? uint64_t(sent.getNumber()) : 0);
    }
    ++logPosts;
    logLines += kept;
    logCutLines += cut;
    std::string answer = "{\"ok\":true,\"accepted\":0}";
    if (kept) answer = co_await timer.timeoutAfter(2 * kj::SECONDS, coworkerd::WorkerdOutput::appendTenantLines(provider, processId, lines));
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto stream = response.send(200, "OK", headers, answer.size());
    co_await stream->write(kj::arrayPtr(answer.data(), answer.size()).asBytes());
  }

  kj::Promise<void> serve(
      kj::HttpMethod method,
      kj::StringPtr url,
      kj::AsyncInputStream& body,
      Response& response) {
    if (method == kj::HttpMethod::POST && coworkerd::requestPath(url) == "/v1/log") co_return co_await log(url, body, response);
    if (method == kj::HttpMethod::POST && coworkerd::requestPath(url) == "/v1/dispatch-state") {
      std::optional<std::string> refused;
      try {
        auto text = co_await body.readAllText(4096);
        capnp::MallocMessageBuilder message;
        auto json = message.initRoot<capnp::JsonValue>();
        capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.cStr(), text.size()), json);
        refused = server.confirmCapacityRejection(coworkerd::json::text(json, "invocationId"),
            coworkerd::json::text(json, "receipt"), coworkerd::json::text(json, "state"), coworkerd::json::text(json, "reason"),
            coworkerd::json::field(json, "stage").isString() ? coworkerd::json::text(json, "stage") : "",
            coworkerd::json::field(json, "codeStage").isString() ? coworkerd::json::text(json, "codeStage") : "");
      } catch (const kj::Exception&) {}
      const std::string text = refused ? "{\"accepted\":true,\"refusal\":" + *refused + "}" : "{\"accepted\":false}";
      kj::HttpHeaders headers(headerTable); headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
      auto output = response.send(refused ? 200 : 409, refused ? "OK" : "Conflict", headers, text.size());
      co_await output->write(kj::arrayPtr(text.data(), text.size()).asBytes());
      co_return;
    }
    KJ_REQUIRE(method == kj::HttpMethod::GET, "source endpoint requires GET");
    auto workerId = queryParameter(url, "workerId");
    auto versionId = queryParameter(url, "versionId");
    auto contentHash = queryParameter(url, "contentHash");
    auto text = co_await server.sourceJson(workerId, versionId, contentHash,
        queryParameter(url, "invocationId", false), queryParameter(url, "processId", false),
        queryParameter(url, "processGeneration", false), queryParameter(url, "definitionHash", false));
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto stream = response.send(200, "OK", headers, text.size());
    co_await stream->write(kj::arrayPtr(
        reinterpret_cast<const kj::byte*>(text.data()), text.size()));
  }

  ServerCore& server;
  kj::LowLevelAsyncIoProvider& provider;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
  uint64_t logPosts = 0, logLines = 0, logCutLines = 0, logRefusedPosts = 0;
};

}  // namespace
