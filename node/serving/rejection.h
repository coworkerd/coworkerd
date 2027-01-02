#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"

#include "invocation-contract.h"
#include "coworkerd.capnp.h"
#include "sql-http-cancellation.h"
#include "process-pool.h"
#include "invocation-rejection.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/string.h>

#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>

namespace {

class LeaseRejectionHttpService final: public kj::HttpService {
public:
  LeaseRejectionHttpService(
      const kj::HttpHeaderTable& headerTable,
      uint status,
      std::string statusText,
      std::string body)
      : headerTable(headerTable),
        status(status),
        statusText(std::move(statusText)),
        body(std::move(body)) {}

  kj::Promise<void> request(
      kj::HttpMethod,
      kj::StringPtr,
      const kj::HttpHeaders&,
      kj::AsyncInputStream&,
      Response& response) override {
    return respond(response);
  }

  kj::Promise<void> respond(Response& response) {
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto output = response.send(status, statusText.c_str(), headers, body.size());
    co_await output->write(kj::arrayPtr(
        reinterpret_cast<const kj::byte*>(body.data()), body.size()));
  }

private:
  const kj::HttpHeaderTable& headerTable;
  uint status;
  std::string statusText;
  std::string body;
};

class LeaseRejectionEventDispatcher final: public rpc::EventDispatcher::Server {
public:
  LeaseRejectionEventDispatcher(
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable,
      uint status,
      std::string statusText,
      std::string body,
      std::string code)
      : factory(factory),
        headerTable(headerTable),
        status(status),
        statusText(std::move(statusText)),
        body(std::move(body)),
        code(std::move(code)) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    auto service = kj::heap<LeaseRejectionHttpService>(
        headerTable, status, statusText, body);
    context.initResults(capnp::MessageSize{4, 1})
        .setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }

  // The same refusal for a method call: our code is the start of the RPC error's message, and the body follows it,
  // so a tenant's `catch` sees the code it would read from a `fetch` through the Binding (docs/guide/errors.md).
  kj::Promise<void> jsRpcSession(JsRpcSessionContext) override {
    // `jsg.` is what workerd passes on to the caller rather than hiding behind "internal error"
    // (src/workerd/jsg/exception.c++, tunneledErrorType): our code is then the start of the message the tenant
    // catches; the exception detail makes it the error's `code` in workerd's JS conversion.
    // The description is built here and set as it is: KJ's macros label every argument that is not a string literal
    // with the expression it came from (`code.c_str() = ...`), and the label would stand between the `jsg.` prefix
    // and the code -- workerd passes a message on only when the description starts with `jsg.` (the same
    // applies to the Durable Object log's refusals).
    const auto message = "jsg.Error: " + code + ": " + body;
    kj::throwFatalException(tagRpcError(kj::Exception(kj::Exception::Type::FAILED,
        __FILE__, __LINE__, kj::heapString(message.c_str())), code.c_str()));
  }

private:
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  uint status;
  std::string statusText;
  std::string body;
  std::string code;
};

bool isQueuedSqlReset(std::string_view code, std::string_view reason) {
  return code == "DO_UNAVAILABLE" && reason.find("durable object reset is") != std::string_view::npos;
}

struct ExecutionFailureResponse {
  uint status;
  std::string code, reason;
};
ExecutionFailureResponse executionFailureResponse(std::string code, const std::string& platform,
    const std::string& detail, bool sql, bool outbound) {
  const bool reset = sql && isQueuedSqlReset(platform, detail);
  if (platform == "NOT_SUPPORTED" || platform == "PROCESS_MEMORY_PRESSURE" ||
      platform == "DO_CODE_UPDATED" || reset || (outbound && platform == "OUTBOUND_UNAVAILABLE") ||
      (sql && platform == "SQL_LIMIT_EXCEEDED")) code = platform;
  if (code.empty()) code = "RESULT_UNCERTAIN";
  auto reason = code == "DO_CODE_UPDATED" ? "Durable Object reset because its code was updated" :
      code == "SQL_LIMIT_EXCEEDED" ? coworkerd::SQL_DEADLINE_REASON :
      reset ? coworkerd::SQL_RESET_REASON : detail;
  return {code == "NOT_SUPPORTED" ? 501u : 503u, std::move(code), std::move(reason)};
}

std::string rejectionJson(
    const std::string& code, const std::string& reason, double expiresAtMonotonicMs) {
  std::ostringstream body;
  coworkerd::exactDeadlinePrecision(body)
       << "{\"error\":\""
       << (code == "CPU_LIMIT_EXCEEDED" ? "CPU limit exceeded during execution" :
           code == "MEMORY_LIMIT_EXCEEDED" ? "Memory limit exceeded during execution" :
           code == "SQL_LIMIT_EXCEEDED" ? coworkerd::SQL_DEADLINE_REASON :
           code == "DO_UNAVAILABLE" && reason == coworkerd::SQL_RESET_REASON ? "DO_UNAVAILABLE: database reset" :
           code == "NOT_SUPPORTED" ? "operation is not supported" :
           (code == "RESULT_UNCERTAIN" || code == "PROCESS_MEMORY_PRESSURE" ||
            code == "DO_CODE_UPDATED") ? "execution result uncertain" :
           "execution rejected before start") << "\","
       << "\"reason\":\"" << jsonEscape(cleanReason(reason)) << "\",\"code\":\""
       << jsonEscape(code) << "\",\"observedAtUnixMs\":"
       << wallTimeMsForTest() << ",\"expiresAtMonotonicMs\":"
       << expiresAtMonotonicMs << "}";
  return body.str();
}

rpc::EventDispatcher::Client makeRejectionDispatcher(
    capnp::HttpOverCapnpFactory& factory,
    const kj::HttpHeaderTable& headerTable,
    uint status,
    std::string statusText,
    std::string code,
    std::string reason,
    double expiresAtMonotonicMs = 0) {
  return rpc::EventDispatcher::Client(kj::heap<LeaseRejectionEventDispatcher>(
      factory, headerTable, status, std::move(statusText),
      rejectionJson(code, reason, expiresAtMonotonicMs), code));
}

rpc::EventDispatcher::Client makeD1BudgetRejection(
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, const char* code,
    const std::string& reason) {
  // D1 clients read the error field. Preserve code and reason for the HTTP response.
  const auto detail = jsonEscape(cleanReason(reason));
  const auto body = "{\"success\":false,\"code\":\"" + std::string(code) + "\",\"reason\":\"" + detail +
      "\",\"error\":\"" + code + ": " + detail + "\"}";
  return rpc::EventDispatcher::Client(kj::heap<LeaseRejectionEventDispatcher>(
      factory, headerTable, 429, "Too Many Requests", body, code));
}

const char* statusText(uint status) {
  switch (status) {
    case 200: return "OK";
    case 400: return "Bad Request";
    case 401: return "Unauthorized";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 409: return "Conflict";
    case 410: return "Gone";
    case 413: return "Payload Too Large";
    case 429: return "Too Many Requests";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 508: return "Loop Detected";
    default: return "Service Unavailable";
  }
}

std::string refusalBody(const InvocationRejection& refusal, double deadline, bool d1Error) {
  return coworkerd::invocationRefusalBody(refusal, deadline, cleanReason(refusal.reason), d1Error);
}

rpc::EventDispatcher::Client rejectedDispatcher(capnp::HttpOverCapnpFactory& factory,
    const kj::HttpHeaderTable& headers, const InvocationRejection& refusal, double deadline, bool d1Error = false) {
  return rpc::EventDispatcher::Client(kj::heap<LeaseRejectionEventDispatcher>(
      factory, headers, refusal.status, statusText(refusal.status), refusalBody(refusal, deadline, d1Error), refusal.code));
}

void writeRejection(rpc::InvocationRejection::Builder refusal, const InvocationRejection& value) {
  refusal.setCode(value.code.c_str()); refusal.setReason(cleanReason(value.reason).c_str());
  refusal.setInFlight(value.inFlight);
  refusal.setLimit(value.limit); refusal.setAvoidMs(value.avoidMs); refusal.setStatus(value.status);
  refusal.setNotExecuted(value.notExecuted); refusal.setRetryable(value.retryable);
  if (!value.category.empty()) refusal.setCategory(value.category.c_str());
}

void writeRefusal(rpc::InvocationOpenResult::Builder result, const InvocationRejection& value) {
  writeRejection(result.initRejected(), value);
}

InvocationRejection readRefusal(rpc::InvocationRejection::Reader value) {
  return {value.getStatus(), value.getCode().cStr(), value.getReason().cStr(),
      value.getInFlight(), value.getLimit(), value.getAvoidMs(), value.getCategory().cStr(), value.getNotExecuted(),
      value.getRetryable()};
}

}  // namespace
