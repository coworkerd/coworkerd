#pragma once

#include "support.h"
#include "log-cleaning.h"
#include "invocation-contract.h"
#include <sstream>

namespace coworkerd {

struct InvocationRejection {
  uint status = 503;
  std::string code;
  std::string reason;
  uint32_t inFlight = 0;
  uint32_t limit = 0;
  uint32_t avoidMs = 0;
  std::string category;  // LOAD_FAILED: package-unavailable, evaluation, limit, secret-missing
  bool notExecuted = false, retryable = false;

  std::string json() const { return jsonWithReason(cleanReason(reason)); }

  // The control owner cleans dynamic reasons; loop-local refusals use fixed literals.
  std::string jsonWithReason(const std::string& cleanedReason) const {
    std::ostringstream out;
    out << "{\"code\":\"" << jsonEscape(code) << "\",\"reason\":\"" << jsonEscape(cleanedReason)
        << "\",\"inFlight\":" << inFlight
        << ",\"limit\":" << limit << ",\"avoidMs\":" << avoidMs << ",\"status\":" << status;
    if (!category.empty()) out << ",\"category\":\"" << jsonEscape(category) << "\"";
    if (code == "LOAD_FAILED" && status == 409 && category == "limit")
      out << ",\"dispatched\":false,\"retryable\":false";
    else if (notExecuted) out << ",\"dispatched\":false,\"retryable\":" << (retryable ? "true" : "false");
    out << "}";
    return out.str();
  }
};

inline InvocationRejection durablePreparationRefusal(bool completionMemory, bool secretDictionary,
    const std::string& reason, const std::string& process) {
  if (completionMemory) {
    InvocationRejection result{503, "OVERLOADED", "node completion memory"};
    result.notExecuted = result.retryable = true;
    return result;
  }
  return {503, durableNotSentCode(secretDictionary), !reason.empty() ? reason :
      "the durable process of this object (" + process + ") is not ready"};
}

inline std::string invocationRefusalBody(const InvocationRejection& refusal, double deadline,
    const std::string& cleanedReason, bool d1Error = false) {
  auto body = refusal.jsonWithReason(cleanedReason);
  body.pop_back();
  // Native D1 carries the error text into the exception's message and cause.
  const auto error = d1Error ? refusal.code + ": " + cleanedReason :
      refusal.code == "NOT_SUPPORTED" ? "operation is not supported" :
      (refusal.code == "CPU_LIMIT_EXCEEDED" || refusal.code == "MEMORY_LIMIT_EXCEEDED") ? cleanedReason :
      (refusal.code == "RESULT_UNCERTAIN" || refusal.code == "PROCESS_MEMORY_PRESSURE") ?
          "execution result uncertain" : "execution rejected before start";
  body += ",\"error\":\"" + jsonEscape(error) + "\",\"observedAtUnixMs\":" +
      std::to_string(wallTimeMsForTest()) + ",\"expiresAtMonotonicMs\":" + std::to_string(deadline) + "}";
  return body;
}

}  // namespace coworkerd
