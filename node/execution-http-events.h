#pragma once

#include <kj/debug.h>
#include <algorithm>
#include <array>
#include <functional>

namespace coworkerd {

// These callbacks belong to one event loop. Transport callbacks publish owned
// values; the separate CONTROL callbacks consume them and hold admission there.
struct ExecutionHttpCallbacks {
  std::function<void()> responseStarted;
  std::function<void()> requestFinished;
  std::function<void(uint, kj::StringPtr)> outcome;
  bool durable = false;
};

// HTTP transport release is NOT invocation-budget release or waitUntil end.
// Keep response/finish ordering even when CONTROL consumes one coalesced update:
// a generated error response after cancellation must not change the earlier
// decision that the HTTP attempt finished without a response.
struct ExecutionHttpEvents {
  bool responseStarted = false, requestFinished = false, finishBeforeResponse = false;
  uint16_t status = 0;
  static constexpr size_t CODE_BYTES = 96;
  std::array<char, CODE_BYTES> code{};
  uint16_t codeSize = 0;

  bool start() {
    if (responseStarted) return false;
    responseStarted = true;
    return true;
  }
  bool finish() {
    if (requestFinished) return false;
    requestFinished = true;
    finishBeforeResponse = !responseStarted;
    return true;
  }
  bool report(uint value, kj::StringPtr platformCode) {
    // Only platform codes enter this record, never an application's error text.
    if (value == 0 || status != 0) return false;
    KJ_REQUIRE(value >= 100 && value <= 599 && platformCode.size() < code.size(),
        "invalid HTTP execution outcome");
    std::copy(platformCode.begin(), platformCode.end(), code.begin());
    codeSize = platformCode.size();
    status = value;
    return true;
  }
  kj::StringPtr platformCode() const { return kj::StringPtr(code.data(), codeSize); }

  void apply(const ExecutionHttpEvents& previous, const ExecutionHttpCallbacks& callbacks) const {
    auto start = [&] {
      if (responseStarted && !previous.responseStarted && callbacks.responseStarted) callbacks.responseStarted();
    };
    auto finish = [&] {
      if (requestFinished && !previous.requestFinished && callbacks.requestFinished) callbacks.requestFinished();
    };
    if (finishBeforeResponse) { finish(); start(); }
    else { start(); finish(); }
    if (status != 0 && previous.status == 0 && callbacks.outcome) callbacks.outcome(status, platformCode());
  }
};

}  // namespace coworkerd
