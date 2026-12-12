#pragma once

#include "execution-client-state.h"
#include <kj/compat/http.h>
#include <functional>
#include <memory>
#include <utility>

namespace coworkerd {

// #435 compatibility only: #438 removes this when it moves the socket registry.
// This wraps the already-open native HTTP capability; it cannot allocate a new
// invocation or issue another native Open.
struct BindingUpgradeControl {
  BindingUpgradeControl(std::shared_ptr<const ExecutionClientState> state, std::function<void()> finish)
      : state(std::move(state)), finish(std::move(finish)) {}
  void activate() {
    KJ_REQUIRE(!active && state != nullptr && state->handoffHttpToControl(),
        "Binding HTTP already cancelled or handed off");
    active = true;
  }
  void withdraw() {
    if (!active || std::exchange(withdrawn, true)) return;
    cancel.cancel(KJ_EXCEPTION(DISCONNECTED, "Binding upgrade caller withdrew"));
    finish();
  }
  std::shared_ptr<const ExecutionClientState> state;
  std::function<void()> finish;
  kj::Canceler cancel;
  bool active = false, withdrawn = false, started = false;
};
class BindingUpgradeHttpService final: public kj::HttpService {
public:
  BindingUpgradeHttpService(kj::Own<kj::HttpService> inner, std::shared_ptr<BindingUpgradeControl> control)
      : inner(kj::mv(inner)), control(std::move(control)) {}
  ~BindingUpgradeHttpService() noexcept(false) { control->withdraw(); }
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(method == kj::HttpMethod::GET && headers.isWebSocket() && control->active &&
        !control->withdrawn && !std::exchange(control->started, true), "invalid or repeated Binding upgrade");
    return control->cancel.wrap(inner->request(method, url, headers, body, response));
  }
private:
  kj::Own<kj::HttpService> inner;
  std::shared_ptr<BindingUpgradeControl> control;
};

}  // namespace coworkerd
