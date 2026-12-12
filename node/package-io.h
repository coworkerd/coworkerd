#pragma once

#include "event-loop.h"
#include "loop-mailbox.h"

#include <kj/async-io.h>
#include <thread>

namespace coworkerd {

// The package backend owns its cache, network client and promises on one
// thread. The sender can drop its result without waiting for a disk operation
// or cancelling a manifest load shared with other callers.
template <typename Backend>
class PackageIo final {
  struct Owner final: kj::TaskSet::ErrorHandler {
    explicit Owner(Backend& backend): backend(backend), tasks(*this) {}
    void taskFailed(kj::Exception&& error) override { KJ_LOG(ERROR, "package I/O task failed", error); }
    Backend& backend;
    kj::TaskSet tasks;
  };
  using Mailbox = LoopMailbox<Owner>;

  template <typename T, typename Function>
  struct Request final: Mailbox::Entry {
    Request(Function function, kj::Own<kj::CrossThreadPromiseFulfiller<T>> answer)
        : function(std::move(function)), answer(kj::mv(answer)) {}

    void deliver(LoopEnd<Owner>& end, kj::Own<typename Mailbox::Entry>& self) override {
      if (!answer->isWaiting()) return;
      end.side.tasks.add(kj::evalNow([&] { return function(end.side.backend); }).then(
          [this](T result) { answer->fulfill(kj::mv(result)); },
          [this](kj::Exception&& error) { answer->reject(kj::mv(error)); }).attach(kj::mv(self)));
    }

    Function function;
    kj::Own<kj::CrossThreadPromiseFulfiller<T>> answer;
  };

  template <typename Function>
  struct Update final: Mailbox::Entry {
    explicit Update(Function function): function(std::move(function)) {}
    void deliver(LoopEnd<Owner>& end, kj::Own<typename Mailbox::Entry>&) override { function(end.side.backend); }
    Function function;
  };

public:
  template <typename Factory>
  explicit PackageIo(Factory makeBackend)
      : thread([this, makeBackend = std::move(makeBackend)]() {
          try {
            auto io = kj::setupAsyncIo();
            configureNodeEventLoop(io.waitScope);
            auto backend = makeBackend(*io.provider);
            Owner owner(backend);
            LoopEnd<Owner> receiver(owner, mailbox, io.provider->getTimer(), owner);
            receiver.closed().wait(io.waitScope);
          } catch (const kj::Exception& error) {
            KJ_LOG(ERROR, "package I/O owner stopped", error);
          } catch (const std::exception& error) {
            KJ_LOG(ERROR, "package I/O owner stopped", error.what());
          }
          mailbox->close();
        }) {}

  ~PackageIo() {
    mailbox->close();
    thread.join();
  }

  template <typename T, typename Function>
  kj::Promise<T> request(Function function) {
    auto answer = kj::newPromiseAndCrossThreadFulfiller<T>();
    mailbox->post(kj::heap<Request<T, Function>>(std::move(function), kj::mv(answer.fulfiller)));
    return kj::mv(answer.promise);
  }

  template <typename Function>
  void update(Function function) {
    mailbox->post(kj::heap<Update<Function>>(std::move(function)));
  }

private:
  const std::shared_ptr<Mailbox> mailbox = std::make_shared<Mailbox>();
  std::thread thread;
};

} // namespace coworkerd
