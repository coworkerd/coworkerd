#include "loop-mailbox.h"

#include <kj/async-io.h>

#include <iostream>
#include <string>
#include <string_view>
#include <vector>

namespace coworkerd {
namespace {

struct Errors final: kj::TaskSet::ErrorHandler {
  std::vector<std::string> reasons;
  void taskFailed(kj::Exception&& error) override { reasons.push_back(error.getDescription().cStr()); }
};

struct Fixture {
  kj::AsyncIoContext io = kj::setupAsyncIo();
  Errors errors;
  std::shared_ptr<LoopMailbox> there = std::make_shared<LoopMailbox>(io.provider->getTimer(), errors);
  std::shared_ptr<LoopMailbox> here = std::make_shared<LoopMailbox>(io.provider->getTimer(), errors);
};

// Stands for something that is held: it says where it was given back.
struct Held {
  std::vector<std::string>& released;
  std::string name;
  Held(std::vector<std::string>& released, std::string name): released(released), name(std::move(name)) {}
  Held(Held&& other): released(other.released), name(std::exchange(other.name, "")) {}
  ~Held() { if (!name.empty()) released.push_back(name); }
};

void order() {
  Fixture f;
  std::vector<int> seen;
  f.there->send([&]() {
    seen.push_back(1);
    f.there->send([&]() { seen.push_back(4); });
  });
  f.there->send([&]() { seen.push_back(2); });
  f.there->send([&]() -> void { KJ_FAIL_REQUIRE("the entry failed"); });
  f.there->send(mailboxEntry([&]() { seen.push_back(3); }));
  KJ_REQUIRE(seen.empty(), "nothing is delivered in the sender's turn");
  f.io.waitScope.poll();
  KJ_REQUIRE(seen == std::vector<int>({1, 2, 3, 4}), "in the order sent, past one that fails");
  KJ_REQUIRE(f.errors.reasons.size() == 1 && f.errors.reasons[0].find("the entry failed") != std::string::npos);
  f.there->send([&]() { seen.push_back(5); });
  f.io.waitScope.poll();
  KJ_REQUIRE(seen.back() == 5, "an idle mailbox delivers again");
}

// A full mailbox lets the loop's timers and sockets run in between.
void turns() {
  Fixture f;
  uint32_t delivered = 0, atTimer = 0;
  for (uint32_t i = 0; i < LoopMailbox::ENTRIES_PER_TURN * 3; ++i) f.there->send([&]() { ++delivered; });
  f.io.provider->getTimer().afterDelay(0 * kj::MILLISECONDS).then([&]() { atTimer = delivered; }).wait(f.io.waitScope);
  KJ_REQUIRE(atTimer >= 1 && atTimer <= LoopMailbox::ENTRIES_PER_TURN * 2, atTimer);
  f.io.provider->getTimer().afterDelay(10 * kj::MILLISECONDS).wait(f.io.waitScope);
  KJ_REQUIRE(delivered == LoopMailbox::ENTRIES_PER_TURN * 3);
}

void closed() {
  Fixture f;
  std::vector<std::string> released;
  bool ran = false;
  f.there->send([&, held = Held(released, "waiting")]() { ran = true; });
  f.there->close();
  KJ_REQUIRE(released == std::vector<std::string>({"waiting"}), "what waits is dropped with what it holds");
  f.there->send([&, held = Held(released, "late")]() { ran = true; });
  KJ_REQUIRE(released.size() == 2);
  f.io.waitScope.poll();
  KJ_REQUIRE(!ran);
}

void signal() {
  Fixture f;
  uint32_t value = 0, seen = 0, runs = 0;
  MailboxSignal cell(f.there, [&]() { seen = value; ++runs; });
  for (value = 1; value < 5; ++value) cell.raise();
  f.io.waitScope.poll();
  KJ_REQUIRE(runs == 1 && seen == 5, "the waiting entry reads the newest value");
  cell.raise();
  f.io.waitScope.poll();
  KJ_REQUIRE(runs == 2);

  // Raised by its own delivery, it comes once more.
  uint32_t again = 0;
  MailboxSignal repeated(f.there, [&]() { if (++again == 1) repeated.raise(); });
  repeated.raise();
  f.io.waitScope.poll();
  KJ_REQUIRE(again == 2);
}

void value() {
  Fixture f;
  std::vector<std::string> seen;
  MailboxValue<std::string> cell(f.there, [&](std::string&& text) { seen.push_back(kj::mv(text)); });
  cell.set("first");
  f.there->send([&]() { seen.push_back("between"); });
  cell.set("second");
  f.there->send([&]() { seen.push_back("after"); });
  f.io.waitScope.poll();
  KJ_REQUIRE(seen == std::vector<std::string>({"second", "between", "after"}), "what is sent after a value finds it");
  cell.set("third");
  f.io.waitScope.poll();
  KJ_REQUIRE(seen.back() == "third" && seen.size() == 4);
}

void question() {
  Fixture f;
  std::vector<std::string> released;
  auto& wait = f.io.waitScope;

  // An answer at once, one that waits, one without a value, and a failure.
  KJ_REQUIRE(askThrough<int>(f.there, f.here, []() { return 7; }).wait(wait) == 7);
  auto gate = kj::newPromiseAndFulfiller<int>();
  auto waiting = askThrough<int>(f.there, f.here, [promise = kj::mv(gate.promise)]() mutable { return kj::mv(promise); });
  KJ_REQUIRE(!waiting.poll(wait));
  gate.fulfiller->fulfill(8);
  KJ_REQUIRE(waiting.wait(wait) == 8);
  bool asked = false;
  askThrough<void>(f.there, f.here, [&]() -> kj::Promise<void> { asked = true; return kj::READY_NOW; }).wait(wait);
  KJ_REQUIRE(asked);
  auto failed = kj::runCatchingExceptions([&]() {
    askThrough<int>(f.there, f.here, []() -> int { KJ_FAIL_REQUIRE("no answer"); }).wait(wait);
  });
  KJ_REQUIRE(failed != kj::none && f.errors.reasons.empty(), "a failed answer is the asker's, not the mailbox's");

  // An asker that is gone before the question is read: it is asked, in the order it was sent, and stopped right after.
  asked = false;
  {
    auto gone = askThrough<void>(f.there, f.here, [&, held = Held(released, "early")]() -> kj::Promise<void> {
      asked = true;
      return kj::NEVER_DONE;
    });
  }
  wait.poll();
  KJ_REQUIRE(asked && released == std::vector<std::string>({"early"}));
  released.clear();

  // An asker that goes while the answer is being made stops it.
  {
    auto gone = askThrough<void>(f.there, f.here, [held = Held(released, "answering")]() -> kj::Promise<void> {
      return kj::NEVER_DONE;
    });
    KJ_REQUIRE(!gone.poll(wait) && released.empty());
  }
  KJ_REQUIRE(released.empty(), "it stops in a turn of the answering side");
  wait.poll();
  KJ_REQUIRE(released == std::vector<std::string>({"answering"}));

  // An asker that goes while the answer is on its way: the answer ends on the asker's side.
  released.clear();
  kj::Maybe<kj::Promise<Held>> gone = askThrough<Held>(f.there, f.here, [&]() { return Held(released, "answer"); });
  f.there->send([&]() {
    // The question was read before this entry, and its answer is sent in a later turn: behind what is sent here.
    f.here->send([&]() {
      KJ_REQUIRE(released.empty());
      gone = kj::none;
    });
  });
  wait.poll();
  KJ_REQUIRE(gone == kj::none && released == std::vector<std::string>({"answer"}));
  KJ_REQUIRE(f.errors.reasons.empty());
}

// What belongs to the other side is used there, in order, and given back there last.
void object() {
  Fixture f;
  auto& wait = f.io.waitScope;
  std::vector<std::string> released;
  auto remote = kj::heap<RemoteObject<Held>>(f.there, std::make_shared<Held>(released, "object"));
  KJ_REQUIRE(remote->ask<std::string>(f.here, [](Held& held) { return held.name; }).wait(wait) == "object");
  remote->send([&](Held& held) { released.push_back("last use of " + held.name); });
  remote = nullptr;
  KJ_REQUIRE(released.empty());
  wait.poll();
  KJ_REQUIRE(released == std::vector<std::string>({"last use of object", "object"}));
  remote = kj::heap<RemoteObject<Held>>(f.there, std::make_shared<Held>(released, "unused"));
  remote = nullptr;
  KJ_REQUIRE(released.size() == 2);
  wait.poll();
  KJ_REQUIRE(released.back() == "unused");
}

void questionClosed() {
  Fixture f;
  auto& wait = f.io.waitScope;
  auto waiting = askThrough<void>(f.there, f.here, []() -> kj::Promise<void> { return kj::NEVER_DONE; });
  KJ_REQUIRE(!waiting.poll(wait));
  auto unread = askThrough<void>(f.there, f.here, []() -> kj::Promise<void> { return kj::READY_NOW; });
  f.there->close();
  auto late = askThrough<void>(f.there, f.here, []() -> kj::Promise<void> { return kj::READY_NOW; });
  for (auto* promise : {&waiting, &unread, &late}) {
    auto failed = kj::runCatchingExceptions([&]() { promise->wait(wait); });
    KJ_IF_SOME(error, failed) {
      KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED, error);
    } else KJ_FAIL_REQUIRE("a question to a side that has ended must fail");
  }
}

}  // namespace
}  // namespace coworkerd

int main(int argc, char** argv) {
  using namespace coworkerd;
  try {
    KJ_REQUIRE(argc == 2, "select a mailbox test case");
    const std::string_view label = argv[1];
    if (label == "order") order();
    else if (label == "turns") turns();
    else if (label == "closed") closed();
    else if (label == "signal") signal();
    else if (label == "value") value();
    else if (label == "question") question();
    else if (label == "question-closed") questionClosed();
    else if (label == "object") object();
    else KJ_FAIL_REQUIRE("unknown mailbox test case", argv[1]);
  } catch (const kj::Exception& error) {
    std::cerr << kj::str(error).cStr() << '\n';
    return 1;
  }
  std::cout << "loop mailbox " << argv[1] << " passed\n";
  return 0;
}
