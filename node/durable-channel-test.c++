#include "inter-node-generation.h"
#include "disk-full.h"
#include "durable-log.h"
#include "binding-rpc.h"
#include "execution-grant-handoff.h"
#include "native-start-reports.h"
#include "durable-log-port.h"
#include "data/node-sessions.h"
#include "data/test-node-port.h"
#include "data/serving-opens.h"
#include "data/node-inbound.h"
#include "data/data-state.h"
#include "data/shard-state.h"
#include "data/terms.h"
#include "data/partner-disk.h"
#include "data/test-node-port.h"
#include "data/partner-grant.h"
#include "data/local-partner.h"
#include "data/ltx.h"
#include "data/commit-guard.h"
#include "data/owner-delivery.h"
#include "data/owner-files.h"
#include "data/shard-state.h"
#include "data/node-partners.h"
#include "data/owner-registration.h"
#include "data/replay-job.h"
#include "event-loop-trace.h"
#include "alarm-schedule.h"
#include "durable-root-guard.h"
#include "forwarding-loop.h"
#include "peer-auth.h"
#include "durable-transaction.h"
#include "durable-shards.h"
#include "parked-websocket.h"
#include "managed-websocket-delivery.h"
#include "websocket-handoff-progress.h"

#include "support.h"
#include "json.h"
#include "object-state.h"

#include <capnp/compat/http-over-capnp.h>
#include <capnp/message.h>
#include <kj/async-io.h>
#include <kj/timer.h>
#include <barrier>
#include <poll.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#ifdef __linux__
#include <csignal>
#include <sys/wait.h>
#endif
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <future>
#include <iostream>
#include <sstream>
#include <optional>
#include <thread>

namespace coworkerd {

namespace data {
state::Bucket setupListenerBucket(kj::AsyncIoContext&, const ObjectStoreConfig&);
kj::Own<void> bindListenerPort(kj::AsyncIoContext&, DurableLogPort&, const ObjectStoreConfig&,
    const state::Bucket&, const std::string&, uint64_t, test::ListenerControls* = nullptr);
void partnerGrantTest();
state::NamespaceRegistration listenerNamespace();
}
template <> inline constexpr bool crossesLoops<data::OwnerFileJob> = plainStruct<data::OwnerFileJob>;
template <> inline constexpr bool crossesLoops<data::OwnerFileReply> = plainStruct<data::OwnerFileReply>;
template <> inline constexpr bool crossesLoops<data::ReplayJob> = plainStruct<data::ReplayJob>;
template <> inline constexpr bool crossesLoops<data::ReplayReply> = plainStruct<data::ReplayReply>;

struct DurableLogChannelTest {
  static bool discoveryRequested(AlarmSchedule& alarms) { return alarms.discoveryRequested; }
  static kj::Promise<bool> discoverOnce(AlarmSchedule& alarms) {
    alarms.discoveryRequested = false;
    return alarms.discover(1);
  }

  // ---- A log on its own loop ----
  using LogSide = DurableLogPort::LogSide;
  // Calls `func` with the log on its thread, after everything that was sent to it so far.
  template <typename Func>
  static auto laterOnLog(DurableLogPort& port, Func func) {
    using Task = std::packaged_task<std::invoke_result_t<Func&, DurableLog&>(DurableLog&)>;
    auto task = new Task(std::move(func));
    auto result = task->get_future();
    port.shared.toLog->send([](LogSide& side, uintptr_t address) {
      const std::unique_ptr<Task> task(reinterpret_cast<Task*>(address));
      task->operator()(side.log);
    }, reinterpret_cast<uintptr_t>(task));
    return result;
  }
  // Waits for it. The control loop makes no turn meanwhile.
  template <typename Func>
  static decltype(auto) onLog(DurableLogPort& port, Func func) { return laterOnLog(port, std::move(func)).get(); }
  // For something that needs turns of the log's loop. This one goes on meanwhile.
  static kj::Promise<void> duringLog(DurableLogPort& port, std::function<kj::Promise<void>(DurableLog&)> func) {
    auto held = kj::heap(std::move(func));
    const auto address = reinterpret_cast<uintptr_t>(held.get());
    return port.end.ask<void>(port.shared.toLog, [](LogSide& side, uintptr_t address) {
      return (*reinterpret_cast<std::function<kj::Promise<void>(DurableLog&)>*>(address))(side.log);
    }, address).attach(kj::mv(held));
  }
  // What either side has sent has arrived, and so has the answer to it.
  static void settle(DurableLogPort& port, kj::WaitScope& scope) {
    for (int i = 0; i < 2; ++i) {
      onLog(port, [](DurableLog&) {});
      scope.poll();
    }
  }

  static void webSocketFrameBudget() {
    auto io = kj::setupAsyncIo();
    DurableSocketFrameBudget budget(16);
    auto submit = [&](uint64_t bytes, kj::Promise<void> delivery) -> kj::Promise<void> {
      auto reservation = budget.tryReserve(bytes);
      KJ_REQUIRE(reservation.has_value(), "delivery must fit");
      co_await delivery;
    };
    auto gate = kj::newPromiseAndFulfiller<void>();
    auto delivered = submit(3, kj::mv(gate.promise));
    auto cancelled = submit(5, kj::NEVER_DONE);
    KJ_REQUIRE(budget.usedBytes() == 16 && budget.limitBytes() == 16);
    KJ_REQUIRE(!budget.tryReserve(1).has_value());
    KJ_REQUIRE(budget.tryReserve(0).has_value() && budget.usedBytes() == 16);
    gate.fulfiller->fulfill();
    delivered.wait(io.waitScope);
    KJ_REQUIRE(budget.usedBytes() == 10);
    auto replacement = budget.tryReserve(3);
    KJ_REQUIRE(replacement.has_value() && budget.usedBytes() == 16);
    cancelled = nullptr;
    KJ_REQUIRE(budget.usedBytes() == 6);
    replacement.reset();
    KJ_REQUIRE(!budget.tryReserve(UINT64_MAX).has_value() && budget.refusals() == 2);
    KJ_REQUIRE(budget.usedBytes() == 0 && budget.tryReserve(8).has_value());
    KJ_REQUIRE(budget.usedBytes() == 0);

    KJ_REQUIRE(!durableSocketRefusal(123, true).has_value());
    KJ_REQUIRE(durableSocketRefusal(124, true)->code == 1002);
    KJ_REQUIRE(durableSocketRefusal(0, false)->code == 1013);

    DurableSocketFrameBudget shared(8);
    std::barrier phase(3);
    auto reserve = [&](bool& admitted) {
      phase.arrive_and_wait();
      auto reservation = shared.tryReserve(4);
      admitted = reservation.has_value();
      phase.arrive_and_wait();
      phase.arrive_and_wait(); // Retain the winner until the reader observes the full budget.
    };
    bool first = false, second = false;
    std::thread firstLoop(reserve, std::ref(first)), secondLoop(reserve, std::ref(second));
    phase.arrive_and_wait();
    phase.arrive_and_wait();
    const auto heldBytes = shared.usedBytes(), refused = shared.refusals();
    phase.arrive_and_wait();
    firstLoop.join();
    secondLoop.join();
    KJ_REQUIRE(first != second && heldBytes == 8 && refused == 1 && shared.usedBytes() == 0,
        "independent loops must share the same frame budget");

    auto surviving = [] {
      DurableSocketFrameBudget registry(8);
      return registry.tryReserve(4);
    }();
    KJ_REQUIRE(surviving.has_value());
    std::thread newOwner([credit = std::move(*surviving)] {
      // Destroy the retained credit on this owner after the registry has ended.
      (void)credit;
    });
    surviving.reset();
    newOwner.join();
  }

  static void webSocketUploadMetadata() {
    using Kind = ManagedWebSocketFrame::Kind;
    DurableSocketFrameBudget budget(6);
    auto payload = kj::heapArray<kj::byte>(3);
    payload[0] = 0;
    payload[1] = 0xff;
    payload[2] = 1;
    auto* original = payload.begin();
    auto upload = kj::heap<ManagedWebSocketUpload>(budget.tryReserve(3), kj::mv(payload), true, false);
    const auto binary = upload->metadata();
    KJ_REQUIRE(binary.kind == Kind::BINARY && binary.bytes == 3 && upload->body().begin() == original);
    KJ_REQUIRE(upload->body().size() == binary.bytes && budget.usedBytes() == 6);
    upload = nullptr;
    KJ_REQUIRE(budget.usedBytes() == 0 && binary.bytes == 3, "metadata must not hold the upload credit");

    ManagedWebSocketUpload closed(budget.tryReserve(0), kj::WebSocket::Close{1000, kj::str("end")}, true, false);
    const auto close = closed.metadata();
    KJ_REQUIRE(close.kind == Kind::CLOSE && close.closeCode == 1000 && close.wasClean && close.bytes == 3);
    KJ_REQUIRE(std::string_view(closed.body().asChars().begin(), closed.body().size()) == "end");
    ManagedWebSocketUpload failed(budget.tryReserve(0), kj::WebSocket::Close{1006, kj::str("lost")}, false, true);
    const auto error = failed.metadata();
    KJ_REQUIRE(error.kind == Kind::ERROR && !error.wasClean && error.closeCode == 0 && error.bytes == 0);
    KJ_REQUIRE(failed.body().size() == 0, "transport errors must not upload the synthetic close reason");
  }

  static void webSocketDelivery() {
    auto io = kj::setupAsyncIo();
    DurableSocketFrameBudget budget(8);
    kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory::HeaderIdBundle ids(builder);
    auto headers = builder.build();
    capnp::ByteStreamFactory streams;
    capnp::HttpOverCapnpFactory factory(streams, kj::mv(ids), capnp::HttpOverCapnpFactory::LEVEL_2);
    class Home final: public kj::HttpService {
    public:
      Home(kj::StringPtr reply, kj::PromiseFulfiller<void>& entered, kj::Promise<void> read)
          : reply(reply), entered(entered), read(kj::mv(read)) {}
      kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
          kj::AsyncInputStream& body, Response& response) override {
        KJ_REQUIRE(method == kj::HttpMethod::POST && url == "http://coworkerd-node/__coworkerd/durable-socket");
        KJ_REQUIRE(KJ_ASSERT_NONNULL(headers.get(kj::HttpHeaderId::CONTENT_TYPE)) == "application/octet-stream");
        entered.fulfill();
        if (reply.size() != 0) {
          auto out = response.send(503, "Unavailable", headers, uint64_t(reply.size()));
          co_await out->write(reply.asBytes());
          co_return;
        }
        co_await read;
        auto bytes = co_await body.readAllBytes();
        KJ_REQUIRE(bytes.size() == 4 && memcmp(bytes.begin(), "a\0bc", 4) == 0);
        response.send(204, "No Content", headers, uint64_t{0});
      }
    private:
      kj::StringPtr reply;
      kj::PromiseFulfiller<void>& entered;
      kj::Promise<void> read;
    };
    auto exercise = [&](kj::StringPtr reply, kj::StringPtr expected, bool cancel = false) {
      auto entered = kj::newPromiseAndFulfiller<void>();
      auto read = kj::newPromiseAndFulfiller<void>();
      auto home = factory.kjToCapnp(kj::heap<Home>(reply, *entered.fulfiller, kj::mv(read.promise)));
      auto credit = budget.tryReserve(4);
      KJ_REQUIRE(credit.has_value());
      auto data = kj::heapArray<kj::byte>(4);
      memcpy(data.begin(), "a\0bc", 4);
      auto request = deliverManagedWebSocketFrame(kj::mv(home), factory, *headers,
          kj::heap<ManagedWebSocketUpload>(std::move(credit), kj::mv(data), true, false));
      entered.promise.wait(io.waitScope);
      if (reply.size() == 0) {
        KJ_REQUIRE(budget.usedBytes() == 8);
        if (cancel) {
          request = nullptr;
          KJ_REQUIRE(budget.usedBytes() == 0);
          return;
        }
        read.fulfiller->fulfill();
      }
      auto result = request.wait(io.waitScope);
      KJ_REQUIRE(result.delivered == (reply.size() == 0));
      KJ_REQUIRE(result.terminalCode == expected.cStr() && budget.usedBytes() == 0);
    };
    exercise("", "");
    exercise("", "", true);
    exercise(R"({"code":"CPU_LIMIT_EXCEEDED"})", "CPU_LIMIT_EXCEEDED");
    exercise(R"({"code":"DO_CODE_UPDATED"})", "DO_CODE_UPDATED");
    exercise(R"({"code":"UNKNOWN"})", "");
    exercise("invalid", "");
    exercise(R"({"code":"CPU_LIMIT_EXCEEDED\u0000suffix"})", "");
    for (auto code : {"CPU_LIMIT_EXCEEDED", "MEMORY_LIMIT_EXCEEDED", "PROCESS_MEMORY_PRESSURE", "DO_CODE_UPDATED"}) {
      auto refusal = managedSocketRefusal(code);
      KJ_REQUIRE(!refusal.delivered && refusal.terminalCode == code);
    }
    auto stale = managedSocketRefusal("DO_SHARD_EPOCH_MISMATCH");
    KJ_REQUIRE(!stale.delivered && stale.terminalCode.empty());
  }

  static void webSocketUploadBudget() {
    auto io = kj::setupAsyncIo();
    DurableSocketFrameBudget budget(8);
    enum class Scenario { COMPLETE, CANCEL_REQUEST, REPLY_WITHOUT_READING };
    class Home final: public kj::HttpService {
    public:
      Home(kj::PromiseFulfiller<void>& entered, kj::Promise<void> allowRead,
          kj::Promise<void> allowResponse, const kj::HttpHeaderTable& headers, Scenario scenario)
          : entered(entered), allowRead(kj::mv(allowRead)), allowResponse(kj::mv(allowResponse)),
            headers(headers), scenario(scenario) {}
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream& body, Response& response) override {
        entered.fulfill();
        if (scenario != Scenario::REPLY_WITHOUT_READING) {
          co_await allowRead;
          char message[4];
          co_await body.read(kj::arrayPtr(message, sizeof(message)).asBytes());
          KJ_REQUIRE(std::string_view(message, sizeof(message)) == "hold");
          co_await allowResponse;
        }
        response.send(204, "No Content", kj::HttpHeaders(headers), uint64_t{0});
      }
    private:
      kj::PromiseFulfiller<void>& entered;
      kj::Promise<void> allowRead, allowResponse;
      const kj::HttpHeaderTable& headers;
      Scenario scenario;
    };
    class Reply final: public kj::HttpService::Response {
    public:
      kj::Own<kj::AsyncOutputStream> send(uint statusCode, kj::StringPtr, const kj::HttpHeaders&,
          kj::Maybe<uint64_t>) override {
        status = statusCode;
        return kj::heap<kj::NullStream>();
      }
      kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
        KJ_FAIL_REQUIRE("unexpected WebSocket upgrade");
      }
      uint status = 0;
    };
    kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory::HeaderIdBundle ids(builder);
    auto headers = builder.build();
    capnp::ByteStreamFactory streams;
    capnp::HttpOverCapnpFactory factory(streams, kj::mv(ids), capnp::HttpOverCapnpFactory::LEVEL_2);
    for (auto scenario : {Scenario::COMPLETE, Scenario::CANCEL_REQUEST, Scenario::REPLY_WITHOUT_READING}) {
      auto entered = kj::newPromiseAndFulfiller<void>();
      auto allowRead = kj::newPromiseAndFulfiller<void>();
      auto allowResponse = kj::newPromiseAndFulfiller<void>();
      auto home = factory.kjToCapnp(kj::heap<Home>(*entered.fulfiller, kj::mv(allowRead.promise),
          kj::mv(allowResponse.promise), *headers, scenario));
      auto credit = budget.tryReserve(4);
      KJ_REQUIRE(credit.has_value());
      auto message = kj::heap<ManagedWebSocketUpload>(std::move(credit), kj::str("hold"), true, false);
      const auto frame = message->metadata();
      auto bytes = message->body();
      KJ_REQUIRE(frame.kind == ManagedWebSocketFrame::Kind::TEXT && frame.bytes == bytes.size());
      auto service = factory.capnpToKj(kj::mv(home), kj::mv(message));
      auto pipe = kj::newOneWayPipe(bytes.size());
      auto upload = pipe.out->write(bytes)
          .then([out = kj::mv(pipe.out)]() mutable { out = nullptr; }).eagerlyEvaluate(nullptr);
      kj::HttpHeaders requestHeaders(*headers);
      Reply reply;
      auto request = service->request(kj::HttpMethod::POST, "http://coworkerd-node/socket",
          requestHeaders, *pipe.in, reply);
      entered.promise.wait(io.waitScope);
      if (scenario != Scenario::REPLY_WITHOUT_READING) {
        KJ_REQUIRE(budget.usedBytes() == 8, "the home has not read the request body");
      }
      switch (scenario) {
        case Scenario::COMPLETE:
          allowRead.fulfiller->fulfill();
          KJ_REQUIRE(!request.poll(io.waitScope) && budget.usedBytes() == 0,
              "the upload has settled and the home still holds the reply");
          upload.wait(io.waitScope);
          allowResponse.fulfiller->fulfill();
          request.wait(io.waitScope);
          KJ_REQUIRE(reply.status == 204);
          break;
        case Scenario::CANCEL_REQUEST:
          request = nullptr;
          KJ_REQUIRE(budget.usedBytes() == 0 && !upload.poll(io.waitScope),
              "canceling the request returns its credit while the pipe write is still waiting");
          upload = nullptr;
          break;
        case Scenario::REPLY_WITHOUT_READING:
          request.wait(io.waitScope);
          KJ_REQUIRE(reply.status == 204 && budget.usedBytes() == 0 && !upload.poll(io.waitScope),
              "a reply without a read returns credit while the pipe write is still waiting");
          upload = nullptr;
          break;
      }
    }
  }

  static void webSocketHandoffProgress() {
    auto io = kj::setupAsyncIo();
    auto progress = std::make_unique<WebSocketHandoffProgress>();
    auto first = progress->wait();
    KJ_REQUIRE(!first.poll(io.waitScope), "a waiter remains asleep before relay progress");
    progress->notify();
    KJ_REQUIRE(first.poll(io.waitScope), "completion wakes the pending boundary check");
    first.wait(io.waitScope);
    progress->notify(); // completion without a waiter must not be retained as a future wake
    auto second = progress->wait();
    KJ_REQUIRE(!second.poll(io.waitScope), "a second wait needs new progress");
    second = nullptr; // the other relay won exclusiveJoin
    auto rearmed = progress->wait();
    KJ_REQUIRE(!rearmed.poll(io.waitScope));
    progress->notify();
    KJ_REQUIRE(rearmed.poll(io.waitScope), "a canceled subscription does not steal the next completion");
    rearmed.wait(io.waitScope);
    auto closing = progress->wait();
    progress.reset();
    KJ_REQUIRE(closing.poll(io.waitScope), "relay destruction wakes its waiter");
    closing.wait(io.waitScope); // a successful wake, not a broken-fulfiller rejection
  }

  static void webSocketHandoffPosition() {
    using Socket = ParkedWebSocket;
    const Socket::Owner owner{4, 8}, staleOwner{4, 7};
    const Socket::Home home{"upgrade", 11};
    Socket socket(owner, home);
    KJ_REQUIRE(socket.handoffPosition(owner, home.generation) == 0);
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation + 1), "another home generation cannot hand off");
    KJ_REQUIRE(!socket.handoffPosition(staleOwner, home.generation), "a stale owner cannot hand off");
    const auto application = socket.receive(owner, "message");
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation), "an application frame is still in flight");
    KJ_REQUIRE(!socket.complete(owner, application.position), "no event was admitted");
    KJ_REQUIRE(!socket.beginDelivery(staleOwner, application.position));
    KJ_REQUIRE(!socket.beginDelivery(owner, application.position + 1));
    KJ_REQUIRE(socket.beginDelivery(owner, application.position));
    KJ_REQUIRE(!socket.beginDelivery(owner, application.position), "a replay cannot admit another event");
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation));
    KJ_REQUIRE(socket.complete(owner, application.position));
    KJ_REQUIRE(!socket.beginDelivery(owner, application.position));
    KJ_REQUIRE(socket.handoffPosition(owner, home.generation) == application.position);
    KJ_REQUIRE(socket.configure(owner, home, std::pair{std::string("ping"), std::string("pong")}));
    const auto automatic = socket.receive(owner, "ping");
    KJ_REQUIRE(automatic.action == Socket::Frame::Action::ANSWER);
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation), "an automatic reply is still in flight");
    KJ_REQUIRE(socket.answered(owner, automatic.position, 1000));
    KJ_REQUIRE(socket.handoffPosition(owner, home.generation) == automatic.position);
    const auto last = socket.receive(owner, "last");
    KJ_REQUIRE(socket.beginDelivery(owner, last.position));
    socket.fence(owner);
    KJ_REQUIRE(!socket.complete(owner, last.position));
    KJ_REQUIRE(!socket.beginDelivery(owner, last.position));
    KJ_REQUIRE(!socket.handoffPosition(owner, home.generation), "a fenced connection cannot hand off");
  }

  static void parkedWebSocket() {
    using Socket = ParkedWebSocket;
    using Action = Socket::Frame::Action;
    const Socket::Owner owner{4, 8}, staleOwner{4, 7};
    const Socket::Home first{"upgrade", 11}, next{"wake", 12};
    Socket socket(owner, first);
    KJ_REQUIRE(socket.configure(owner, first, std::pair{std::string("ping"), std::string("pong")}));
    const auto current = socket.receive(owner, "message");
    KJ_REQUIRE(current.action == Action::FORWARD && current.position == 1);
    KJ_REQUIRE(!socket.canPark(owner, first, current.position));
    KJ_REQUIRE(socket.beginDelivery(owner, current.position));
    KJ_REQUIRE(socket.complete(owner, current.position));
    KJ_REQUIRE(!socket.canPark(staleOwner, first, current.position));
    KJ_REQUIRE(!socket.canPark(owner, first, current.position - 1));

    const Socket::Snapshot saved{.tags = {"room", "member"}, .attachment = std::string("saved")};
    KJ_REQUIRE(socket.park(owner, first, current.position, saved));
    KJ_REQUIRE(!socket.authorized(owner, first));
    const auto automatic = socket.receive(owner, "ping");
    KJ_REQUIRE(automatic.action == Action::ANSWER && automatic.answer == "pong");
    KJ_REQUIRE(!socket.beginDelivery(owner, automatic.position));
    KJ_REQUIRE(!socket.complete(owner, automatic.position));
    KJ_REQUIRE(socket.answered(owner, automatic.position, 1000));

    const auto wake = socket.receive(owner, "ping ");
    KJ_REQUIRE(wake.action == Action::WAKE && wake.position == automatic.position + 1);
    KJ_REQUIRE(socket.receive(owner, std::nullopt).action == Action::BACKPRESSURE);
    const auto* restored = socket.parked(owner);
    KJ_REQUIRE(restored && restored->tags == saved.tags && restored->attachment == saved.attachment);
    KJ_REQUIRE(restored->autoResponseTime == 1000);
    KJ_REQUIRE(!socket.beginDelivery(owner, current.position));
    KJ_REQUIRE(socket.beginDelivery(owner, wake.position));
    KJ_REQUIRE(!socket.complete(staleOwner, wake.position));
    socket.adopt(staleOwner, next);
    KJ_REQUIRE(!socket.authorized(owner, next));
    socket.adopt(owner, next);
    KJ_REQUIRE(socket.authorized(owner, next));
    KJ_REQUIRE(socket.adoptable(owner, next) == restored);
    KJ_REQUIRE(!socket.adoptable(owner, first));
    KJ_REQUIRE(!socket.beginDelivery(owner, wake.position), "adoption cannot reopen delivery");
    KJ_REQUIRE(socket.complete(owner, wake.position));
    KJ_REQUIRE(!socket.park(owner, first, wake.position, saved));
    KJ_REQUIRE(socket.park(owner, next, wake.position, saved));
    socket.fence(owner);
    KJ_REQUIRE(socket.receive(owner, "ping").action == Action::REFUSE);
    KJ_REQUIRE(!socket.parked(owner));
  }

  // The log's reports reach the schedule in the same turn here.
  static void reportTo(DurableLog& log, AlarmSchedule& schedule) {
    log.setAlarmReportedHook([&](const auto& object, uint64_t at) { schedule.alarmReported(object, 0, at); });
    log.setObjectLocalHook([&](const auto& object, bool local) { schedule.objectLocal(object, local); });
  }

  static void threadedAlarms() {
    auto io = kj::setupAsyncIo();
    {
      kj::TimerImpl clock(kj::origin<kj::TimePoint>());
      MembershipView starting;
      starting.epoch = "1";
      unsigned discoveries = 0;
      AlarmSchedule pending({.config = {}, .objectStore = false},
          {}, io.provider->getNetwork(), clock, starting, {});
      pending.setNodeEpoch(1);
      // What the next searches answer: something left, or a failure.
      bool left = false, fails = false;
      pending.discover = [&](uint32_t) -> kj::Promise<bool> {
        ++discoveries;
        KJ_REQUIRE(!fails, "no answer");
        co_return left;
      };
      pending.requestDiscovery();
      auto run = pending.discoverAlarms();
      KJ_REQUIRE(!run.poll(io.waitScope) && !discoveries && pending.discoveryRequested,
          "discovery ran before the conditional PUT measurement");
      starting.conditionalPutAtomic = "true";
      clock.advanceTo(clock.now() + 200 * kj::MILLISECONDS);
      KJ_REQUIRE(!run.poll(io.waitScope) && discoveries == 1 && !pending.discoveryRequested);
      // One more search, an interval later. After that nothing asks the store
      // until the members have changed.
      auto pass = [&](unsigned intervals) {
        const auto before = discoveries;
        for (unsigned i = 0; i < intervals * 300; ++i) {
          clock.advanceTo(clock.now() + 200 * kj::MILLISECONDS);
          KJ_REQUIRE(!run.poll(io.waitScope));
        }
        return discoveries - before;
      };
      KJ_REQUIRE(pass(1) == 1 && pass(60) == 0, "searched by the clock", discoveries);
      // As long as one leaves something, or fails, it is not over.
      left = true;
      pending.requestDiscovery();
      KJ_REQUIRE(pass(10) >= 10);
      left = false;
      fails = true;
      KJ_REQUIRE(pass(3) >= 3, "gave up after a failure");
      fails = false;
      const auto last = pass(20);
      KJ_REQUIRE(last >= 1 && last <= 2, last);
      discoveries = 1;
      starting.draining = true;
      pending.requestDiscovery();
      clock.advanceTo(clock.now() + 200 * kj::MILLISECONDS);
      KJ_REQUIRE(!run.poll(io.waitScope) && discoveries == 1, "discovery started during drain");
    }
    MembershipView membership;
    DurableLog log({.config = {}, .objectStore = false},
        {}, io.provider->getNetwork(), io.provider->getTimer(), *io.lowLevelProvider, membership, {});
    AlarmSchedule schedule({.config = {}, .objectStore = false},
        {}, io.provider->getNetwork(), io.provider->getTimer(), membership, {});
    reportTo(log, schedule);
    double now = 1000;
    uint64_t wall = 500000;
    schedule.alarmMonotonicForTest = [&] { return now; };
    schedule.alarmWallForTest = [&] { return wall; };
    struct Attempt {
      DurableAlarm alarm;
      kj::Own<kj::PromiseFulfiller<AlarmResult>> result;
    };
    std::vector<Attempt> attempts;
    schedule.setAlarmHook([&](DurableAlarm alarm) {
      KJ_REQUIRE(schedule.alarmFireIsCurrent(alarm));
      auto pending = kj::newPromiseAndFulfiller<AlarmResult>();
      attempts.push_back({std::move(alarm), kj::mv(pending.fulfiller)});
      return kj::mv(pending.promise);
    });
    auto flush = [&] {
      schedule.pumpAlarmFires();
      KJ_REQUIRE(io.waitScope.poll(1000) < 1000, "alarm scheduler did not become idle");
    };
    auto report = [&](const std::string& id, uint64_t at) {
      DurableLog::ObjectIdentity object{"namespace", id, "tenant", 3, 7, 0};
      log.alarmReportedHook(object, at);
      log.objectLocalHook(object, true);
    };
    auto complete = [&](AlarmOutcome outcome, uint64_t atUnixMs = 0) {
      attempts.back().result->fulfill(AlarmResult{outcome, atUnixMs});
      flush();
    };

    const std::string id(64, 'a');
    const auto name = durableHostName("namespace", id, 3);
    const auto key = "namespace/" + id + "/0";
    report(id, wall + 1);
    flush();
    KJ_REQUIRE(attempts.empty());
    ++wall;
    flush();
    KJ_REQUIRE(attempts.size() == 1 && attempts.back().alarm.retryCount == 0);
    complete(AlarmOutcome::UNAVAILABLE);
    KJ_REQUIRE(schedule.alarms.at(key).retries == 0);
    now += 1000;
    flush();
    KJ_REQUIRE(attempts.size() == 2 && attempts.back().alarm.retryCount == 0);
    auto extended = [&] {
      return schedule.json().find("\"extendedRetry\":1,") != std::string::npos;
    };
    auto fail = [&](uint32_t retry, const std::string& reason) {
      const auto count = attempts.size();
      KJ_REQUIRE(attempts.back().alarm.retryCount == retry - 1 && !attempts.back().alarm.clear);
      attempts.back().result->fulfill(AlarmResult{AlarmOutcome::FAILED, 0, reason});
      flush();
      const auto& state = schedule.alarms.at(key);
      KJ_REQUIRE(!state.clearing && state.retries == retry && state.atUnixMs == wall);
      const auto due = state.notBeforeMs;
      const double nominal = 2000u << (std::min(retry, 10u) - 1);
      KJ_REQUIRE(due - now >= nominal * 0.875 && due - now < nominal * 1.125);
      KJ_REQUIRE(extended() == (retry > 6));
      KJ_REQUIRE(schedule.json().contains("\"next\":[]") == (retry > 6));
      now = due - 1;
      flush();
      KJ_REQUIRE(attempts.size() == count);
      now = due;
      flush();
      KJ_REQUIRE(attempts.size() == count + 1 && attempts.back().alarm.retryCount == retry &&
          !attempts.back().alarm.clear);
    };
    double previous = 0;
    for (uint32_t retry = 1; retry <= 40; ++retry) {
      const auto count = attempts.size();
      const auto start = now;
      if (retry == 8) report(id, wall);  // Reopening the same time preserves the series.
      if (retry == 7) {
        std::ostringstream out;
        auto* before = std::cout.rdbuf(out.rdbuf());
        KJ_DEFER(std::cout.rdbuf(before));
        fail(retry, "handler threw");
        const auto line = out.str();
        KJ_REQUIRE(std::count(line.begin(), line.end(), '\n') == 1 &&
            line.contains("\"event\":\"alarm-extended-retry\"") && line.contains("\"objectId\":\"" + id + "\"") &&
            line.contains("\"tries\":7,") && line.contains("\"afterMs\":" + std::to_string(uint64_t(now - start))) &&
            line.contains("\"reason\":\"handler threw\""), line.c_str());
      } else {
        fail(retry, "handler threw");
      }
      KJ_REQUIRE(now - start >= previous && schedule.alarmRetries == retry);
      previous = now - start;
      if (retry == 1) {
        complete(AlarmOutcome::DEFERRED);
        KJ_REQUIRE(schedule.alarms.at(key).retries == 1 && attempts.size() == count + 1);
        schedule.alarmCapacityAvailable("node");
        flush();
        KJ_REQUIRE(attempts.size() == count + 2 && attempts.back().alarm.retryCount == 1);
      }
    }
    complete(AlarmOutcome::FIRED);
    KJ_REQUIRE(!extended() && schedule.alarms.at(key).retries == 0);
    now = schedule.alarms.at(key).notBeforeMs;
    flush();
    fail(1, "handler threw again");

    // A handler can report a new time before its old write fails.
    // Each new time gets its own first retry, even after seven changes.
    for (unsigned i = 0; i < 8; ++i) {
      report(id, ++wall);
      complete(AlarmOutcome::FAILED);
      KJ_REQUIRE(attempts.back().alarm.atUnixMs == wall && !extended());
      fail(1, "write not confirmed");
    }

    // Each run reaches the first cold facet. Its refusal escapes the
    // handler once, so only the ninth run can reach the end.
    report(id, ++wall);
    complete(AlarmOutcome::FAILED);
    std::array<bool, 8> ready{};
    uint32_t runs = 0;
    for (;;) {
      ++runs;
      auto cold = std::find(ready.begin(), ready.end(), false);
      if (cold == ready.end()) break;
      *cold = true;
      fail(runs, "facet refused");
    }
    KJ_REQUIRE(runs == 9 && attempts.back().alarm.retryCount == 8);
    report(id, 0);  // The handler's confirmed deletion arrives before its reply.
    complete(AlarmOutcome::FIRED);
    KJ_REQUIRE(!schedule.alarms.contains(key) && !extended());

    // A request can cancel the waiting retry or replace a running one.
    auto startExtended = [&] {
      report(id, wall);
      flush();
      for (uint32_t i = 1; i <= 7; ++i) fail(i, "LOAD_FAILED");
    };
    startExtended();
    complete(AlarmOutcome::FAILED);
    const auto deletedDue = schedule.alarms.at(key).notBeforeMs;
    const auto beforeDelete = attempts.size();
    report(id, 0);
    now = deletedDue;
    flush();
    KJ_REQUIRE(!extended() && !schedule.alarms.contains(key) && attempts.size() == beforeDelete);

    startExtended();
    const auto old = attempts.back().alarm;
    const auto count = attempts.size();
    report(id, wall + 50);
    flush();
    KJ_REQUIRE(!extended() && !schedule.alarmFireIsCurrent(old));
    complete(AlarmOutcome::FAILED);
    KJ_REQUIRE(attempts.size() == count && schedule.alarms.at(key).notBeforeMs == 0);
    wall += 50;
    flush();
    KJ_REQUIRE(attempts.size() == count + 1 && attempts.back().alarm.atUnixMs == wall &&
        attempts.back().alarm.retryCount == 0 && !attempts.back().alarm.clear);

    complete(AlarmOutcome::NOT_DUE, wall + 50);
    KJ_REQUIRE(schedule.alarms.at(key).atUnixMs == wall + 50);
    KJ_REQUIRE(schedule.reportedAlarms.at(name) == wall + 50);
    wall += 50;
    flush();
    KJ_REQUIRE(attempts.back().alarm.atUnixMs == wall);
    complete(AlarmOutcome::NOT_DUE);
    KJ_REQUIRE(!schedule.alarms.contains(key) && !schedule.reportedAlarms.contains(name));
    report(id, wall);
    flush();
    const auto beforeStop = attempts.size();
    complete(AlarmOutcome::STOP);
    KJ_REQUIRE(attempts.size() == beforeStop + 1 && attempts.back().alarm.clear &&
        attempts.back().alarm.retryCount == 0);
    complete(AlarmOutcome::UNAVAILABLE);
    now += 1000;
    flush();
    KJ_REQUIRE(attempts.size() == beforeStop + 2 && attempts.back().alarm.clear);
    // A failed load on a STOP clear retries the clear only.
    complete(AlarmOutcome::FAILED);
    const auto clearDue = schedule.alarms.at(key).notBeforeMs;
    KJ_REQUIRE(schedule.alarms.at(key).clearing && !extended());
    KJ_REQUIRE(clearDue - now >= 64000 * 0.875 && clearDue - now < 64000 * 1.125);
    now = clearDue - 1;
    flush();
    KJ_REQUIRE(attempts.size() == beforeStop + 2);
    now = clearDue;
    flush();
    KJ_REQUIRE(attempts.size() == beforeStop + 3 && attempts.back().alarm.clear);
    const auto clearing = attempts.back().alarm;
    report(id, ++wall);
    flush();
    KJ_REQUIRE(attempts.size() == beforeStop + 3 && !schedule.alarmFireIsCurrent(clearing));
    complete(AlarmOutcome::CLEARED);
    KJ_REQUIRE(attempts.size() == beforeStop + 4 && attempts.back().alarm.retryCount == 0 &&
        !attempts.back().alarm.clear && schedule.alarmFireIsCurrent(attempts.back().alarm));

    // Lose ownership in extended retry. The new owner's SQL time wins
    // over the hint and the old owner's late failure.
    for (uint32_t i = 1; i <= 7; ++i) fail(i, "handler threw");
    const auto prior = attempts.back().alarm;
    KJ_REQUIRE(schedule.shardGone("namespace", 0) == 1 && !extended());
    schedule.adoptHint("namespace", id, 0, 8, "tenant", wall);
    schedule.alarmReported({"namespace", id, "tenant", 3, 8, 0}, 0, wall + 50);
    KJ_REQUIRE(!schedule.alarmFireIsCurrent(prior));
    complete(AlarmOutcome::FAILED);
    KJ_REQUIRE(!extended() && schedule.alarms.at(key).notBeforeMs == 0);
    wall += 50;
    flush();
    KJ_REQUIRE(attempts.back().alarm.shardEpoch == 8 && attempts.back().alarm.atUnixMs == wall &&
        attempts.back().alarm.retryCount == 0 && !attempts.back().alarm.clear);
    complete(AlarmOutcome::CLEARED);
    KJ_REQUIRE(!schedule.alarms.contains(key));
    report(id, wall);
    flush();
    const auto beforeParallel = attempts.size();

    for (const auto* objectId : {"first", "second", "third"}) report(objectId, wall);
    flush();
    KJ_REQUIRE(schedule.activeAlarmFires == 4 && attempts.size() == beforeParallel + 3);
    log.shardGone("namespace", 0, 7, "test ownership change", schedule.shardGone("namespace", 0));
    KJ_REQUIRE(schedule.alarms.empty() && !schedule.alarmFireIsCurrent(attempts.back().alarm));
    for (auto& attempt : attempts) {
      if (attempt.result->isWaiting()) attempt.result->fulfill(AlarmResult{AlarmOutcome::UNAVAILABLE});
    }
    flush();
    KJ_REQUIRE(schedule.activeAlarmFires == 0 && schedule.alarms.empty());

    // What the schedule knows of an object comes from the log's reports, or from the dispatch that opens the object.
    KJ_REQUIRE(schedule.alarms.empty() && schedule.reportedAlarms.size() == 4);
    const auto hintedName = durableHostName("namespace", "hinted", 3);
    const auto hintedKey = "namespace/hinted/0";
    const DurableLog::ObjectIdentity identity{"namespace", "hinted", "tenant", 3, 7, 0};
    schedule.alarmHeld = [](const std::string&, uint32_t) { return uint64_t(7); };
    schedule.adoptHint("namespace", "hinted", 0, 6, "tenant", 0);
    KJ_REQUIRE(!schedule.alarms.contains(hintedKey));
    schedule.adoptHint("namespace", "hinted", 0, 7, "tenant", 0);
    auto& hinted = schedule.alarms.at(hintedKey);
    KJ_REQUIRE(hinted.atUnixMs == wall && hinted.fromHint);
    KJ_REQUIRE(!schedule.alarmLocallyReady(hinted));
    flush();
    KJ_REQUIRE(attempts.back().alarm.objectId == "hinted" && attempts.back().alarm.dataEpoch == 0);
    schedule.alarmOpening(identity);
    KJ_REQUIRE(hinted.objectName == hintedName && hinted.dataEpoch == 3 && !schedule.alarmLocallyReady(hinted));
    KJ_REQUIRE(schedule.alarmFireIsCurrent(attempts.back().alarm));
    // The object's files are ready once it was opened or rebuilt, and no longer when the log says so.
    log.objectLocalHook(identity, true);
    KJ_REQUIRE(schedule.alarmLocallyReady(hinted));
    log.objectLocalHook(identity, false);
    KJ_REQUIRE(!schedule.alarmLocallyReady(hinted));
    auto later = identity;
    ++later.shardEpoch;
    log.objectLocalHook(later, true);
    KJ_REQUIRE(!schedule.alarmLocallyReady(hinted));
    complete(AlarmOutcome::CLEARED);
    schedule.alarmOpening(identity);
    KJ_REQUIRE(schedule.alarms.empty());

    // Same owner, new partner set. A warm SQL result wins over a hint
    // only in its own term. The new delivery must reopen the object.
    schedule.alarmReported(identity, 0, wall + 50);
    schedule.adoptHint("namespace", "hinted", 0, 7, "tenant", 0);
    KJ_REQUIRE(!schedule.alarms.at(hintedKey).fromHint);
    schedule.alarmHeld = [](const std::string&, uint32_t) { return uint64_t(8); };
    schedule.adoptHint("namespace", "hinted", 0, 8, "tenant", 0);
    schedule.alarmReported(identity, 0, 0);
    flush();
    const auto& wake = attempts.back().alarm;
    KJ_REQUIRE(wake.objectId == "hinted" && wake.shardEpoch == 8 && !wake.dataEpoch &&
        schedule.alarmFireIsCurrent(wake) && !schedule.reportedAlarms.contains(hintedName));
    // Opening from a hint can report no scheduled alarm before the
    // dispatch itself returns. Clearing the hint must not fire it.
    schedule.alarmReported(later, 0, 0);
    auto fired = schedule.alarmsFired;
    complete(AlarmOutcome::NOT_DUE);
    KJ_REQUIRE(schedule.alarms.empty() && schedule.alarmsFired == fired);

    schedule.adoptHint("namespace", "hinted", 0, 8, "tenant", 0);
    flush();
    const auto pending = attempts.back().alarm;
    KJ_REQUIRE(schedule.alarmFireIsCurrent(pending));
    const auto beforeDrain = attempts.size();
    schedule.adoptHint("namespace", "queued", 0, 8, "tenant", 0);
    schedule.pumpAlarmFires();
    KJ_REQUIRE(schedule.alarms.at("namespace/queued/0").firing);
    schedule.stop();
    KJ_REQUIRE(!schedule.alarmFireIsCurrent(pending), "pending alarm survived drain admission fence");
    complete(AlarmOutcome::UNAVAILABLE);
    now += 10000;
    flush();
    KJ_REQUIRE(attempts.size() == beforeDrain && schedule.alarms.contains(hintedKey),
        "drain re-fired or cleared a pending alarm");
  }

  // A shard that leaves names the epoch it was held at, and what that epoch had on this node goes with it: its alarms,
  // and the objects' right to confirm. What the node serves at a later epoch stays.
  static void shardLeaves() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-shard-leaves-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    readOnlyRoutes(io);
    auto& timer = io.provider->getTimer();
    PeerStore fixture(io);
    MembershipView membership;
    membership.epoch = "9";
    DurableLogPort port({"node", "instance", temp, {}}, fixture.config, timer, membership, {});
    duringLog(port, [](DurableLog& log) { return log.setNodeEpoch(9); }).wait(io.waitScope);

    const std::string ns(64, 'a');
    DurableLog::ObjectIdentity object{ns, std::string(64, 'b'), "tenant", 1, 1, 0};
    uint64_t held = 1;
    AlarmSchedule schedule({.config = {}, .objectStore = false}, {}, io.provider->getNetwork(), timer, membership,
        [&](const std::string&, uint32_t) { return held; });
    port.listen({
        .shardLost = [&](const std::string& id, uint32_t shard, uint64_t through) {
          KJ_REQUIRE(id == ns && shard == 0);
          if (held && held <= through) {
            held = 0;
            port.shardGone(id, shard, through, "fenced", schedule.shardGone(id, shard));
          }
        },
        .objectChanged = [&](const DurableLogPort::ObjectNews& news) {
          if (news.alarmAtUnixMs) schedule.alarmReported(news.object, 0, *news.alarmAtUnixMs);
        }});
    const auto settle = [&] { DurableLogChannelTest::settle(port, io.waitScope); };
    onLog(port, [&](DurableLog& log) { log.alarmReportedHook(object, UINT64_MAX / 2); });
    settle();
    KJ_REQUIRE(schedule.alarms.size() == 1);
    onLog(port, [&](DurableLog& log) {
      log.fenceOwner(ns, 0, 1, "another node owns the shard", true);
      KJ_REQUIRE(log.ownerFenced(ns, 0, 1), "the log refuses at once");
      log.alarmReportedHook(object, UINT64_MAX / 3);
    });
    KJ_REQUIRE(held == 1, "the rest of the node learns of it in a turn of its own");
    settle();
    KJ_REQUIRE(!held && schedule.alarms.empty());
    onLog(port, [&](DurableLog& log) { log.alarmReportedHook(object, UINT64_MAX / 2); });
    settle();
    KJ_REQUIRE(schedule.alarms.empty(), "a late report brings none of them back");

    held = 2;
    object.shardEpoch = 2;
    onLog(port, [&](DurableLog& log) {
      KJ_REQUIRE(!log.ownerFenced(ns, 0, 2), "the node may take the shard again");
      log.alarmReportedHook(object, UINT64_MAX / 2);
      log.fenceOwner(ns, 0, 1, "another node owns the shard", true);
    });
    settle();
    KJ_REQUIRE(held == 2 && schedule.alarms.size() == 1);
  }

  // The log learns of a newer epoch of the node as a command. What is asked after it waits until the log writes under
  // the newest one, an epoch that was passed by leaves no file, and a change that fails ends the log and not only itself.
  static void epochCommand() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-epoch-command-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = std::filesystem::path(temp) / "store";
    store.endpoint = "unused";
    MembershipView membership;
    // What an earlier run left. Its last removal was cut short.
    auto cache = std::filesystem::path(temp) / "do", dropped = cache / "dropped";
    const std::string first(64, 'a'), second(64, 'b');
    auto put = [&](const std::filesystem::path& file) {
      std::filesystem::create_directories(file.parent_path());
      std::ofstream(file) << "test";
    };
    auto image = [&](const std::string& ns, const char* name) { return cache / rootNamespaceUniqueKey(ns) / name; };
    for (auto name: {"1.sqlite", "1.sqlite-wal"}) put(image(first, name));
    put(image(second, "2.sqlite"));
    put(dropped / "left" / "3.sqlite");
    for (auto name: {"cache.json", "format"}) put(cache / name);
    DurableLogPort port({"node", "instance", temp, {}}, store, io.provider->getTimer(), membership, {});
    auto awaitDropped = [&](uint64_t files) {
      while (onLog(port, [](DurableLog& log) { return log.filesDropped; }) < files) {
        io.provider->getTimer().afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(onLog(port, [](DurableLog& log) { return log.filesDropped; }) == files && std::filesystem::is_empty(dropped));
    };
    const auto owner = std::filesystem::path(temp) / "owner-records";
    const auto partner = std::filesystem::path(temp) / "partner-records";
    for (auto& directory: {owner, partner}) {
      std::filesystem::create_directories(directory);
      std::ofstream(directory / "retained") << std::string(4096, 'a');
    }
    std::vector<uint64_t> written;
    port.listen({.epochWritten = [&](uint64_t epoch) { written.push_back(epoch); }});
    port.start(1).wait(io.waitScope);
    KJ_REQUIRE(onLog(port, [](DurableLog& log) { return log.nodeEpoch; }) == 1);
    auto running = port.run().eagerlyEvaluate(nullptr);

    kj::Promise<void> opening = nullptr;  // the log's
    std::future<void> asked;
    onLog(port, [&](DurableLog&) {
      // They wait behind this one and are delivered in one turn.
      for (uint64_t epoch: {2, 3, 4}) port.setNodeEpoch(epoch);
      asked = laterOnLog(port, [&](DurableLog& log) {
        KJ_REQUIRE(log.registeredEpoch == 4 && log.nodeEpoch == 1 && log.epochChanging,
            "the log is still changing to the first of them");
        opening = log.setNodeEpoch(log.registeredEpoch).then([&log]() {
          KJ_REQUIRE(log.nodeEpoch == 4, "a waiter observes the latest registration");
        });
      });
    });
    asked.get();
    duringLog(port, [&](DurableLog&) { return kj::mv(opening); }).wait(io.waitScope);
    KJ_REQUIRE(written == std::vector<uint64_t>({1, 2, 4}) && !std::filesystem::exists(cache / "log"));
    KJ_REQUIRE(readFile(owner / "retained") == std::string(4096, 'a') &&
        readFile(partner / "retained") == std::string(4096, 'a'));
    KJ_REQUIRE(!std::filesystem::exists(cache / "cache.json") && std::filesystem::exists(cache / "format"));
    awaitDropped(4);
    put(image(first, "4.sqlite"));
    put(image(second, "5.sqlite"));
    onLog(port, [&](DurableLog& log) { log.dropDatabases(first); });
    awaitDropped(5);
    KJ_REQUIRE(!std::filesystem::exists(image(first, "")) && std::filesystem::exists(image(second, "5.sqlite")),
        "a deleted namespace took a neighbor's databases along");
    onLog(port, [&](DurableLog& log) { log.dropDatabases(); });
    awaitDropped(6);
    // A full disk is said by name, and not again and again.
    onLog(port, [&](DurableLog& log) {
      KJ_REQUIRE(diskFull(KJ_EXCEPTION(OVERLOADED, "write(fd): No space left on device")) &&
          !diskFull(KJ_EXCEPTION(FAILED, "write(fd): Input/output error")));
      std::vector<std::string> lines;
      auto line = std::exchange(log.hooks.line, [&](std::string entry) { lines.push_back(std::move(entry)); });
      for (int i = 0; i < 3; ++i) log.reportFullDisk("node");
      log.reportFullDisk("other");
      log.reportUploadsBehind(5);
      log.hooks.line = std::move(line);
      auto has = [&](size_t n, const std::string& part) { return lines.at(n).find(part) != std::string::npos; };
      KJ_REQUIRE(lines.size() == 3 && has(0, "\"event\":\"disk-full\"") && has(0, "\"node\":\"node\"") &&
          has(0, "\"freeBytes\"") && has(0, temp) && has(1, "\"node\":\"other\"") && !has(1, "\"freeBytes\"") &&
          has(2, "\"event\":\"uploads-behind\"") && has(2, "\"notUploadedBytes\":\"5\""), lines.size());
      auto& [logged, more] = log.repeated.at({"disk-full", "node"});
      KJ_REQUIRE(logged.has_value() && more == 2);
    });
    // At its start the node removes the journal of a term that a later one replaced.
    {
      auto records = kj::newDiskFilesystem()->getRoot().openSubdir(kj::Path::parse(owner.string().substr(1).c_str()),
          kj::WriteMode::MODIFY);
      const data::Database db{{first, second}, 0};
      auto journal = [&](data::Term term) { return owner / (data::ownerStem(db, term) + ".recovery"); };
      for (data::Term term: {3, 4}) {
        data::RecoveryJournal saved(*records, db, term);
        saved.registered({first, "tenant", state::NamespaceRegistration::CLASS, 1, 1});
        saved.published({db, {data::File::SMALL_LOG, 1, 1, term}});
      }
      for (auto& directory: {owner, partner}) std::ofstream(directory / ".kj-tmp.1.2.x") << "cut short";
      duringLog(port, [](DurableLog& log) { return log.restoreJournals().ignoreResult(); }).wait(io.waitScope);
      for (int i = 0; i < 400 && std::filesystem::exists(journal(3)); ++i) ::usleep(5000);
      KJ_REQUIRE(!std::filesystem::exists(journal(3)) && std::filesystem::exists(journal(4)) &&
          !std::filesystem::exists(owner / ".kj-tmp.1.2.x") && !std::filesystem::exists(partner / ".kj-tmp.1.2.x"));
    }

    KJ_REQUIRE(!running.poll(io.waitScope));
    onLog(port, [](DurableLog& log) {
      log.setNodeEpochHook([](uint64_t) { KJ_FAIL_REQUIRE("epoch installation failed"); });
    });
    port.setNodeEpoch(5);
    const auto failed = kj::runCatchingExceptions([&] { running.wait(io.waitScope); });
    KJ_REQUIRE(KJ_ASSERT_NONNULL(failed).getDescription().contains("epoch installation failed"));
  }

  // At most one word about an object waits for the node at one ownership of it, however much happens to the object.
  static void objectNews() {
    auto io = kj::setupAsyncIo();
    MembershipView membership;
    DurableLogPort port({.config = {}, .objectStore = false}, {}, io.provider->getTimer(), membership, {});
    std::vector<DurableLogPort::ObjectNews> heard;
    port.listen({.objectChanged = [&](const DurableLogPort::ObjectNews& news) { heard.push_back(news); }});
    const DurableLog::ObjectIdentity before{"namespace", "object", "tenant", 3, 7, 2};
    auto after = before;
    ++after.shardEpoch;
    onLog(port, [&](DurableLog& log) {
      log.alarmReportedHook(before, 100);
      log.facetDeletedHook(before, 4);
      log.actorResetHook(before, "FIRST");
      log.facetDeletedHook(before, 5);
      log.objectLocalHook(before, false);
      log.actorResetHook(before, "SECOND");
      log.alarmReportedHook(before, 0);
      log.alarmReportedHook(after, 200);
      log.objectLocalHook(after, true);
    });
    KJ_REQUIRE(heard.empty() && port.shared.news.size() == 2);
    io.waitScope.poll();
    KJ_REQUIRE(heard.size() == 2 && port.shared.news.empty());
    KJ_REQUIRE(heard[0].object.shardEpoch == 7 && heard[0].object.shard == 2 && heard[0].object.tenant == "tenant");
    KJ_REQUIRE(heard[0].deletedFacets == std::set<uint32_t>({4, 5}) && heard[0].reset == "SECOND" &&
        heard[0].alarmAtUnixMs == 0 && heard[0].local == false);
    KJ_REQUIRE(heard[1].object.shardEpoch == 8 && heard[1].alarmAtUnixMs == 200 && !heard[1].reset &&
        heard[1].deletedFacets.empty());
    onLog(port, [&](DurableLog& log) { log.alarmReportedHook(after, 300); });
    io.waitScope.poll();
    KJ_REQUIRE(heard.size() == 3 && heard[2].alarmAtUnixMs == 300);
  }

  // The release of the shards rests on the log having stopped: its answer comes after it, or "no answer" does in time.
  static void boundedStop() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-bounded-stop-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    ObjectStoreConfig store;
    store.backend = "directory";
    store.directory = std::filesystem::path(temp) / "store";
    store.endpoint = "unused";
    MembershipView membership;
    const auto port = [&](const char* node) {
      auto made = kj::heap<DurableLogPort>(DurableLog::Settings{node, "instance", std::filesystem::path(temp) / node, {}},
          store, clock, membership, std::shared_ptr<NodeLease>());
      made->start(1).wait(io.waitScope);
      return made;
    };
    const auto stopped = [](DurableLog& log) { return log.stopped; };
    {
      auto quiet = port("quiet");
      KJ_REQUIRE(quiet->stop(monotonicTimeMs()).wait(io.waitScope) && onLog(*quiet, stopped));
    }
    auto busy = port("busy");
    // The previous registration's journal drain is still in progress.
    kj::Own<kj::PromiseFulfiller<void>> finish;
    onLog(*busy, [&](DurableLog& log) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      finish = kj::mv(pair.fulfiller);
      log.epochChanging = true;
      log.epochChange.emplace(kj::mv(pair.promise).fork());
    });
    auto stop = busy->stop(monotonicTimeMs() + 1000);
    KJ_REQUIRE(onLog(*busy, stopped) && !stop.poll(io.waitScope), "from here on nothing is confirmed");
    const auto advance = [&](uint32_t ms) { clock.advanceTo(clock.now() + ms * kj::MILLISECONDS); io.waitScope.poll(); };
    advance(10000);
    KJ_REQUIRE(!stop.poll(io.waitScope), "the flush allowance follows the drain deadline");
    advance(1001);
    KJ_REQUIRE(!stop.wait(io.waitScope), "there is no answer, and that is the answer");
    // The log's own stop was not given up with the question.
    onLog(*busy, [&](DurableLog& log) {
      log.epochChanging = false;
      finish->fulfill();
      finish = nullptr;
    });
    busy->end.ask<void>(busy->shared.toLog, [](LogSide& side) {
      return KJ_ASSERT_NONNULL(side.stopping).addBranch();
    }).wait(io.waitScope);
    KJ_REQUIRE(busy->stop(monotonicTimeMs()).wait(io.waitScope) && onLog(*busy, stopped));

    // The end of a process that the log does not come to the end of.
    auto reading = port("reading");
    reading->shared.toLog->send([](LogSide& side) { ++side.ending; });
    stop = reading->stop(monotonicTimeMs());
    advance(9000);
    KJ_REQUIRE(!stop.poll(io.waitScope));
    advance(1001);
    KJ_REQUIRE(!stop.wait(io.waitScope) && !onLog(*reading, stopped), "the stop went past the end of a process");

    // A second stop waits for the first one, which waits for the end of a process.
    auto twice = port("twice");
    twice->shared.toLog->send([](LogSide& side) { ++side.ending; });
    auto once = twice->stop(monotonicTimeMs() + 60000), again = twice->stop(monotonicTimeMs() + 60000);
    KJ_REQUIRE(!once.poll(io.waitScope) && !again.poll(io.waitScope) && !onLog(*twice, stopped));
    twice->shared.toLog->send([](LogSide& side) {
      if (--side.ending == 0) KJ_IF_SOME(waiting, side.allEnded) waiting->fulfill();
    });
    KJ_REQUIRE(once.wait(io.waitScope) && again.wait(io.waitScope) && onLog(*twice, stopped));
  }

  // The lease of a membership epoch, by the tracker alone. TTL 5 s, interval 1 s.
  static void leaseTracker() {
    using V = LeaseTracker::Verdict;
    {
      LeaseTracker lease(5000, 1000);
      lease.begin(7);
      // Before its first success an epoch holds nothing, and nothing is fenced by asking.
      KJ_REQUIRE(lease.judge(7, 0).verdict == V::NOT_HELD && !lease.fenced(7));
      const auto first = lease.sent(7, 0, 0);
      KJ_REQUIRE(first != 0 && lease.judge(7, 10).verdict == V::WAIT && lease.judge(7, 10).untilMs == 1000);
      KJ_REQUIRE(lease.settled(first, true, 20));
      const auto held = lease.judge(7, 4999.9);
      KJ_REQUIRE(held.verdict == V::HELD && held.untilMs == 5000);
      // At S + T exactly the slot on the TTL (5000) has come and not gone out: that slot's own window, to 6000, is
      // all that is left; at its end, with nothing in flight, expired and fenced for good.
      const auto last = lease.judge(7, 5000);
      KJ_REQUIRE(last.verdict == V::WAIT && last.untilMs == 6000 && !lease.fenced(7));
      KJ_REQUIRE(lease.judge(7, 6000).verdict == V::EXPIRED && lease.fenced(7));
      KJ_REQUIRE(lease.sent(7, 6001, 5000) == 0, "a fenced epoch sends no heartbeat");
      KJ_REQUIRE(lease.judge(7, 6002).verdict == V::EXPIRED);
    }
    // Case 3: a boundary heartbeat in flight -- in time (renews), failed, successful after its end.
    for (const auto outcome : {"in-time", "failed", "after-end"}) {
      LeaseTracker lease(5000, 1000);
      lease.begin(8);
      KJ_REQUIRE(lease.settled(lease.sent(8, 0, 0), true, 5));
      for (double slot = 1000; slot < 5000; slot += 1000) lease.settled(lease.sent(8, slot, slot), false, slot + 900);
      // The slot on the TTL itself goes out a little late: its end stays slot + I.
      const auto boundary = lease.sent(8, 5000.2, 5000);
      const auto wait = lease.judge(8, 5000.5);
      KJ_REQUIRE(wait.verdict == V::WAIT && wait.untilMs == 6000, outcome);
      if (std::string_view(outcome) == "in-time") {
        KJ_REQUIRE(lease.settled(boundary, true, 5500));
        const auto renewed = lease.judge(8, 10000.1);
        KJ_REQUIRE(renewed.verdict == V::HELD && std::abs(renewed.untilMs - 10000.2) < 1e-6, outcome, renewed.untilMs);
        // The next slot on the TTL from the new D (10000) has come but not gone out: its window to 11000 is left.
        KJ_REQUIRE(lease.judge(8, 10000.2).verdict == V::WAIT && lease.judge(8, 11000).verdict == V::EXPIRED, outcome);
      } else if (std::string_view(outcome) == "failed") {
        KJ_REQUIRE(!lease.settled(boundary, false, 5500));
        KJ_REQUIRE(lease.judge(8, 5500).verdict == V::EXPIRED, outcome);
      } else {
        // Its end passed while it was in flight: no WAIT past 6000, and the success handled later renews nothing.
        KJ_REQUIRE(lease.judge(8, 6000).verdict == V::EXPIRED, outcome);
        KJ_REQUIRE(!lease.settled(boundary, true, 6000.1) && lease.lateSuccesses == 1, outcome);
        KJ_REQUIRE(lease.judge(8, 6001).verdict == V::EXPIRED, outcome);
      }
    }
    {
      // A heartbeat sent after the stall, for a slot beyond D + T, never holds an answer back, and its success after
      // the lapse does not revive the epoch.
      LeaseTracker lease(5000, 1000);
      lease.begin(9);
      KJ_REQUIRE(lease.settled(lease.sent(9, 0, 0), true, 1));
      const auto late = lease.sent(9, 9000, 9000);
      KJ_REQUIRE(late != 0 && !lease.settled(late, true, 9100) && lease.fenced(9));
      KJ_REQUIRE(lease.judge(9, 9200).verdict == V::EXPIRED);
    }
    {
      // Out of order: a newer success first; the older one handled after its end moves nothing back, and an old
      // failure does not expire an epoch that a newer heartbeat renewed.
      LeaseTracker lease(5000, 1000);
      lease.begin(10);
      KJ_REQUIRE(lease.settled(lease.sent(10, 0, 0), true, 1));
      const auto older = lease.sent(10, 1000, 1000), newer = lease.sent(10, 2000, 2000);
      KJ_REQUIRE(lease.settled(newer, true, 2050));
      // Times only go forward here (a reading that goes back fences, see below): S stays 2000, so held until 7000.
      KJ_REQUIRE(!lease.settled(older, true, 2060) && lease.judge(10, 2070).untilMs == 7000);
      const auto third = lease.sent(10, 3000, 3000), fourth = lease.sent(10, 4000, 4000);
      KJ_REQUIRE(lease.settled(fourth, true, 4010) && !lease.settled(third, false, 4020));
      KJ_REQUIRE(lease.judge(10, 8999).verdict == V::HELD && lease.judge(10, 9000).verdict == V::WAIT);
      KJ_REQUIRE(lease.judge(10, 10000).verdict == V::EXPIRED);
    }
    {
      // A heartbeat whose request was abandoned holds nothing back any more; a given-up PUT that reaches the store
      // later has no callback here at all.
      LeaseTracker lease(5000, 1000);
      lease.begin(11);
      KJ_REQUIRE(lease.settled(lease.sent(11, 0, 0), true, 1));
      const auto abandoned = lease.sent(11, 5000, 5000);
      KJ_REQUIRE(lease.judge(11, 5100).verdict == V::WAIT);
      lease.forget(abandoned);
      KJ_REQUIRE(lease.judge(11, 5200).verdict == V::EXPIRED);
    }
    {
      // Case 4: after a new epoch is registered, the old epoch's answers and fences touch nothing of it.
      LeaseTracker lease(5000, 1000);
      lease.begin(12);
      KJ_REQUIRE(lease.settled(lease.sent(12, 0, 0), true, 1));
      // In flight, and still within its own end, when the next epoch is registered: its success is the old epoch's.
      const auto old = lease.sent(12, 4500, 4500);
      lease.begin(13);
      KJ_REQUIRE(!lease.settled(old, true, 4700) && lease.judge(13, 4701).verdict == V::NOT_HELD && !lease.fenced(13));
      lease.fence(12, "late");
      KJ_REQUIRE(lease.judge(12, 4702).verdict == V::EXPIRED && !lease.fenced(13));
      KJ_REQUIRE(lease.settled(lease.sent(13, 4703, 4703), true, 4704) && lease.judge(13, 4705).verdict == V::HELD);
    }
    {
      // The slot on the TTL after two failed heartbeats, with the production default (TTL 15 s, interval 5 s) and the
      // conversions writeHeartbeat makes: the epoch's first heartbeat takes its send reading as its slot, every later
      // one the renewing slot plus the cadence's own distance (cadenceSlot), so the slot on the TTL is exactly D + T
      // while S, a send reading, is a little later. Neither the moment between S + T and that heartbeat going out, nor
      // the heartbeat in flight, may expire the epoch (report problem A).
      LeaseTracker lease(15000, 5000);
      lease.begin(1);
      KJ_REQUIRE(lease.settled(lease.sent(1, 1000.300, 1000.300), true, 1000.400));
      KJ_REQUIRE(lease.settled(lease.sent(1, 6000.904, lease.cadenceSlot(5000)), true, 6001.000));  // D 6000.300, S 6000.904
      KJ_REQUIRE(!lease.settled(lease.sent(1, 11000.801, lease.cadenceSlot(5000)), false, 11010));
      KJ_REQUIRE(!lease.settled(lease.sent(1, 16000.502, lease.cadenceSlot(10000)), false, 16010));
      // S + T = 21000.904: the slot on the TTL (21000.300) has come, its heartbeat not gone out yet.
      const auto waiting = lease.judge(1, 21000.950);
      KJ_REQUIRE(waiting.verdict == V::WAIT && std::abs(waiting.untilMs - 26000.300) < 1e-6, waiting.untilMs);
      const auto boundary = lease.sent(1, 21001.200, lease.cadenceSlot(15000));
      KJ_REQUIRE(boundary != 0 && lease.judge(1, 21001.500).verdict == V::WAIT);
      KJ_REQUIRE(lease.settled(boundary, true, 21050) && lease.judge(1, 26000).verdict == V::HELD && !lease.fenced(1));
      // The same heartbeat never sent: the epoch expires at that slot's end, not before.
      LeaseTracker silent(15000, 5000);
      silent.begin(2);
      KJ_REQUIRE(silent.settled(silent.sent(2, 1000.300, 1000.300), true, 1000.400));
      KJ_REQUIRE(silent.judge(2, 16000.299).verdict == V::HELD && silent.judge(2, 16000.400).verdict == V::WAIT);
      KJ_REQUIRE(silent.judge(2, 21000.299).verdict == V::WAIT && silent.judge(2, 21000.300).verdict == V::EXPIRED);
    }
    {
      // slotFor, the computation writeHeartbeat uses, with jittered readings: the renewing heartbeat's send reading is
      // 0.604 ms after its slot and the one on the TTL is read 0.890 ms late, the one later than the other. Its slot
      // must still be D + T exactly (a slot from the readings, sent - late, lands 0.006 ms past it and never qualifies).
      LeaseTracker lease(15000, 5000);
      lease.begin(3);
      KJ_REQUIRE(lease.slotFor(true, 1000.300, 0.000, 0) == 1000.300, "an epoch's first heartbeat takes its reading");
      KJ_REQUIRE(lease.settled(lease.sent(3, 1000.300, lease.slotFor(false, 1000.300, 0, 0)), true, 1000.400));
      KJ_REQUIRE(lease.settled(lease.sent(3, 6000.904, lease.slotFor(true, 6000.904, 0.600, 5000)), true, 6001.000));
      // The distances are counted from the renewing heartbeat's own slot (writeHeartbeat: due - lastHeartbeatOkDue).
      KJ_REQUIRE(!lease.settled(lease.sent(3, 11000.801, lease.slotFor(true, 11000.801, 0.497, 5000)), false, 11010));
      KJ_REQUIRE(!lease.settled(lease.sent(3, 16000.950, lease.slotFor(true, 16000.950, 0.646, 10000)), false, 16010));
      const auto slot = lease.slotFor(true, 21001.200, 0.890, 15000);
      KJ_REQUIRE(std::abs(slot - 21000.300) < 1e-6, slot);
      const auto boundary = lease.sent(3, 21001.200, slot);
      KJ_REQUIRE(lease.judge(3, 21001.500).verdict == V::WAIT, "the heartbeat on the TTL must keep the answer back");
      KJ_REQUIRE(lease.settled(boundary, true, 21050) && lease.judge(3, 26000).verdict == V::HELD);
    }
    {
      // A clock that cannot be read, or goes back, fences.
      LeaseTracker unread(5000, 1000), back(5000, 1000);
      unread.begin(1);
      KJ_REQUIRE(unread.settled(unread.sent(1, 0, 0), true, 1));
      KJ_REQUIRE(unread.judge(1, -1).verdict == V::EXPIRED && unread.fenced(1));
      back.begin(1);
      KJ_REQUIRE(back.settled(back.sent(1, 100, 100), true, 101) && back.judge(1, 200).verdict == V::HELD);
      KJ_REQUIRE(back.judge(1, 150).verdict == V::EXPIRED && back.fenced(1));
    }
  }

  // ---- The log's sessions with its peers (DurableLogPeers) ----
  // Calls `func` with the log's side on its thread, after everything that was sent to it so far, and waits for it. The
  // control loop makes no turn meanwhile.
  template <typename Func>
  static decltype(auto) onSide(DurableLogPort& port, Func func) {
    using Task = std::packaged_task<std::invoke_result_t<Func&, LogSide&>(LogSide&)>;
    auto task = new Task(std::move(func));
    auto result = task->get_future();
    port.shared.toLog->send([](LogSide& side, uintptr_t address) {
      const std::unique_ptr<Task> task(reinterpret_cast<Task*>(address));
      task->operator()(side);
    }, reinterpret_cast<uintptr_t>(task));
    return result.get();
  }
  static void cancelServingOpen(DurableLogPort& port, const std::string& space) {
    port.dataControl->serving->deleted(space);
  }

  static void coldChain(DurableLogPort& port, const data::Shard& shard) {
    // No grant or takeover has been attempted. The first listing can
    // refuse the shard before there is a proposal to observe.
    auto& node = *port.dataControl;
    KJ_REQUIRE(node.waits != nullptr, "missing cold shard observer");
    using Chain = data::ShardWaitTracker::Chain;
    node.waits->observeChain(shard, Chain::DAMAGED);
    KJ_REQUIRE(node.dataState().damaged == std::vector{shard});
    node.waits->observeChain(shard, Chain::EXHAUSTED);
    auto state = node.dataState();
    KJ_REQUIRE(state.damaged.empty() && state.exhausted == std::vector{shard});
    node.waits->observeChain(shard, Chain::HEALTHY);
    KJ_REQUIRE(node.dataState().exhausted.empty());
  }

  static data::IncomingStop partnerNotice(DurableLogPort& port, data::Member owner,
      data::Member sender, std::weak_ptr<const uint8_t> socket) {
    auto& peers = port.dataControl->peers;
    auto peer = port.dataPeer(sender.nodeId).value();
    KJ_REQUIRE(peer.epoch == sender.nodeEpoch);
    return {{peers.bucket(), owner, peers.ticket(owner)}, peer,
        port.registrations.pair(owner.nodeId, sender.nodeId), socket, {}};
  }

  static data::ControlPeers::StopWatch watchStops(DurableLogPort& port, data::Member owner,
      data::ControlPeers::Stop receive) {
    return port.dataControl->peers.watchStops(owner, std::move(receive));
  }

  // Observe the worker's published index. An additional marker read is
  // no guarantee that an earlier page of discards has reached disk.
  static bool idleJournal(DurableLogPort& port, uint64_t uploaded) {
    return onSide(port, [uploaded](LogSide& side) {
      auto page = side.log.partnerQueue().view->recover({}, {}, 3);
      if (!page.next.empty() || page.positions.size() != 2) return false;
      for (auto& row: page.positions) {
        if (row.uploadedThrough != uploaded || row.notifiedThrough ||
            row.firstRetained != (uploaded ? 0 : 1)) return false;
      }
      return true;
    });
  }

  static void selectFixtureGeneration(DurableLogPort& port) {
    onSide(port, [](LogSide& side) {
      KJ_REQUIRE(bool(side.dataSessions));
      side.dataSessions->binding->generation = INTER_NODE_GENERATION;
    });
  }

  // For something that needs turns of the log's loop. This one goes on meanwhile.
  static kj::Promise<void> duringSide(DurableLogPort& port, std::function<kj::Promise<void>(LogSide&)> func) {
    auto held = kj::heap(std::move(func));
    const auto address = reinterpret_cast<uintptr_t>(held.get());
    return port.end.ask<void>(port.shared.toLog, [](LogSide& side, uintptr_t address) {
      return (*reinterpret_cast<std::function<kj::Promise<void>(LogSide&)>*>(address))(side);
    }, address).attach(kj::mv(held));
  }
  // Turns this loop until `done`.
  template <typename Done>
  static void waitUntil(kj::AsyncIoContext& io, Done done, const char* what) {
    for (const auto until = monotonicTimeMs() + 10000; !done();) {
      KJ_REQUIRE(monotonicTimeMs() < until, what);
      io.provider->getTimer().afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
    }
  }
  // A key file of the cluster. Each key's secret is its digit, 64 times.
  static void writePeerKeys(const std::filesystem::path& path, std::vector<std::pair<std::string, char>> keys) {
    // Another file each time: a node notices a change by the file's identity and size.
    const auto staging = path.string() + ".new";
    {
      std::ofstream out(staging, std::ios::binary | std::ios::trunc);
      out << "{\"keys\":[";
      for (size_t i = 0; i < keys.size(); ++i) {
        out << (i ? "," : "") << "{\"id\":\"" << keys[i].first << "\",\"secret\":\"" << std::string(64, keys[i].second)
            << "\"}";
      }
      out << "]}";
    }
    std::filesystem::permissions(staging, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    std::filesystem::rename(staging, path);
  }
  struct PeerTestIngress final: SelectedIngressOwner {
    void observeForwardingRefusals(uint64_t) override {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response&) override {
      KJ_FAIL_REQUIRE("unexpected public HTTP request in durable peer test");
    }
    kj::Promise<void> requestSelected(std::shared_ptr<const SelectedIngressRequest>, kj::HttpMethod method,
        kj::StringPtr url, const kj::HttpHeaders& headers, kj::AsyncInputStream& body, Response& response) override {
      return request(method, url, headers, body, response);
    }
  };

  // The production forwarding listener hands sessions to the log's loop.
  // CONTROL runs on the test thread.
  struct PeerNode {
    PeerNode(kj::AsyncIoContext& io, std::string nodeId, const std::filesystem::path& keys, uint32_t windowMs = 30000,
        uint64_t pendingHandshakes = PEER_PENDING_HANDSHAKES_MAX)
        : id(std::move(nodeId)), timer(io.provider->getTimer()), auth({keys.string(), windowMs}, id, timer),
          budget(std::make_shared<PeerInboundSessionBudget>(4, pendingHandshakes, 1000)),
          factory(bytes, tableBuilder, capnp::HttpOverCapnpFactory::LEVEL_2), table(tableBuilder.build()),
          forwarding(*io.lowLevelProvider, ingress, factory, routing,
              std::make_unique<NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"), 1, {}, sockets, memory,
              nullptr, {}, ForwardingPeerConfig{
                .memberDirectory = &directory,
                .peerAuth = &auth,
                .inboundBudget = budget,
                .purposeRouter = router,
                .peerInvocationMailbox = std::make_shared<PeerInvocationMailbox>(),
                .createPeerControl = [] { return v1::rpc::PeerControl::Client(nullptr); },
              }),
          accepting(forwarding.run(timer).eagerlyEvaluate(nullptr)) {}
    std::string address() { return "127.0.0.1:" + std::to_string(forwarding.peerPort()); }
    void open(kj::AsyncIoContext& io, const std::filesystem::path& directory, const MemberTable& members,
        const ObjectStoreConfig& store, const state::Bucket& bucket, uint64_t epoch,
        data::test::ListenerControls* controls = nullptr, DurableLogConfig config = {}) {
      std::filesystem::create_directories(directory);
      lease = std::make_shared<NodeLease>(60000, 5000, leaseClock);
      lease->begin(epoch);
      KJ_REQUIRE(lease->settled(lease->sent(epoch, false, 0, 0), true));
      port = kj::heap<DurableLogPort>(DurableLog::Settings{id, "instance-" + id, directory, config}, store, timer, members,
          lease, DurableLogPort::PeerSessions{&auth, 0, sockets});
      fixture = data::bindListenerPort(io, *port, store, bucket, id, epoch, controls);
    }

    const std::string id;
    double (*leaseClock)() = leaseClockMs;
    std::shared_ptr<NodeLease> lease;
    kj::Timer& timer;
    PeerAuth auth;
    const std::shared_ptr<InvocationSocketBudget> sockets = std::make_shared<InvocationSocketBudget>(1024);
    const std::shared_ptr<PeerInboundSessionBudget> budget;
    const std::shared_ptr<PeerPurposeRouter> router = std::make_shared<PeerPurposeRouter>();
    capnp::ByteStreamFactory bytes;
    kj::HttpHeaderTable::Builder tableBuilder;
    capnp::HttpOverCapnpFactory factory;
    const kj::Own<const kj::HttpHeaderTable> table;
    IngressRoutingPublication routing;
    MemberDirectoryPublication directory;
    const std::shared_ptr<NativeExecutionByteBudget> memory = std::make_shared<NativeExecutionByteBudget>(64u << 20);
    PeerTestIngress ingress;
    ForwardingLoops forwarding;
    kj::Promise<void> accepting;
    kj::Own<void> fixture;
    kj::Own<DurableLogPort> port;
  };
  struct PeerStore;
  static void openPeers(kj::AsyncIoContext& io, PeerNode& a, PeerNode& b, const std::filesystem::path& directory,
      const PeerStore& server) {
    const auto& store = server.config;
    const auto& bucket = server.bucket;
    MemberTable members;
    members.members["a"] = {.id = "a", .address = a.address(), .epoch = "7", .startedAtUnixMs = 0,
        .instance = "instance-a", .interNodeGeneration = INTER_NODE_GENERATION};
    members.members["b"] = {.id = "b", .address = b.address(), .epoch = "9", .startedAtUnixMs = 0,
        .instance = "instance-b", .interNodeGeneration = INTER_NODE_GENERATION};
    members.heldEpochs = {"7"};
    a.open(io, directory / "a", members, store, bucket, 7);
    members.heldEpochs = {"9"};
    b.open(io, directory / "b", members, store, bucket, 9);
  }
  // A CONNECT to a peer's log that `signer` signed, and the connection if it was accepted.
  struct Connected {
    uint32_t status;
    kj::Own<kj::NetworkAddress> address;
    kj::Own<kj::HttpClient> client;
    kj::Own<kj::AsyncIoStream> connection;
  };
  static kj::Promise<Connected> connectPeer(kj::AsyncIoContext& io, const kj::HttpHeaderTable& table, PeerAuth& signer,
      std::string target, std::string address, std::string protocol = "2") {
    auto parsed = co_await io.provider->getNetwork().parseAddress(address.c_str());
    auto client = kj::newHttpClient(io.provider->getTimer(), table, *parsed);
    kj::HttpHeaders headers(table);
    headers.addPtrPtr("X-Coworkerd-Peer-Protocol", protocol.c_str());
    headers.addPtrPtr("X-Coworkerd-Peer-Purpose", PEER_PURPOSE_DURABLE_LOG);
    signer.signConnect(headers, target, 0);
    auto tunnel = client->connect("coworkerd-peer", headers, {});
    const auto status = co_await kj::mv(tunnel.status);
    co_return Connected{status.statusCode, kj::mv(parsed), kj::mv(client), kj::mv(tunnel.connection)};
  }
  static kj::Promise<void> notifyPeer(PeerNode& a, uint64_t at = 71000) {
    return a.port->notifyOwner({"a", 7}, {"b", 9}, at);
  }

  // Signed CONNECT sessions carry registered data RPCs between the log loops.
  // CONTROL checks the identity and receives the authenticated stop notice.
  static void peerSessions() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-peer-sessions-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const std::filesystem::path dir(temp);
    auto io = kj::setupAsyncIo();
    auto& ws = io.waitScope;
    auto& timer = io.provider->getTimer();
    writePeerKeys(dir / "a.json", {{"k1", '1'}});
    writePeerKeys(dir / "b.json", {{"k1", '1'}});
    writePeerKeys(dir / "c.json", {{"k9", '9'}});
    PeerStore server(io);
    PeerNode a(io, "a", dir / "a.json"), b(io, "b", dir / "b.json", 150);
    PeerAuth stranger({(dir / "c.json").string(), 30000}, "c", timer);
    openPeers(io, a, b, dir, server);
    const auto connect = [&](PeerAuth& signer, std::string protocol = "2") {
      return connectPeer(io, *a.table, signer, "b", b.address(), protocol).wait(ws);
    };
    using Counts = std::tuple<uint64_t, uint64_t, uint64_t>;
    const auto inbound = [&]() {
      const auto budget = b.budget->snapshot();
      return Counts(budget.pendingHandshakes, budget.activeSessions,
          b.sockets->snapshot().owned(InvocationSocket::PEER_INBOUND));
    };

    // Until the log has registered, the listener answers a CONNECT for it with 503.
    KJ_REQUIRE(connect(a.auth).status == 503);
    waitUntil(io, [&] { return inbound() == Counts(0, 0, 0); }, "the listener kept a refused handshake");
    a.port->start(7, a.router).wait(ws);
    b.port->start(9, b.router).wait(ws);
    KJ_REQUIRE(connect(stranger).status == 401);
    KJ_REQUIRE(b.auth.json().find("\"unknown-key\":1") != std::string::npos, b.auth.json().c_str());
    KJ_REQUIRE(connect(a.auth, "3").status == 409);
    KJ_REQUIRE(b.port->fences.empty(), "a refused session has a fence");
    {
      auto live = connect(a.auth);
      KJ_REQUIRE(live.status == 200 && b.port->fences.size() == 1);
      KJ_REQUIRE(inbound() == Counts(0, 1, 1), std::get<0>(inbound()), std::get<1>(inbound()), std::get<2>(inbound()));
    }
    waitUntil(io, [&] { return b.port->fences.empty() && inbound() == Counts(0, 0, 0); },
        "what a session holds is not given back when it ends");

    settle(*a.port, ws);
    settle(*b.port, ws);
    std::vector<uint64_t> received;
    auto watch = watchStops(*b.port, {"b", 9}, [&](data::Member sender, std::optional<uint64_t> deadline) {
      KJ_REQUIRE(sender.nodeId == "a" && sender.nodeEpoch == 7 && deadline.has_value());
      received.push_back(*deadline);
    });
    const auto sessions = [](PeerNode& peer) {
      return onSide(*peer.port, [](LogSide& side) { return side.peers->json(); });
    };
    const auto opened = [](uint64_t attempts, uint64_t successes, uint64_t disconnects) {
      return "{\"b\":{\"connected\":true,\"connecting\":false,\"connectAttempts\":" + std::to_string(attempts) +
          ",\"successfulConnections\":" + std::to_string(successes) + ",\"disconnects\":" +
          std::to_string(disconnects) + "}}";
    };
    notifyPeer(a).wait(ws);
    notifyPeer(a, 72000).wait(ws);
    KJ_REQUIRE(received == std::vector<uint64_t>({71000, 72000}));
    KJ_REQUIRE(sessions(a) == opened(1, 1, 0), sessions(a).c_str());
    KJ_REQUIRE(inbound() == Counts(0, 1, 1));
    onSide(*b.port, [](LogSide& side) {
      auto& peers = *side.peers;
      auto full = peers.holdDataCall("a", DurableLogPeers::MAX_BYTES_PER_NODE);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { peers.holdDataCall("a", 1); }) != kj::none);
      KJ_REQUIRE(peers.fromPeers->calls == 1 && peers.fromPeers->bytes == DurableLogPeers::MAX_BYTES_PER_NODE);
      full = nullptr;
      KJ_REQUIRE(peers.fromPeers->calls == 0 && peers.fromPeers->bytes == 0);
    });
    // A key that leaves the key file ends the sessions that it signed, windowMs after it left. The owner lets its
    // session go, and the peer gives back what the session held.
    writePeerKeys(dir / "b.json", {{"k2", '2'}});
    KJ_REQUIRE(b.auth.checkReload());
    KJ_REQUIRE(b.auth.json().find("\"retiringKeys\":1") != std::string::npos, b.auth.json().c_str());
    // PeerAuth::run advances the retirements once a second; here the test does, until k1's has come. A fixed delay
    // is no measure of it: the loop's timer reads the clock only when the loop waits, so a delay counted from a stale
    // reading can end before windowMs has passed on the clock the retirement is due by.
    waitUntil(io, [&] {
      b.auth.advanceRetirements();
      return b.auth.json().find("\"retiringKeys\":0") != std::string::npos;
    }, "a key that left the key file does not retire");
    waitUntil(io, [&] { return sessions(a).find("\"disconnects\":1") != std::string::npos; },
        "the session of a retired key goes on");
    KJ_REQUIRE(onSide(*a.port, [](LogSide& side) { return side.peers->states.at("b").connection == kj::none; }),
        "the owner keeps a session that has ended");
    waitUntil(io, [&] { return b.port->fences.empty() && inbound() == Counts(0, 0, 0); },
        "what a retired session holds is not given back");
    KJ_REQUIRE(b.auth.json().find("\"retiredSessions\":1") != std::string::npos, b.auth.json().c_str());

    // The owner's next session is signed with its new key.
    KJ_REQUIRE(kj::runCatchingExceptions([&] { notifyPeer(a).wait(ws); }) != kj::none);
    KJ_REQUIRE(received.size() == 2);
    writePeerKeys(dir / "a.json", {{"k2", '2'}});
    KJ_REQUIRE(a.auth.checkReload());
    notifyPeer(a, 73000).wait(ws);
    KJ_REQUIRE(received.size() == 3 && received.back() == 73000);
    KJ_REQUIRE(sessions(a) == opened(3, 2, 1), sessions(a).c_str());

    // The peer goes. So does the owner's session, and nothing of either remains.
    b.port = nullptr;
    KJ_REQUIRE(b.router->ownerFor(PEER_PURPOSE_DURABLE_LOG) == nullptr, "a log that has gone still takes sessions");
    waitUntil(io, [&] { return sessions(a).find("\"disconnects\":2") != std::string::npos; }, "the peer's end is not seen");
    KJ_REQUIRE(onSide(*a.port, [](LogSide& side) { return side.peers->states.at("b").connection == kj::none; }),
        "the owner keeps a session that has ended");
    waitUntil(io, [&] { return inbound() == Counts(0, 0, 0); }, "a peer that has gone holds its sessions");

    // Once the registration goes away a fresh CONNECT is refused.
    KJ_REQUIRE(connect(a.auth).status == 503);
    const auto attempts = [&]() {
      return onSide(*a.port, [](LogSide& side) { return side.peers->states.at("b").connectAttempts; });
    };
    const auto before = attempts();
    std::string refusal;
    KJ_IF_SOME(error, kj::runCatchingExceptions([&] { notifyPeer(a).wait(ws); })) {
      refusal = error.getDescription().cStr();
    }
    KJ_REQUIRE(refusal.find("statusCode = 503") != std::string::npos && attempts() == before + 1,
        refusal.c_str(), before, attempts());
    waitUntil(io, [&] { return inbound() == Counts(0, 0, 0); }, "the listener kept a refused handshake");
  }

  // While the log stands still, no more of the node's pending handshakes wait for it than its inbox holds: the others
  // are closed, and the peers dial again. The acceptor checks the node's pending budget before reading a CONNECT.
  // A session that the log takes is counted as an active one and as a descriptor while it lives.
  static void peerInbox() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-peer-inbox-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const std::filesystem::path dir(temp);
    auto io = kj::setupAsyncIo();
    auto& ws = io.waitScope;
    writePeerKeys(dir / "keys.json", {{"k1", '1'}});
    PeerAuth owner({(dir / "keys.json").string(), 30000}, "a", io.provider->getTimer());
    const auto standing = [&](uint64_t pendingHandshakes, uint32_t dials, uint32_t closed, uint64_t budgetRefused) {
      PeerStore server(io);
      PeerNode b(io, "b", dir / "keys.json", 30000, pendingHandshakes);
      MemberTable members;
      members.heldEpochs = {"9"};
      members.members["b"] = {.id = "b", .address = b.address(), .epoch = "9", .startedAtUnixMs = 0,
          .instance = "instance-b", .interNodeGeneration = INTER_NODE_GENERATION};
      b.open(io, dir / std::to_string(pendingHandshakes), members, server.config, server.bucket, 9);
      b.port->start(9, b.router).wait(ws);
      std::atomic<bool> go = false;
      KJ_DEFER(go = true);
      b.port->shared.toLog->send([](LogSide&, uintptr_t go) {
        while (!reinterpret_cast<std::atomic<bool>*>(go)->load()) ::usleep(1000);
      }, reinterpret_cast<uintptr_t>(&go));
      std::vector<Connected> accepted;
      uint32_t closedSeen = 0;
      kj::Vector<kj::Promise<void>> dialing;
      for (uint32_t i = 0; i < dials; ++i) {
        dialing.add(connectPeer(io, *b.table, owner, "b", b.address()).then([&](Connected connected) {
          KJ_REQUIRE(connected.status == 200, connected.status);
          accepted.push_back(kj::mv(connected));
        }, [&](kj::Exception&&) { ++closedSeen; }).eagerlyEvaluate(nullptr));
      }
      const auto waiting = dials - closed;
      waitUntil(io, [&] { return closedSeen == closed && b.budget->snapshot().pendingHandshakes == waiting; },
          "the handshakes were not judged");
      io.provider->getTimer().afterDelay(20 * kj::MILLISECONDS).wait(ws);
      KJ_REQUIRE(closedSeen == closed && accepted.empty(), closedSeen, accepted.size());
      const auto pending = b.budget->snapshot();
      KJ_REQUIRE(pending.pendingHandshakes == waiting && pending.refused == budgetRefused,
          pending.pendingHandshakes, pending.refused);
      go = true;
      waitUntil(io, [&] { return accepted.size() == waiting; }, "the sessions that waited were not taken");
      const auto budget = b.budget->snapshot();
      const auto descriptors = b.sockets->snapshot().owned(InvocationSocket::PEER_INBOUND);
      KJ_REQUIRE(budget.pendingHandshakes == 0 && budget.activeSessions == waiting && descriptors == waiting,
          budget.pendingHandshakes, budget.activeSessions, descriptors);
      accepted.clear();
      waitUntil(io, [&] {
        const auto budget = b.budget->snapshot();
        return budget.activeSessions == 0 && budget.pendingHandshakes == 0 &&
            b.sockets->snapshot().owned(InvocationSocket::PEER_INBOUND) == 0;
      }, "sessions that ended are counted");
    };
    // The node's bound is below the inbox's, and then the inbox's below the node's.
    standing(4, 6, 2, 2);
    standing(PEER_PENDING_HANDSHAKES_MAX, DurableLogPeers::WAITING_SESSIONS + 8, 8, 0);
  }

  // Tear down a signed session with a registered call waiting on CONTROL.
  static void peerSessionsEnd() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-peer-sessions-end-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const std::filesystem::path dir(temp);
    auto io = kj::setupAsyncIo();
    auto& ws = io.waitScope;
    writePeerKeys(dir / "keys.json", {{"k1", '1'}});
    {
      PeerStore server(io);
      PeerNode a(io, "a", dir / "keys.json"), b(io, "b", dir / "keys.json");
      openPeers(io, a, b, dir, server);
      a.port->start(7, a.router).wait(ws);
      b.port->start(9, b.router).wait(ws);
      settle(*a.port, ws);
      settle(*b.port, ws);
      auto watch = watchStops(*b.port, {"b", 9}, [](data::Member, std::optional<uint64_t>) {});
      notifyPeer(a).wait(ws);
      auto pending = notifyPeer(a, 72000).eagerlyEvaluate(nullptr);
      // The receiver has already identified the caller. Keep CONTROL still
      // until LOG owns the second call and its inbound credit.
      const auto until = monotonicTimeMs() + 5000;
      while (!onSide(*b.port, [](LogSide& side) { return side.peers->fromPeers->calls; })) {
        KJ_REQUIRE(monotonicTimeMs() < until, "the registered call did not arrive");
        ::usleep(1000);
      }
      b.port = nullptr;
      waitUntil(io, [&] {
        return onSide(*a.port, [](LogSide& side) {
          const auto found = side.peers->states.find("b");
          return found == side.peers->states.end() || found->second.connection == kj::none;
        });
      }, "the owner keeps a session that has ended");
      KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(ws); }) != kj::none);
      a.port = nullptr;
      waitUntil(io, [&] {
        const auto budget = b.budget->snapshot();
        return budget.activeSessions == 0 && budget.pendingHandshakes == 0 &&
            b.sockets->snapshot().owned(InvocationSocket::PEER_INBOUND) == 0 &&
            a.sockets->snapshot().owned(InvocationSocket::PEER_OUTBOUND) == 0;
      }, "something of the sessions remains");
    }
  }

  // What one thread made, uses and destroys alone.
  struct OneThreadOnly {
    explicit OneThreadOnly(std::atomic<uint32_t>& alive): alive(alive) { ++alive; }
    ~OneThreadOnly() noexcept(false) { check(); --alive; }
    void check() const { KJ_ASSERT(home == std::this_thread::get_id(), "another thread's"); }
    const std::thread::id home = std::this_thread::get_id();
    std::atomic<uint32_t>& alive;
  };
  // Log tasks complete immediately, later, or only release their state at shutdown.
  static kj::Promise<void> ownedCall(std::atomic<uint32_t>& held, kj::Promise<void> wait) {
    OneThreadOnly call(held);
    co_await kj::mv(wait);
    call.check();
  }
  static kj::Own<DurableLogPort> busyPort(const std::filesystem::path& directory, kj::Timer& timer, std::atomic<uint32_t>& held,
      DurableLogConfig config = {}) {
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = directory / "store"; store.endpoint = "unused";
    MembershipView membership;
    membership.heldEpochs.insert("1");
    auto port = kj::heap<DurableLogPort>(DurableLog::Settings{"node", "instance", directory, config}, store, timer,
        membership, std::shared_ptr<NodeLease>());
    port->shared.toLog->send([](LogSide& side, uintptr_t address) {
      auto& held = *reinterpret_cast<std::atomic<uint32_t>*>(address);
      side.commands.add([](LogSide& side, std::atomic<uint32_t>& held) -> kj::Promise<void> {
        OneThreadOnly own(held);
        auto never = ownedCall(held, kj::NEVER_DONE);
        for (;;) {
          auto later = ownedCall(held, side.timer.afterDelay(1 * kj::MILLISECONDS));
          ownedCall(held, kj::READY_NOW).detach([](kj::Exception&&) {});
          co_await later;
          own.check();
        }
      }(side, held).catch_([](kj::Exception&&) {}));
    }, reinterpret_cast<uintptr_t>(&held));
    return port;
  }

  // Either side goes with entries, questions and answers under way in both directions. Each half is destroyed on its
  // own thread, and nothing of it remains.
  static void logEndsInFlight() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-in-flight-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    const std::string ns(64, '1');
    const DurableLog::ObjectIdentity object{ns, std::string(64, '2'), "tenant", 1, 1, 0};
    uint32_t answered = 0, refused = 0, news = 0;
    for (uint32_t round = 0; round < 60; ++round) {
      std::atomic<uint32_t> held = 0;
      const auto directory = std::filesystem::path(temp) / std::to_string(round);
      auto port = busyPort(directory, timer, held);
      port->listen({.objectChanged = [&](const DurableLogPort::ObjectNews&) { ++news; }});
      kj::Vector<kj::Promise<void>> asked;
      std::vector<kj::Own<void>> connections;
      const auto ask = [&](auto promise) {
        asked.add(promise.then([&answered, own = kj::heap<OneThreadOnly>(held)](auto&&...) { ++answered; },
            [&refused](kj::Exception&&) { ++refused; }));
      };
      port->start(1).then([&answered]() { ++answered; }, [&refused](kj::Exception&&) { ++refused; }).wait(io.waitScope);
      kj::Maybe<kj::Promise<void>> taken;
      for (uint32_t i = 0; i < 20; ++i) {
        ask(port->memoryJson(0, 0));
        ask(port->stateJson("null"));
        ask(port->reserveObject(object, 1, "d0-1", 1, ""));
        connections.push_back(port->holdConnection(object, "d0-1", 1));
        port->setMembers({.heldEpochs = {"1"}});
        port->shared.toLog->send([](LogSide& side, uint32_t shard) {
          side.log.facetDeletedHook({"namespace", "object", "tenant", 1, 1, 0}, shard);
          side.log.hooks.line("in flight");
        }, i);
        if (round % 5 == 1) io.waitScope.poll(i % 4);
        // Some rounds end once the log has taken the questions up to a point and its answers to them have come back:
        // up to a point, not for a time, because the log's loop may get its turns late.
        if (round % 5 == 2 && i == round % 7 * 3) taken = port->end.ask<void>(port->shared.toLog, [](LogSide&) {
          return kj::Promise<void>(kj::READY_NOW);
        });
      }
      KJ_IF_SOME(promise, taken) promise.wait(io.waitScope);
      if (round % 5 == 3) {
        port->shared.toLog->send([](LogSide& side) { side.failed.fulfiller->reject(KJ_EXCEPTION(FAILED, "enough")); });
        if (round % 2) port->run().catch_([](kj::Exception&&) {}).wait(io.waitScope);
      }
      if (round % 2) { asked.clear(); connections.clear(); }
      port = nullptr;
      for (auto& promise : asked) promise.wait(io.waitScope);
      connections.clear();
      asked.clear();
      KJ_REQUIRE(held == 0, "something was left behind", round, held.load());
    }
    KJ_REQUIRE(answered > 100 && refused > 100 && news > 0, "no round met what it is for", answered, refused, news);

    // A line that the log writes just before its end, while the control loop does not turn, is written all the same.
    std::atomic<uint32_t> held = 0;
    auto port = busyPort(std::filesystem::path(temp) / "last", timer, held);
    port->start(1).wait(io.waitScope);
    std::atomic<bool> written = false;
    port->shared.toLog->send([](LogSide& side, uintptr_t written) {
      side.log.hooks.line("the last line");
      reinterpret_cast<std::atomic<bool>*>(written)->store(true);
    }, reinterpret_cast<uintptr_t>(&written));
    while (!written) ::usleep(1000);
    std::ostringstream out;
    auto* const before = std::cout.rdbuf(out.rdbuf());
    KJ_DEFER(std::cout.rdbuf(before));
    port = nullptr;
    KJ_REQUIRE(out.str().find("the last line") != std::string::npos, out.str().c_str());
  }

  // When the log cannot go on, the node hears why and ends (it waits for run()). Nobody waits for an answer for ever.
  static void logCannotGoOn() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-fails-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    const auto failure = [&](kj::Promise<void> promise) -> std::string {
      KJ_IF_SOME(error, kj::runCatchingExceptions([&]() { promise.wait(io.waitScope); })) return error.getDescription().cStr();
      return {};
    };
    std::atomic<uint32_t> held = 0;
    auto port = busyPort(temp, io.provider->getTimer(), held);
    port->start(1).wait(io.waitScope);
    auto running = port->run();
    auto waiting = port->end.ask<void>(port->shared.toLog, [](LogSide&) { return kj::Promise<void>(kj::NEVER_DONE); });
    settle(*port, io.waitScope);
    KJ_REQUIRE(held > 0 && !running.poll(io.waitScope) && !waiting.poll(io.waitScope));
    onLog(*port, [](DurableLog& log) {
      log.setNodeEpochHook([](uint64_t) { KJ_FAIL_REQUIRE("the epoch's log cannot be opened"); });
    });
    port->setNodeEpoch(2);
    const std::string reason = "the epoch's log cannot be opened";
    KJ_REQUIRE(failure(kj::mv(running)).ends_with(reason));
    KJ_REQUIRE(failure(kj::mv(waiting)).ends_with(reason), "the question that was open has another reason");
    KJ_REQUIRE(failure(port->stop(monotonicTimeMs()).ignoreResult()).ends_with(reason), "a later question has another reason");
    port->leaseSettled();
    port = nullptr;
    KJ_REQUIRE(held == 0);

    // It cannot even begin.
    DurableLogConfig config;
    config.segmentBytes = 1;
    DurableLogPort unusable({"node", "instance", temp, config}, {}, io.provider->getTimer(), MembershipView(), {});
    KJ_REQUIRE(failure(unusable.run()).find("segmentBytes") != std::string::npos);
    KJ_REQUIRE(failure(unusable.start(1)).find("segmentBytes") != std::string::npos);
    // Its mailbox keeps nothing that is sent to it.
    const auto sent = std::make_shared<const int>(0);
    for (const auto until = monotonicTimeMs() + 5000;; ::usleep(1000)) {
      unusable.shared.toLog->send([](LogSide&, std::shared_ptr<const int>) {}, sent);
      if (sent.use_count() == 1) break;
      KJ_REQUIRE(monotonicTimeMs() < until, "the mailbox of a log that ended keeps what is sent", sent.use_count());
    }
  }

  // A log that turns as usual does not stand still, nor does one whose turn takes a few of the control loop's intervals,
  // even with the shortest confirmation timeout: nothing is refused, and the membership hears of no silence.
  static void logShortSilences() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-short-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    const DurableLog::ObjectIdentity object{std::string(64, '1'), std::string(64, '2'), "tenant", 1, 1, 0};
    std::atomic<uint32_t> held = 0;
    std::atomic<bool> go = false;
    DurableLogConfig config;
    config.confirmTimeoutMs = 100;
    auto port = busyPort(temp, timer, held, config);
    KJ_DEFER(go = true);
    port->start(1).wait(io.waitScope);
    const auto refused = [](const DurableLog::ObjectReady& answer) {
      return answer.status == 503 && answer.reason == "the durable log of this node stands still";
    };
    // As usual: the two loops' timers drift against each other.
    for (const auto until = monotonicTimeMs() + 2000; monotonicTimeMs() < until;) {
      KJ_REQUIRE(!refused(port->reserveObject(object, 1, "d0-1", 1, "").wait(io.waitScope)));
      KJ_REQUIRE(port->silentMs() == 0, port->silent);
      timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
    }
    // One turn of the log lasts until the control loop has counted 300 ms of it, and requests come before it and during
    // it. The turn ends by that count, not by the wall clock: where the timers fire late, fewer intervals fit in a given
    // time. The deadline only reports a hang.
    go = false;
    port->shared.toLog->send([](LogSide&, uintptr_t go) {
      while (!*reinterpret_cast<std::atomic<bool>*>(go)) ::usleep(1000);
    }, reinterpret_cast<uintptr_t>(&go));
    auto before = port->reserveObject(object, 1, "d0-1", 1, "");
    kj::Maybe<decltype(before)> during;
    double longest = 0;
    for (const auto until = monotonicTimeMs() + 10000; longest < 300 || during == kj::none;) {
      KJ_REQUIRE(monotonicTimeMs() < until, "the turn was not seen as one", longest);
      timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
      longest = std::max(longest, port->silent);
      if (during == kj::none && port->silent >= 200) during.emplace(port->reserveObject(object, 1, "d0-1", 1, ""));
      KJ_REQUIRE(port->silentMs() == 0, "the membership hears of a silence", port->silent);
    }
    go = true;
    KJ_REQUIRE(longest >= 300 && during != kj::none, "the turn was not seen as one", longest);
    KJ_REQUIRE(!refused(before.wait(io.waitScope)), "a request that waited for the turn is refused");
    KJ_REQUIRE(!refused(KJ_ASSERT_NONNULL(during).wait(io.waitScope)), "a request during the turn is refused");
  }

  // The log's loop stands still. The node goes on, says so where somebody looks, and refuses requests to objects after
  // the time that a write would wait. Then the log turns again.
  static void logStandsStill() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-stands-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    const std::string ns(64, '1');
    const DurableLog::ObjectIdentity object{ns, std::string(64, '2'), "tenant", 1, 1, 0};
    std::atomic<uint32_t> held = 0;
    std::atomic<bool> go = false, holding = false;
    DurableLogConfig config;
    config.confirmTimeoutMs = 2000;
    auto port = busyPort(temp, timer, held, config);
    KJ_DEFER(go = true);
    port->start(1).wait(io.waitScope);
    const auto pause = [&]() {
      go = false;
      holding = false;
      port->shared.toLog->send([](LogSide&, uintptr_t go, uintptr_t holding) {
        reinterpret_cast<std::atomic<bool>*>(holding)->store(true);
        while (!*reinterpret_cast<std::atomic<bool>*>(go)) ::usleep(1000);
      }, reinterpret_cast<uintptr_t>(&go), reinterpret_cast<uintptr_t>(&holding));
    };
    const std::string noAnswer = "{\"error\":\"the durable log has not answered\",\"silentMs\":";
    const auto refused = [](const DurableLog::ObjectReady& answer) {
      return !answer.ready && answer.status == 503 && answer.code == "STORAGE_UNAVAILABLE" &&
          answer.reason == "the durable log of this node stands still";
    };
    for (int round = 0; round < 2; ++round) {
      KJ_REQUIRE(!port->stateJson("null").wait(io.waitScope).starts_with(noAnswer));
      KJ_REQUIRE(!port->memoryJson(0, 0).wait(io.waitScope).starts_with(noAnswer));
      KJ_REQUIRE(!refused(port->reserveObject(object, 1, "d0-1", 1, "").wait(io.waitScope)));
      pause();
      const auto began = monotonicTimeMs();
      auto second = port->reserveObject(object, 1, "d0-2", 2, "");
      auto reserving = port->reserveObject(object, 1, "d0-1", 1, "");
      // The state is asked once the control loop counts the turn that holds the log. From then on each of its intervals
      // adds to the count, and the first one is due long before the state's limit, however late the timers fire. What
      // the control loop counts while the state waits says that the state did not stop it and waited less than the log
      // takes to stand still. The wall clock says only that the state waited its limit: a timer may fire late, never
      // early. The deadline only reports a hang.
      for (const auto until = monotonicTimeMs() + 10000; !holding;) {
        KJ_REQUIRE(monotonicTimeMs() < until, "the log does not take the turn that holds it");
        timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
      }
      const auto atHold = port->silent;
      for (const auto until = monotonicTimeMs() + 10000; port->silent <= atHold;) {
        KJ_REQUIRE(monotonicTimeMs() < until, "the control loop counts no silence", port->silent);
        timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
      }
      const auto counted = port->silent;
      const auto asked = monotonicTimeMs();
      KJ_REQUIRE(port->stateJson("null").wait(io.waitScope).starts_with(noAnswer));
      const auto answered = monotonicTimeMs();
      KJ_REQUIRE(answered - asked >= 990 && port->silent > counted && port->silent - counted < 1800, "the state waited",
          answered - asked, counted, port->silent);
      KJ_REQUIRE(!second.poll(io.waitScope) && !reserving.poll(io.waitScope), "nobody waits for the log");
      KJ_REQUIRE(refused(second.wait(io.waitScope)) && refused(reserving.wait(io.waitScope)));
      KJ_REQUIRE(port->silentMs() >= 2000 && monotonicTimeMs() - began >= 1800);
      // Nobody begins to wait now.
      auto state = port->stateJson("null"), memory = port->memoryJson(0, 0);
      KJ_REQUIRE(state.poll(io.waitScope) && state.wait(io.waitScope).starts_with(noAnswer));
      KJ_REQUIRE(memory.poll(io.waitScope) && memory.wait(io.waitScope).starts_with(noAnswer));
      auto late = port->reserveObject(object, 1, "d0-2", 2, "");
      KJ_REQUIRE(late.poll(io.waitScope) && refused(late.wait(io.waitScope)));
      go = true;
      while (port->silentMs() != 0) timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }

    // What stops the whole node is no silence of the log.
    settle(*port, io.waitScope);
    pause();
    ::usleep(3'000'000);
    go = true;
    for (int i = 0; i < 50; ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(port->silentMs() < 1500, "the log is blamed for what stopped the node", port->silentMs());
    }
  }

  // The event loop trace has a file for each of the two loops, and each loop writes to its own.
  static void logLoopTrace() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-log-trace-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const auto path = temp + "/trace";
    KJ_SYSCALL(::setenv("COWORKERD_EVENT_LOOP_TRACE", path.c_str(), 1));
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    eventLoopTrace::openTrace();
    auto sampling = eventLoopTrace::runTimer(timer);
    std::atomic<uint32_t> held = 0;
    {
      auto port = busyPort(temp, timer, held);
      port->start(1).wait(io.waitScope);
      port->stateJson("null").wait(io.waitScope);
      // The log's loop has a sample by the time a timer that it sets now fires: the sample was set earlier and is due
      // sooner. On this loop a sample is recorded when it fires and sets the next one then, so the second one recorded
      // from now on was set after the state began. So many samples, not a time: where timers fire late, fewer fit in
      // one. The deadline only reports a hang.
      port->end.ask<void>(port->shared.toLog, [](LogSide& side) { return side.timer.afterDelay(2 * kj::MILLISECONDS); })
          .wait(io.waitScope);
      const auto from = eventLoopTrace::trace->count;
      const auto samples = [from]() {
        uint32_t found = 0;
        for (auto i = from; i < eventLoopTrace::trace->count; ++i) {
          found += eventLoopTrace::trace->data[i % eventLoopTrace::Trace::CAPACITY].kind == eventLoopTrace::TIMER;
        }
        return found;
      };
      for (const auto until = monotonicTimeMs() + 10000; samples() < 2;) {
        KJ_REQUIRE(monotonicTimeMs() < until, "this loop records no samples", samples());
        timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
      }
    }
    // By kind: how many, and when the last one began.
    const auto kinds = [](const std::string& path) {
      auto content = std::make_unique<eventLoopTrace::Trace>();
      std::ifstream in(path, std::ios::binary);
      KJ_REQUIRE(in.read(reinterpret_cast<char*>(content.get()), sizeof(*content)).good(), path.c_str());
      std::map<uint64_t, std::pair<uint32_t, uint64_t>> found;
      for (uint64_t i = 0; i < content->count; ++i) {
        auto& kind = found[content->data[i].kind];
        ++kind.first;
        kind.second = std::max(kind.second, content->data[i].beganNs);
      }
      return found;
    };
    auto control = kinds(path), log = kinds(path + ".durable-log");
    KJ_REQUIRE(log[eventLoopTrace::STATE_JSON].first == 1 && log[eventLoopTrace::TIMER].first > 0);
    KJ_REQUIRE(!control.contains(eventLoopTrace::STATE_JSON) && control[eventLoopTrace::TIMER].first > 0);
    KJ_REQUIRE(control[eventLoopTrace::TIMER].second > log[eventLoopTrace::STATE_JSON].second,
        "the control loop's samples after the log's start went elsewhere");
  }

  // A conditional object store for the listener and read-only route fixtures.
  class TestStore final: public kj::HttpService {
  public:
    TestStore(const kj::HttpHeaderTable& table, kj::HttpHeaderId ifNoneMatch): table(table), ifNoneMatch(ifNoneMatch) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      const std::string target(url.cStr());
      const auto question = target.find('?');
      const auto path = decode(target.substr(0, question));
      const auto query = question == std::string::npos ? std::string() : target.substr(question + 1);
      const auto key = path.size() > 3 ? path.substr(3) : std::string();  // "/b/<key>"
      ++requests;
      if (method == kj::HttpMethod::GET && query.find("list-type=2") != std::string::npos) {
        const auto prefix = decode(parameter(query, "prefix"));
        const auto token = decode(parameter(query, "continuation-token"));
        const auto after = token.empty() ? decode(parameter(query, "start-after")) : token;
        const auto limit = size_t(std::stoul(parameter(query, "max-keys")));
        auto at = after.empty() ? objects.lower_bound(prefix) : objects.upper_bound(after);
        std::string xml = "<ListBucketResult>", last;
        size_t keys = 0;
        for (; at != objects.end() && at->first.starts_with(prefix) && keys < limit; ++at, ++keys) {
          const auto& [name, bytes] = *at;
          if (hidden.contains(name)) continue;
          xml += "<Contents><Key>" + name + "</Key><LastModified>2026-11-20T00:00:00.000Z</LastModified><Size>" +
              std::to_string(bytes.size()) + "</Size></Contents>";
          last = name;
        }
        if (at != objects.end() && at->first.starts_with(prefix))
          xml += "<IsTruncated>true</IsTruncated><NextContinuationToken>" + last + "</NextContinuationToken>";
        else xml += "<IsTruncated>false</IsTruncated>";
        if (late) {
          // The listing is taken already. Its answer reaches the caller later.
          if (auto wait = late(prefix)) co_await kj::mv(*wait);
        }
        co_await send(response, 200, xml + "</ListBucketResult>");
        co_return;
      }
      if (method == kj::HttpMethod::GET) {
        auto found = hidden.contains(key) ? objects.end() : objects.find(key);
        co_await send(response, found == objects.end() ? 404 : 200,
            found == objects.end() ? std::string("<Error><Code>NoSuchKey</Code></Error>") : found->second);
        co_return;
      }
      auto bytes = co_await body.readAllBytes();
      std::string text(bytes.asChars().begin(), bytes.size());
      if (headers.get(ifNoneMatch) != kj::none && objects.contains(key)) {
        co_await send(response, 412, "");
        co_return;
      }
      objects[key] = std::move(text);
      ++written;
      co_await send(response, 200, "");
    }
    std::map<std::string, std::string> objects;
    uint32_t written = 0, requests = 0;
    std::set<std::string> hidden;  // Never seen by a reader, though written.
    std::function<std::optional<kj::Promise<void>>(const std::string& prefix)> late;
  private:
    static std::string decode(const std::string& text) {
      std::string out;
      for (size_t i = 0; i < text.size(); ++i) {
        if (text[i] == '%' && i + 2 < text.size()) { out.push_back(char(std::stoi(text.substr(i + 1, 2), nullptr, 16))); i += 2; }
        else out.push_back(text[i]);
      }
      return out;
    }
    static std::string parameter(const std::string& query, const std::string& name) {
      for (size_t at = 0; at <= query.size();) {
        const auto end = std::min(query.find('&', at), query.size());
        const auto pair = query.substr(at, end - at);
        if (pair.starts_with(name + "=")) return pair.substr(name.size() + 1);
        at = end + 1;
      }
      return {};
    }
    kj::Promise<void> send(Response& response, uint32_t status, std::string text) {
      kj::HttpHeaders out(table);
      auto stream = response.send(status, status == 200 ? "OK" : "Error", out, uint64_t(text.size()));
      if (!text.empty()) co_await stream->write(kj::arrayPtr(text.data(), text.size()).asBytes());
    }
    const kj::HttpHeaderTable& table;
    kj::HttpHeaderId ifNoneMatch;
  };

  struct PeerStore {
    kj::HttpHeaderTable::Builder builder;
    kj::HttpHeaderId match = builder.add("If-None-Match");
    kj::Own<kj::HttpHeaderTable> table = builder.build();
    TestStore store{*table, match};
    kj::Own<kj::ConnectionReceiver> listener;
    kj::HttpServer server;
    kj::Promise<void> serving;
    ObjectStoreConfig config;
    state::Bucket bucket;

    explicit PeerStore(kj::AsyncIoContext& io)
        : listener(io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen()),
          server(io.provider->getTimer(), *table, store), serving(server.listenHttp(*listener).eagerlyEvaluate(nullptr)) {
      config.bucket = "b";
      config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
      config.accessKey = "test-only";
      config.secretKey = "test-only";
      bucket = data::setupListenerBucket(io, config);
    }
  };

  // ---- The grants and the fence of a partner, through the entry that a node uses ----
  // Three nodes with their listeners, signed sessions, log loops and directories. "a" owns term 1, "b" and "c" are
  // its partners, one confirmation suffices. "c" takes over. CONTROL of all three runs on the test thread.
  struct FenceCluster {
    static constexpr const char* OBJECT = "0000000000000003bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    kj::AsyncIoContext& io;
    std::filesystem::path root;
    PeerStore server;
    PeerNode a, b, c;
    std::map<std::string, data::test::ListenerControls> controls;
    MemberTable members;
    DurableLogConfig config;
    const data::Shard scope{data::listenerNamespace().namespaceId, 3};
    const data::Database db{{scope.namespaceId, OBJECT}, 0};
    const data::TermRecord term{scope, 1, {"a", 7}, "instance-a", std::string(32, 'a'), {"b", "c"}, 1};
    const data::TermRecord next{scope, 2, {"c", 11}, "instance-c", std::string(32, 'c'), {}, 0};
    const std::string ended = data::key(data::TermKey{scope, 1, data::TermKey::END});

    static coworkerd::Member row(const PeerNode& node, std::string id, uint64_t epoch, uint16_t port) {
      return {.id = id, .address = "127.0.0.1:" + std::to_string(port), .epoch = std::to_string(epoch),
          .startedAtUnixMs = 0, .instance = "instance-" + id, .interNodeGeneration = INTER_NODE_GENERATION};
    }

    FenceCluster(kj::AsyncIoContext& io, std::filesystem::path root, bool grants = true,
        double (*ownerClock)() = leaseClockMs, double (*partnerClock)() = leaseClockMs)
        : io(io), root(std::move(root)), server(io), a(io, "a", keys("a")), b(io, "b", keys("b")), c(io, "c", keys("c")) {
      a.leaseClock = ownerClock;
      b.leaseClock = partnerClock;
      config.partnerGrants = grants;
      for (auto id : {"a", "b", "c"}) {
        controls[id].peers = {"a", "b", "c"};
        controls[id].identity = (this->root / (std::string(id) + "-identity")).string();
        std::filesystem::create_directories(controls[id].identity);
      }
      auto& store = server.store.objects;
      store.emplace(state::key(state::NamespaceKey{scope.namespaceId, false}),
          state::encodeRegistration(data::listenerNamespace()));
      store.emplace(data::key(data::TermKey{scope, 1, data::TermKey::TERM}),
          data::encodeTerm(term, server.bucket.format));
      members.members["a"] = row(a, "a", 7, a.forwarding.peerPort());
      members.members["b"] = row(b, "b", 9, b.forwarding.peerPort());
      members.members["c"] = row(c, "c", 11, c.forwarding.peerPort());
      open(a, 7);
      open(b, 9);
      open(c, 11);
    }

    std::filesystem::path keys(const std::string& id) {
      std::filesystem::create_directories(root);
      writePeerKeys(root / (id + ".json"), {{"k1", '1'}});
      return root / (id + ".json");
    }
    void open(PeerNode& node, uint64_t epoch) {
      members.heldEpochs = {std::to_string(epoch)};
      node.open(io, root / node.id, members, server.config, server.bucket, epoch, &controls.at(node.id), config);
      node.port->start(epoch, node.router).wait(io.waitScope);
      settle(*node.port, io.waitScope);
    }
    // The daemon of the partner goes and comes back on the same directory, as another registration.
    void restartPartner() {
      b.port = nullptr;
      b.fixture = nullptr;
      members.members["b"] = row(b, "b", 10, b.forwarding.peerPort());
      open(b, 10);
      a.port->setMembers(members);
      c.port->setMembers(members);
      settle(*a.port, io.waitScope);
      settle(*c.port, io.waitScope);
    }

    const data::PartnerGrants::Counters& grants() { return grants(b); }
    static const data::PartnerGrants::Counters& grants(PeerNode& node) {
      return node.port->dataControl->grants->counters();
    }
    // The clock and the control information of every node, `seconds` after the start.
    void at(double seconds) { for (auto& [id, node] : controls) node.at(seconds * 1000); }
    size_t held() { return b.port->dataControl->grants->held(); }
    data::PartnerActivity journal() {
      return onSide(*b.port, [](LogSide& side) {
        return side.localPartner ? side.localPartner->journal().activity() : data::PartnerActivity{};
      });
    }
    bool fenced() {
      return onSide(*b.port, [scope = scope](LogSide& side) { return side.log.partnerQueue().view->fenced(scope, 1); });
    }
    // Every file of the partner's journal with its bytes, once the records
    // that the bucket has are gone.
    std::map<std::string, std::string> disk() {
      auto directory = root / "b" / "partner-records";
      auto owed = [&] {
        return std::ranges::any_of(std::filesystem::directory_iterator(directory),
            [](auto& entry) { return entry.path().extension() == ".record"; });
      };
      for (int i = 0; i < 1000 && owed(); ++i) ::usleep(5000);
      std::map<std::string, std::string> files;
      for (auto& entry : std::filesystem::directory_iterator(root / "b" / "partner-records")) {
        std::ifstream in(entry.path(), std::ios::binary);
        std::ostringstream bytes;
        bytes << in.rdbuf();
        files[entry.path().filename().string()] = bytes.str();
      }
      return files;
    }
    std::string sessions() { return onSide(*a.port, [](LogSide& side) { return side.peers->json(); }); }

    void take() {
      KJ_REQUIRE(server.store.objects.emplace(ended,
          data::encodeEnd({scope, 1, {"c", 11}, data::EndMark::TAKEN}, server.bucket.format)).second);
    }
    data::PartnerPage finish() {
      return c.port->finishPage(std::make_shared<const data::FinishTransfer>(
          data::FinishTransfer{next, c.port->dataPeer("b").value(), 1, {}, {}})).wait(io.waitScope).page;
    }
  };

  // The owner's own log and delivery. Its records go to the partner through the owner node's port. Unless a case says
  // otherwise the other partner never answers. Nothing is uploaded, so only a partner can bring a confirmation.
  struct FenceOwner final: data::OwnerIO {
    FenceCluster& cluster;
    std::vector<std::string> answers;
    std::unique_ptr<data::NodeUploadBudget> budget = data::makeNodeUploadBudget();
    std::string page;
    std::set<std::string> partners = {"b"};  // that answer
    std::map<uint64_t, std::pair<data::Commit, bool>> sent;
    data::OwnerDelivery delivery;
    // With `objects` the records go through the owner's registration to the node's file worker, as they do on a node.
    data::ShardOpenings opening{cluster.scope, data::listenerNamespace().shards, 1};
    std::weak_ptr<const data::Member> registration;  // as of the opening
    std::unique_ptr<data::RegisteredOwner<ObjectStore>> registered;
    std::function<void()> reserved = [] {}, transmitted = [] {};
    std::vector<std::string> failures;
    uint64_t now = 1;
    std::multimap<uint64_t, kj::Own<kj::PromiseFulfiller<void>>> sleepers;
    data::OwnerLog log;

    explicit FenceOwner(FenceCluster& cluster, ObjectStore* objects = nullptr): cluster(cluster),
        delivery(cluster.db, cluster.term, cluster.server.bucket, {
          [&cluster](const std::string& id) -> kj::Promise<std::optional<data::PeerIdentity>> {
            co_return cluster.a.port->dataPeer(id);
          },
          [](bool) { return true; },
          [this](std::shared_ptr<const data::OwnerTransfer> job) { return submit(std::move(job)); },
          [this](std::string partner, data::TransferReply::Kind kind, data::rpc::Position::Reader pos) {
            if (kind == data::TransferReply::CONFIRMED) log.confirm(std::move(partner), pos);
            else log.resume(std::move(partner), pos);
          },
          [] { return kj::Promise<void>(kj::NEVER_DONE); }}),
        registered(objects ? std::make_unique<data::RegisteredOwner<ObjectStore>>(*this, *objects,
            cluster.server.bucket.format, opening, cluster.db, cluster.term, std::nullopt,
            std::function<kj::Promise<bool>(data::Term)>{}) : nullptr),
        log(cluster.db, cluster.term, {0, 0, 4096, 0}, {4096, {}}, data::defaultPendingLimits(5000),
            registered ? static_cast<data::OwnerIO&>(*registered) : *this, data::ltx::checksums(), *budget) {
      if (!registered) return;
      registration = cluster.a.port->dataControl->peers.ticket(cluster.term.owner);
      registered->requireAuthority([this] { return openAndLeased(this->cluster.term); });
      registered->persistWith([this](data::OwnerAction action) { return persist(std::move(action)); });
      open(1);
    }
    // An empty database is opened under this term.
    void open(data::Term term) {
      data::FileKey cut{cluster.db, {data::File::CUT, 1, 1, term}};
      std::vector<ListedObject> listing{{data::key(cut)}};
      auto history = std::get<data::VerifiedHistory>(data::VerifiedHistory::resolve(cluster.db, listing, {}));
      persist(data::OwnerBase{cut.file, std::make_shared<data::ReplayResult>(history,
          data::RecoveredImage{{0, 0, 4096, 0}, {4096, {}}}, data::ReplayFd{})}, term).wait(cluster.io.waitScope);
    }
    ~FenceOwner() noexcept override = default;

    kj::Promise<void> persist(data::OwnerAction action, data::Term term = 1) {
      auto& port = *cluster.a.port;
      auto job = std::make_shared<const data::OwnerFileJob>(data::OwnerFileJob{cluster.term.owner, registration,
          data::listenerNamespace(), cluster.db, term, cluster.scope.number, std::move(action)});
      auto answer = co_await port.end.ask<std::shared_ptr<const data::OwnerFileReply>>(port.shared.toLog,
          [](LogSide& side, std::shared_ptr<const data::OwnerFileJob> job) {
        return side.log.ownerFiles(std::move(job));
      }, job);
      job->verify(*answer);
    }
    // Records in the owner's own journal.
    size_t records() const {
      size_t count = 0;
      for (auto& entry : std::filesystem::directory_iterator(cluster.root / "a" / "owner-records"))
        count += entry.path().extension() == ".commit";
      return count;
    }

    kj::Promise<data::TransferReply> submit(std::shared_ptr<const data::OwnerTransfer> job) {
      try {
        auto reply = co_await cluster.a.port->transfer(std::move(job));
        answers.push_back(reply.kind == data::TransferReply::CONFIRMED ? "confirmed " + std::to_string(reply.through) :
            reply.kind == data::TransferReply::RESUME ? "resume " + std::to_string(reply.through) : "refused");
        co_return reply;
      } catch (const kj::Exception& error) {
        answers.push_back(std::string("error: ") + error.getDescription().cStr());
        throw;
      }
    }

    uint64_t recordBytes(const data::CommitFrames& c) const override { return data::ownerRecordBytes(c.frames.size()); }
    bool openAndLeased(const data::TermRecord&) const override {
      return cluster.a.lease->mine(7);
    }
    bool leaseHeld(const data::TermRecord&) const override {
      return cluster.a.lease->judge(7).verdict == LeaseTracker::Verdict::HELD;
    }
    void flushFailed(const data::Commit& commit, const kj::Exception& error) override {
      failures.push_back(std::to_string(commit.number) + ": " + error.getDescription().cStr());
    }
    uint64_t monotonicMs() const override { return now; }
    kj::Promise<void> waitUntil(uint64_t until) override {
      auto pair = kj::newPromiseAndFulfiller<void>();
      sleepers.emplace(until, kj::mv(pair.fulfiller));
      return kj::mv(pair.promise);
    }
    // `ms` go by for the owner's log, second by second. A second lasts until `done`, however slow this machine is, but
    // not for ever.
    void pass(uint64_t ms, std::function<bool()> done = [] { return true; }) {
      for (auto end = now + ms; now < end;) {
        now = std::min(end, now + 1000);
        while (!sleepers.empty() && sleepers.begin()->first <= now) {
          sleepers.begin()->second->fulfill();
          sleepers.erase(sleepers.begin());
        }
        int waits = 0;
        do cluster.io.provider->getTimer().afterDelay(20 * kj::MILLISECONDS).wait(cluster.io.waitScope);
        while (!done() && ++waits < 100);
      }
    }
    std::string oldPage(uint64_t, uint32_t) override { return page; }
    kj::Promise<void> flush(const data::Commit&) override {
      KJ_REQUIRE(openAndLeased(cluster.term));
      return kj::READY_NOW;
    }
    kj::Promise<void> ensureFacet(data::Database, data::Term) override { KJ_UNREACHABLE; }
    void uploaded(std::string, const data::Database&, data::Term, uint64_t) override {}
    kj::Promise<void> send(std::string partner, const data::Commit& commit, bool prefix) override {
      if (!partners.contains(partner)) return kj::NEVER_DONE;
      sent.insert_or_assign(commit.number, std::pair(commit, prefix));
      auto sending = delivery.send(std::move(partner), commit, prefix).catch_([](kj::Exception&&) {});
      transmitted();
      return sending;
    }

    kj::Promise<data::Confirmation> write(char fill) {
      std::string next(4096, fill), frames(24, 0);
      frames[3] = frames[7] = 1;
      frames += next;
      data::CommitFrames input{int64_t(1000 + fill), 4096, std::move(frames)};
      auto ticket = std::get<data::Ticket>(log.reserve(recordBytes(input)));
      reserved();
      auto result = log.append(std::move(ticket), std::move(input), now + 5000);
      page = std::move(next);
      return result;
    }
    // The retry timer sends the same record again.
    void again(uint64_t number) {
      auto& [commit, prefix] = sent.at(number);
      delivery.send("b", commit, prefix).catch_([](kj::Exception&&) {}).wait(cluster.io.waitScope);
    }
    std::string answer(size_t count) {
      DurableLogChannelTest::waitUntil(cluster.io, [&] { return answers.size() >= count; }, "no answer to the owner's append");
      KJ_REQUIRE(answers.size() == count);
      return answers.back();
    }
    uint64_t confirmed() const { return log.confirmedThrough(cluster.db, 1); }
  };

  // The store does not answer, so the lease runs out. A heartbeat of the same epoch is still on its way and decides.
  // The node takes and flushes records and keeps its connections and tasks. Whatever has an effect outside waits.
  enum { OWNER, PARTNER };
  static inline std::atomic<double> leaseNow[2] = {0, 0};
  static inline std::atomic<bool> doubtDuringSync = false;
  static inline std::thread::id leaseUsers[2];
  static constexpr double IN_DOUBT = 60000, LOST = 65001;
  static double ownerLeaseClock() {
    double now = leaseNow[OWNER];
    auto self = std::this_thread::get_id();
    // The file worker's reading still finds the lease held. It runs out while the job writes.
    if (self != leaseUsers[0] && self != leaseUsers[1] && doubtDuringSync.exchange(false)) leaseNow[OWNER] = IN_DOUBT;
    return now;
  }
  static double partnerLeaseClock() { return leaseNow[PARTNER]; }
  static bool inDoubt(NodeLease& lease, uint64_t epoch) {
    return lease.judge(epoch).verdict == LeaseTracker::Verdict::WAIT;
  }
  static void renewLease(NodeLease& lease, uint64_t epoch, int side) {
    auto beat = lease.sent(epoch, true, 0, IN_DOUBT);
    leaseNow[side] = IN_DOUBT + 1000;
    KJ_REQUIRE(beat && lease.settled(beat, true) && lease.judge(epoch).verdict == LeaseTracker::Verdict::HELD);
  }
  struct DoubtCase {
    FenceCluster cluster;
    NodeLease &a, &b;
    ObjectStore objects;
    FenceOwner owner;
    kj::Timer& timer;
    DoubtCase(kj::AsyncIoContext& io, const std::filesystem::path& root)
        : cluster(io, (leaseNow[OWNER] = leaseNow[PARTNER] = 0,
              leaseUsers[0] = leaseUsers[1] = std::this_thread::get_id(), root), true, ownerLeaseClock, partnerLeaseClock),
          a(*cluster.a.lease), b(*cluster.b.lease),
          objects(cluster.server.config, io.provider->getNetwork(), io.provider->getTimer()), owner(cluster, &objects),
          timer(io.provider->getTimer()) {
      leaseUsers[1] = onSide(*cluster.a.port, [](LogSide&) { return std::this_thread::get_id(); });
      KJ_REQUIRE(confirmed(owner.write('1')) && owner.records() == 1);
      leaseNow[OWNER] = leaseNow[PARTNER] = 59990;
    }
    bool confirmed(kj::Promise<data::Confirmation> write) {
      return timer.timeoutAfter(5 * kj::SECONDS, kj::mv(write)).wait(cluster.io.waitScope) ==
          data::Confirmation::CONFIRMED;
    }
    bool refused() { return std::holds_alternative<data::Refusal>(owner.log.reserve(4200)); }
  };
  static void writeInDoubt(kj::AsyncIoContext& io, const std::filesystem::path& root, bool duringSync, bool renewed) {
    DoubtCase c(io, root);
    if (duringSync) doubtDuringSync = true;
    else c.owner.reserved = [] { leaseNow[OWNER] = IN_DOUBT; };
    auto second = c.owner.write('2');
    c.owner.reserved = [] {};
    c.owner.pass(1000, [&] { return c.owner.records() == 2; });
    KJ_REQUIRE(!doubtDuringSync && inDoubt(c.a, 7) && c.owner.records() == 2, "not on the own disk in doubt");
    // One more is taken. Nothing is confirmed or sent.
    auto third = c.owner.write('3');
    c.owner.pass(2000, [&] { return c.owner.records() == 3; });
    KJ_REQUIRE(inDoubt(c.a, 7) && c.owner.records() == 3 && c.owner.failures.empty());
    KJ_REQUIRE(!second.poll(io.waitScope) && !third.poll(io.waitScope) && c.owner.confirmed() == 1 &&
        c.owner.answers.size() == 1, "confirmed while the lease is in doubt");
    if (renewed) {
      renewLease(c.a, 7, OWNER);
      c.owner.pass(1000, [&] { return c.owner.confirmed() >= 2; });
      // The partner can see the later one first. It asks for the gap and gets both a second later.
      c.owner.pass(1000, [&] { return c.owner.confirmed() == 3; });
      KJ_REQUIRE(c.owner.confirmed() == 3 && c.confirmed(kj::mv(second)) && c.confirmed(kj::mv(third)),
          "did not confirm what was held back");
      KJ_REQUIRE(c.confirmed(c.owner.write('4')) && c.owner.records() == 4);
      return;
    }
    // Lost between the reservation and the write.
    c.owner.reserved = [] { leaseNow[OWNER] = LOST; };
    KJ_REQUIRE(!c.confirmed(c.owner.write('4')) && c.refused() && c.owner.failures.size() == 1);
    c.owner.pass(6000);
    KJ_REQUIRE(c.owner.confirmed() == 1 && c.owner.records() == 3 && c.owner.answers.size() == 1 &&
        !c.confirmed(kj::mv(second)) && !c.confirmed(kj::mv(third)), "went on without the lease");
  }
  // A failure of the disk is final, also under a lease that is held.
  static void brokenDisk(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    DoubtCase c(io, root);
    auto directory = root / "a" / "owner-records", away = root / "a" / "away";
    std::filesystem::rename(directory, away);
    KJ_REQUIRE(!c.confirmed(c.owner.write('2')));
    std::filesystem::rename(away, directory);
    KJ_REQUIRE(c.a.judge(7).verdict == LeaseTracker::Verdict::HELD && c.refused() && c.owner.confirmed() == 1 &&
        c.owner.failures.size() == 1 && c.owner.failures.front().starts_with("2: "));
  }
  // Clearing what the bucket has waits for a held lease, and nothing is lost by trying again.
  static void coverageInDoubt(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    DoubtCase c(io, root);
    const data::OwnerCoverage uploaded{{c.cluster.db, {data::File::SMALL_LOG, 1, 1, 1}}, 0};
    leaseNow[OWNER] = IN_DOUBT;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { c.owner.persist(uploaded).wait(io.waitScope); }) != kj::none);
    KJ_REQUIRE(inDoubt(c.a, 7) && c.owner.records() == 1, "cleared a record while the lease is in doubt");
    renewLease(c.a, 7, OWNER);
    for (int i = 0; i < 2; ++i) c.owner.persist(uploaded).wait(io.waitScope);
    for (int i = 0; i < 1000 && c.owner.records(); ++i) ::usleep(5000);
    KJ_REQUIRE(c.owner.records() == 0);
  }
  // When a database is opened under a later term, its journal of the earlier one goes, and only after the records of
  // that term. One that the bucket still lacks a record of stays until the next start. So does one whose record is on
  // the disk although the journal says that the bucket has it. Without the journal the next start would fail.
  static void replacedJournal(kj::AsyncIoContext& io, const std::filesystem::path& root, bool unremoved) {
    DoubtCase c(io, root);
    auto journal = [&](data::Term term) {
      return std::filesystem::exists(root / "a" / "owner-records" / (data::ownerStem(c.cluster.db, term) + ".recovery"));
    };
    auto gone = [&](data::Term term) {
      for (int i = 0; i < 400 && journal(term); ++i) {
        KJ_REQUIRE(term != 1 || !c.owner.records() || journal(1), "a record without its journal");
        ::usleep(5000);
      }
      return !journal(term);
    };
    if (unremoved) {
      auto fs = kj::newDiskFilesystem();
      auto directory = fs->getRoot().openSubdir(
          kj::Path::parse((root / "a" / "owner-records").string().substr(1).c_str()), kj::WriteMode::MODIFY);
      data::RecoveryJournal(*directory, c.cluster.db, 1).published({c.cluster.db, {data::File::SMALL_LOG, 1, 1, 1}});
    }
    c.owner.open(2);
    c.owner.open(3);
    KJ_REQUIRE(gone(2) && journal(3) && c.owner.records() == 1);
    // Every later opening makes rounds, and none of them takes it.
    c.owner.open(4);
    KJ_REQUIRE(gone(3) && journal(1), "removed the journal of a record that is on the disk");
    if (unremoved) return;
    c.owner.persist(data::OwnerCoverage{{c.cluster.db, {data::File::SMALL_LOG, 1, 1, 1}}, 0}).wait(io.waitScope);
    for (int i = 0; i < 400 && c.owner.records(); ++i) ::usleep(5000);
    KJ_REQUIRE(journal(1) && journal(4) && !c.owner.records());
  }
  // The bucket has everything of the earlier term, but its record leaves the disk only now.
  static void coveredJournal(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    DoubtCase c(io, root);
    auto journal = root / "a" / "owner-records" / (data::ownerStem(c.cluster.db, 1) + ".recovery");
    for (int i = 0; i < 2; ++i) {
      c.owner.persist(data::OwnerCoverage{{c.cluster.db, {data::File::SMALL_LOG, 1, 1, 1}}, 0}).wait(io.waitScope);
    }
    c.owner.open(2);
    for (int i = 0; i < 400 && std::filesystem::exists(journal); ++i) {
      bool record = c.owner.records();
      KJ_REQUIRE(!record || std::filesystem::exists(journal), "a record without its journal");
      ::usleep(1000);
    }
    KJ_REQUIRE(!std::filesystem::exists(journal) && !c.owner.records());
  }
  template <typename T>
  static kj::Promise<T> timerLimit(kj::Timer& timer, kj::Promise<T> promise) {
    return timer.timeoutAfter(10 * kj::SECONDS, kj::mv(promise));
  }
  // One write is on its way when the doubt begins. Six seconds after the end of the doubt, with nothing written and
  // nothing uploaded in between, the next one must be taken.
  enum class OnItsWay { TO_DISK, ANSWERED_IN_DOUBT, PARTNER_FIRST };
  static void quietAfterDoubt(kj::AsyncIoContext& io, const std::filesystem::path& root, OnItsWay kind) {
    DoubtCase c(io, root);
    if (kind == OnItsWay::TO_DISK) doubtDuringSync = true;
    if (kind == OnItsWay::ANSWERED_IN_DOUBT) c.owner.transmitted = [] { leaseNow[OWNER] = IN_DOUBT; };
    if (kind == OnItsWay::PARTNER_FIRST) leaseNow[PARTNER] = IN_DOUBT;
    auto write = c.owner.write('2');
    c.owner.pass(1000, [&] {
      return c.owner.records() == 2 && (kind == OnItsWay::TO_DISK || c.owner.answers.size() == 2);
    });
    leaseNow[OWNER] = IN_DOUBT;
    c.owner.pass(2000);
    KJ_REQUIRE(!doubtDuringSync && inDoubt(c.a, 7) && inDoubt(c.b, 9) == (kind == OnItsWay::PARTNER_FIRST));
    c.owner.transmitted = [] {};
    renewLease(c.a, 7, OWNER);
    if (kind == OnItsWay::PARTNER_FIRST) renewLease(c.b, 9, PARTNER);
    c.owner.pass(6000, [&] { return c.owner.confirmed() == 2; });
    KJ_REQUIRE(c.owner.confirmed() == 2 && c.confirmed(kj::mv(write)), "the write of the doubt is still open");
    KJ_REQUIRE(c.confirmed(c.owner.write('3')) && c.owner.confirmed() == 3);
  }
  // The task that watches a shard's partners ends for good when the registration is over, and only then.
  static void partnerTaskInDoubt(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    DoubtCase c(io, root);
    auto& peers = c.cluster.a.port->dataControl->peers;
    const data::Member self{"a", 7};
    unsigned looks = 0;
    data::PartnerSchedule<> task(c.cluster.scope, self, {
      .current = [&] { return peers.keeps(self); },
      .fenced = [](uint64_t) { return false; },
      .lookup = [&](data::Shard) -> kj::Promise<std::optional<data::IdleDispatch>> { ++looks; co_return std::nullopt; },
      .take = [](data::IdleDispatch) -> kj::Promise<data::IdleAcquisition> { KJ_UNREACHABLE; },
      .report = [](std::optional<data::TermRecord>, data::Takeover, uint64_t) {},
      .wait = [](std::optional<uint64_t>) -> kj::Promise<void> { return kj::NEVER_DONE; },
      .nonce = [] { return std::string(32, 'd'); },
      .now = [] { return uint64_t(0); },
      .failed = [](const kj::Exception&) {},
    });
    auto run = task.run();
    auto watches = [&] {
      auto before = looks;
      task.wake();
      return !run.poll(io.waitScope) && looks > before;
    };
    KJ_REQUIRE(!run.poll(io.waitScope) && watches());
    leaseNow[OWNER] = IN_DOUBT;
    KJ_REQUIRE(inDoubt(c.a, 7) && watches(), "ended while the lease is in doubt");
    renewLease(c.a, 7, OWNER);
    KJ_REQUIRE(watches(), "ended after a doubt");
    leaseNow[OWNER] = 2 * LOST;
    task.wake();
    KJ_REQUIRE(run.poll(io.waitScope), "outlived the lease");
  }
  static void keepsWithoutGetting(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    DoubtCase c(io, root);
    auto& port = *c.cluster.a.port;
    auto judged = [&](bool keeps, bool gets) {
      auto& peers = port.dataControl->peers;
      const data::Member self{"a", 7};
      auto log = onSide(port, [](LogSide& side) {
        return std::pair(side.log.keepsDataEpoch(7), side.log.holdsDataEpoch(7));
      });
      return peers.keeps(self) == keeps && peers.ready(self) == gets && log == std::pair(keeps, gets);
    };
    KJ_REQUIRE(judged(true, true));
    leaseNow[OWNER] = IN_DOUBT;
    KJ_REQUIRE(inDoubt(c.a, 7) && judged(true, false));
    leaseNow[OWNER] = LOST;
    KJ_REQUIRE(judged(false, false) && !c.a.mine(7));
    // The first heartbeat of an epoch is waited for too, but nothing is held under it yet.
    c.a.begin(8);
    auto first = c.a.sent(8, false, 0, 0);
    KJ_REQUIRE(first && inDoubt(c.a, 8) && !c.a.mine(8) && !c.a.mine(7));
    KJ_REQUIRE(c.a.settled(first, true) && c.a.mine(8));
    c.a.close(8, "closed by the test");
    KJ_REQUIRE(!c.a.mine(8));
  }

  static void partnerFence() {
    auto temp = (std::filesystem::temp_directory_path() / "coworkerd-partner-fence-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    auto io = kj::setupAsyncIo();
    // The cases are independent. Report every one that fails.
    size_t failed = 0;
    const auto part = [&](const char* name, auto run) {
      KJ_IF_SOME(error, kj::runCatchingExceptions([&] { run(std::filesystem::path(temp) / name); })) {
        ++failed;
        std::cout << "[partner] FAILED " << name << ": " << error.getDescription().cStr() << std::endl;
      }
    };
    part("doubt-before-write", [&](auto root) { writeInDoubt(io, root, false, true); });
    part("doubt-during-sync", [&](auto root) { writeInDoubt(io, root, true, true); });
    part("doubt-then-lost", [&](auto root) { writeInDoubt(io, root, false, false); });
    part("broken-disk", [&](auto root) { brokenDisk(io, root); });
    part("doubt-quiet-disk", [&](auto root) { quietAfterDoubt(io, root, OnItsWay::TO_DISK); });
    part("doubt-quiet-answer", [&](auto root) { quietAfterDoubt(io, root, OnItsWay::ANSWERED_IN_DOUBT); });
    part("doubt-quiet-partner", [&](auto root) { quietAfterDoubt(io, root, OnItsWay::PARTNER_FIRST); });
    part("doubt-coverage", [&](auto root) { coverageInDoubt(io, root); });
    part("partner-after-failed-disk", [&](auto root) { partnerAfterFailedDisk(io, root); });
    part("late-after-orderly-change", [&](auto root) { lateAfterOrderlyChange(io, root, false); });
    part("late-after-a-notice", [&](auto root) { lateAfterOrderlyChange(io, root, false, true); });
    part("late-admitted-before-the-change", [&](auto root) { lateAfterOrderlyChange(io, root, true); });
    part("replaced-journal", [&](auto root) { replacedJournal(io, root, false); });
    part("replaced-journal-record", [&](auto root) { replacedJournal(io, root, true); });
    part("covered-journal", [&](auto root) { coveredJournal(io, root); });
    part("doubt-partner-task", [&](auto root) { partnerTaskInDoubt(io, root); });
    part("doubt-keeps-without-getting", [&](auto root) { keepsWithoutGetting(io, root); });
    part("switched-off", [&](auto root) { grantsSwitchedOff(io, root); });
    part("guards", [&](auto root) { grantGuards(io, root); });
    part("renewal", [&](auto root) { grantsRenewed(io, root); });
    part("renewal-after-finish", [&](auto root) { renewalAfterFinish(io, root); });
    part("renewal-without-connection", [&](auto root) { renewalWithoutConnection(io, root); });
    part("not-admitted", [&](auto root) { grantWithoutAdmission(io, root); });
    part("coverage-notice", [&](auto root) { noticeBesideGrant(io, root); });
    part("terms-read", [&](auto root) { grantsAfterReadingTerms(io, root); });
    part("retired-partner", [&](auto root) { grantOfRetiredPartner(io, root); });
    part("deleted-namespace", [&](auto root) { grantOfDeletedNamespace(io, root); });
    part("closed-by-journal", [&](auto root) { grantOfClosedTerm(io, root); });
    // With the end mark visible, as on a node. And with it hidden from every reader, so that nothing but the
    // partner's own journal can refuse.
    part("end-seen", [&](auto root) { fenceAfterGrant(io, root, true); });
    part("end-hidden", [&](auto root) { fenceAfterGrant(io, root, false); });
    part("admitted-before", [&](auto root) { fenceAheadOfAdmission(io, root); });
    part("disk-queue", [&](auto root) { fenceBehindDiskQueue(io, root); });
    KJ_REQUIRE(failed == 0, "see the cases above", failed);
  }

  static void grantsSwitchedOff(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root, false);
    FenceOwner owner(cluster);
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    auto asked = cluster.server.store.requests;
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED);
    KJ_REQUIRE(cluster.server.store.requests > asked && !cluster.b.port->dataControl->grants,
        "an append without a question to the store");
    auto state = cluster.b.port->stateJson("null").wait(ws);
    KJ_REQUIRE(state.find("\"partnerGrants\":{\"enabled\":false}") != std::string::npos, state.c_str());
  }

  // Holds the answer to every listing of the terms, which a full verification needs, until the returned hold goes away.
  static kj::Own<void> holdVerifications(FenceCluster& cluster, uint32_t& held) {
    auto gate = kj::newPromiseAndFulfiller<void>();
    auto open = kj::heap(gate.promise.fork());
    cluster.server.store.late = [&held, open = open.get()](const std::string& prefix) -> std::optional<kj::Promise<void>> {
      if (!prefix.ends_with("/terms/")) return std::nullopt;
      ++held;
      return open->addBranch();
    };
    return kj::heap(kj::defer([&store = cluster.server.store, done = kj::mv(gate.fulfiller)]() mutable {
      store.late = {};
      done->fulfill();
    })).attach(kj::mv(open));
  }

  // What makes this node doubt a grant. The appends go on and are confirmed without a question to the store. One
  // verification beside them settles it. A stopped catalog ends the grant.
  static void grantGuards(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    auto& store = cluster.server.store;
    auto& node = cluster.controls.at("b");
    using G = data::PartnerGrants;
    char fill = '!';
    // Whether the append asked the store, and the reason if it did.
    const auto append = [&]() -> std::optional<G::Reason> {
      auto before = cluster.grants();
      auto asked = store.requests;
      KJ_REQUIRE(owner.write(fill++).wait(ws) == data::Confirmation::CONFIRMED);
      auto& now = cluster.grants();
      for (size_t i = 0; i < now.full.size(); ++i) {
        if (now.full[i] == before.full[i]) continue;
        KJ_REQUIRE(now.hits == before.hits && store.requests > asked);
        return G::Reason(i);
      }
      KJ_REQUIRE(now.hits == before.hits + 1 && store.requests == asked, "neither a hit nor a full verification");
      return std::nullopt;
    };
    const auto hot = [&](const char* when) {
      int tries = 0;
      while (append()) KJ_REQUIRE(++tries < 4, "no grant", when);
      KJ_REQUIRE(!append() && fill < '~', when);
    };
    KJ_REQUIRE(append() == G::NO_GRANT);
    KJ_REQUIRE(!append() && !append());
    const auto lasting = [&](const char* what, G::Reason reason, bool& flag) {
      const bool before = flag;
      flag = !flag;
      KJ_REQUIRE(append() == reason && append() == reason && !cluster.held(), what);
      flag = before;
      hot(what);
    };
    lasting("a stopped catalog left a grant", G::CATALOG_STOPPED, node.catalogRunning);
    const auto doubted = [&](const char* what) {
      uint32_t held = 0;
      auto stalled = holdVerifications(cluster, held);
      const auto before = cluster.grants();
      for (int i = 0; i < 2; ++i) KJ_REQUIRE(owner.write(fill++).wait(ws) == data::Confirmation::CONFIRMED, what);
      waitUntil(io, [&] { return held == 1; }, what);
      auto& now = cluster.grants();
      KJ_REQUIRE(now.hits == before.hits + 2 && now.verifications() == before.verifications(), "an append waited", what);
      stalled = nullptr;
      waitUntil(io, [&] { return now.renewals == before.renewals + 1; }, what);
      KJ_REQUIRE(cluster.held() && now.renewalsFailed == before.renewalsFailed && !append(), what);
    };
    node.editTenant();
    doubted("after a new revision of the tenant");
    node.noticeTenant();
    doubted("after a notice of the tenant");
    node.rounds->missedChange();
    doubted("after a lost notice");
    node.rounds->applied(node.rounds->begin(ControlRounds::CHANGES));
    auto state = cluster.b.port->stateJson("null").wait(ws);
    KJ_REQUIRE(state.find("\"partnerGrants\":{\"enabled\":true,\"held\":1,") != std::string::npos &&
        state.find("\"renewals\":3,\"renewalsFailed\":0,\"retirementTooOld\":0,") != std::string::npos, state.c_str());

    // A tenant for which the node only keeps copies. The first verification meets two states of it.
    node.unloadTenant();
    KJ_REQUIRE(!append(), "a grant needs a loaded tenant");
    cluster.b.port->dataControl->grants->endNode();
    bool edited = false;
    store.late = [&](const std::string& prefix) -> std::optional<kj::Promise<void>> {
      if (prefix.ends_with("/terms/") && !std::exchange(edited, true)) node.editTenant();
      return std::nullopt;
    };
    KJ_REQUIRE(append() == G::NO_GRANT && edited && cluster.held(), "no grant for two states of a tenant");
    store.late = {};
    doubted("after two states of a tenant");

    // The owner's retirement, once this node has read it. The full verification refuses the append.
    const auto confirmed = owner.confirmed();
    store.objects.emplace(state::key(state::RetiredNodeKey{"a"}),
        data::encodeRetirement({"a", "test", "test", 1}, cluster.server.bucket.format));
    cluster.b.port->dataControl->retirements.observe("a", true);
    auto pending = owner.write(fill++);
    KJ_REQUIRE(owner.answer(owner.answers.size() + 1).starts_with("error") && owner.confirmed() == confirmed &&
        !pending.poll(ws) && !cluster.held(), "an append of a retired owner was taken");
  }

  // Both partners made their grants at the same write, for a tenant that neither has loaded. No write waits for the
  // verification that renews them, and without a write nobody asks.
  static void grantsRenewed(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    auto& store = cluster.server.store;
    owner.partners = {"b", "c"};
    size_t answers = 0;
    for (auto id : {"b", "c"}) cluster.controls.at(id).unloadTenant();
    const auto write = [&](char fill, const char* what) {
      auto written = owner.write(fill);
      waitUntil(io, [&] { return owner.answers.size() == answers + 2; }, what);
      answers += 2;
      KJ_REQUIRE(written.poll(ws) && written.wait(ws) == data::Confirmation::CONFIRMED, what);
    };
    const auto each = [&](auto check) { return check(cluster.grants(cluster.b)) && check(cluster.grants(cluster.c)); };
    write('1', "the first write");
    write('2', "the second write");
    KJ_REQUIRE(each([](auto& n) { return n.verifications() == 1 && n.hits == 1; }));
    const auto asked = store.requests;
    cluster.at(44);
    write('3', "a write at second 44");
    KJ_REQUIRE(store.requests == asked && each([](auto& n) { return n.hits == 2; }));

    uint32_t held = 0;
    auto stalled = holdVerifications(cluster, held);
    cluster.at(50);
    write('4', "a write waited for the renewal");
    waitUntil(io, [&] { return held == 2; }, "nobody renews");
    write('5', "a write waited for the renewal");
    KJ_REQUIRE(held == 2 && each([](auto& n) { return n.hits == 4 && n.verifications() == 1; }),
        "a second renewal beside the first", held);
    stalled = nullptr;
    waitUntil(io, [&] { return each([](auto& n) { return n.renewals == 1; }); }, "the renewals did not end");
    KJ_REQUIRE(each([](auto& n) { return !n.renewalsFailed && !n.ended && n.granted == 1; }));
    cluster.at(70);
    write('6', "a write after the first minute");
    KJ_REQUIRE(each([](auto& n) { return n.hits == 5 && n.verifications() == 1 && n.renewals == 1; }),
        "a grant was not renewed");

    // Five minutes without a write.
    const auto idle = store.requests;
    for (int second = 80; second <= 380; second += 10) {
      cluster.at(second);
      io.provider->getTimer().afterDelay(2 * kj::MILLISECONDS).wait(ws);
    }
    KJ_REQUIRE(store.requests == idle, "a shard without writes asked the store", store.requests - idle);
  }

  // The renewal read the term as open. The takeover came before its answer.
  static void renewalAfterFinish(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    cluster.controls.at("b").unloadTenant();
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    uint32_t held = 0;
    auto stalled = holdVerifications(cluster, held);
    cluster.at(50);
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED);
    waitUntil(io, [&] { return held == 1; }, "nobody renews");
    cluster.take();
    cluster.finish();
    const auto before = cluster.disk();
    KJ_REQUIRE(cluster.fenced() && !cluster.held() && !cluster.grants().renewals);
    stalled = nullptr;
    waitUntil(io, [&] { return cluster.grants().renewals == 1; }, "the renewal did not end");
    KJ_REQUIRE(!cluster.held() && cluster.grants().renewalsFailed == 1, "a renewal brought the grant back");
    auto pending = owner.write('3');
    KJ_REQUIRE(owner.answer(3).starts_with("error") && owner.confirmed() == 2 && !pending.poll(ws) &&
        cluster.disk() == before && cluster.grants().hits == 1, owner.answers.back().c_str());
  }

  // The owner's connection ends while a renewal is under way.
  static void renewalWithoutConnection(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    cluster.controls.at("b").unloadTenant();
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    uint32_t held = 0;
    auto stalled = holdVerifications(cluster, held);
    cluster.at(50);
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED);
    waitUntil(io, [&] { return held == 1; }, "nobody renews");
    onSide(*cluster.a.port, [](LogSide& side) { side.peers->states.at("b").connection = kj::none; });
    waitUntil(io, [&] { return cluster.b.port->fences.empty(); }, "the connection did not end");
    stalled = nullptr;
    waitUntil(io, [&] { return cluster.grants().renewals == 1; }, "the renewal did not end");
    KJ_REQUIRE(cluster.held() == 1 && cluster.grants().renewalsFailed == 1, "a lost connection ended the grant");
    KJ_REQUIRE(owner.write('3').wait(ws) == data::Confirmation::CONFIRMED && cluster.held() == 1 &&
        cluster.grants().verifications() == 1, "a write on the next connection waited for the store");
  }

  // The checks that need no store come before the grant. The node knows that it is retired, or it has closed its
  // admission because it leaves for good.
  static void grantWithoutAdmission(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    for (bool retired : {true, false}) {
      FenceCluster cluster(io, root / (retired ? "retired" : "leaving"));
      FenceOwner owner(cluster);
      KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
      KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && cluster.held() == 1);
      if (retired) cluster.b.port->dataControl->retirements.observe("b", true);
      else cluster.controls.at("b").leave().wait(ws);
      const auto before = cluster.disk();
      const auto asked = cluster.server.store.requests;
      auto pending = owner.write('3');
      auto answer = owner.answer(3);
      KJ_REQUIRE(answer.starts_with("error") && owner.confirmed() == 2 && !pending.poll(ws), answer.c_str());
      KJ_REQUIRE(cluster.disk() == before && cluster.grants().hits == 1 && cluster.server.store.requests == asked,
          "an append passed under a grant that its node must refuse", retired);
    }
  }

  // The owner's word about what the bucket covers. It is verified without the tip of the chain.
  static void noticeBesideGrant(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    auto& store = cluster.server.store;
    const auto notice = [&] {
      const auto asked = store.requests;
      auto reply = cluster.a.port->transfer(std::make_shared<const data::OwnerTransfer>(data::OwnerTransfer{
          cluster.term, cluster.a.port->dataPeer("b").value(),
          data::PartnerPosition{cluster.db, cluster.scope.number, 1, 1}})).wait(ws);
      KJ_REQUIRE(reply.kind == data::TransferReply::NONE && store.requests > asked, "a notice used a grant");
    };
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED && cluster.held() == 1);
    notice();
    KJ_REQUIRE(!cluster.grants().hits && cluster.held() == 1);
    cluster.b.port->dataControl->grants->endNode();
    notice();
    KJ_REQUIRE(!cluster.held() && cluster.grants().granted == 1, "a notice made a grant");
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && !cluster.grants().hits);
  }

  // The node reads the shard's terms for another reason and sees an end mark, or a later term.
  static void grantsAfterReadingTerms(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    for (bool later : {false, true}) {
      FenceCluster cluster(io, root / (later ? "later" : "end"));
      FenceOwner owner(cluster);
      auto& control = cluster.controls.at("b");
      KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED && cluster.held() == 1);
      control.readTerms(cluster.b.port->dataControl).wait(ws);
      KJ_REQUIRE(cluster.held() == 1, "the open term ended its own grant");
      cluster.take();
      if (later) {
        cluster.server.store.objects.emplace(data::key(data::TermKey{cluster.scope, 2, data::TermKey::TERM}),
            data::encodeTerm(cluster.next, cluster.server.bucket.format));
      }
      control.readTerms(cluster.b.port->dataControl).wait(ws);
      KJ_REQUIRE(!cluster.held(), "a grant outlived what this node read", later);
    }
  }

  // Nobody has the refusal of a partner that is counted as retired, so it must learn of it itself. One key a round.
  static void grantOfRetiredPartner(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    auto& store = cluster.server.store;
    auto& retirements = cluster.b.port->dataControl->retirements;
    const auto name = state::key(state::RetiredNodeKey{"b"});
    const auto round = [&] {
      const auto asked = store.requests;
      bool answered = kj::runCatchingExceptions([&] {
        cluster.controls.at("b").rounds->readOwnRetirement().wait(ws);
      }) == kj::none;
      KJ_REQUIRE(store.requests <= asked + 1, "more than one request in a round");
      return answered;
    };
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED && round() && !retirements.seen("b"));
    // A record that does not name this node proves nothing, and the round does not count.
    store.objects[name] = data::encodeRetirement({"c", "test", "test", 1}, cluster.server.bucket.format);
    KJ_REQUIRE(!round() && !retirements.seen("b"), "an invalid record retired the node");
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && cluster.grants().hits == 1);
    store.objects[name] = data::encodeRetirement({"b", "test", "test", 1}, cluster.server.bucket.format);
    KJ_REQUIRE(round() && retirements.seen("b"));
    const auto before = cluster.disk();
    auto pending = owner.write('3');
    KJ_REQUIRE(owner.answer(3).starts_with("error") && owner.confirmed() == 2 && !pending.poll(ws) &&
        cluster.disk() == before, "a retired partner took an append", owner.answers.back().c_str());
    // For good, whatever the bucket says later.
    store.objects.erase(name);
    const auto asked = store.requests;
    KJ_REQUIRE(round() && store.requests == asked && retirements.seen("b"));

    // The owner that reads its own retirement sends nothing more. The other partner would take it.
    FenceCluster other(io, root / "owner");
    FenceOwner retired(other);
    KJ_REQUIRE(retired.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    other.server.store.objects[state::key(state::RetiredNodeKey{"a"})] =
        data::encodeRetirement({"a", "test", "test", 1}, other.server.bucket.format);
    other.controls.at("a").rounds->readOwnRetirement().wait(ws);
    const auto kept = other.disk();
    auto last = retired.write('2');
    KJ_REQUIRE(retired.answer(2).starts_with("error") && retired.confirmed() == 1 && !last.poll(ws) &&
        other.disk() == kept && !other.grants().hits, "a retired owner sent a write", retired.answers.back().c_str());
  }

  static void grantOfDeletedNamespace(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && cluster.held() == 1);
    cluster.server.store.objects.emplace(state::key(state::NamespaceKey{cluster.scope.namespaceId, true}),
        state::encodeDeletion({cluster.scope.namespaceId, 1}));
    cluster.controls.at("b").deleteNamespace();
    KJ_REQUIRE(!cluster.held(), "a grant outlived its namespace");
    auto pending = owner.write('3');
    KJ_REQUIRE(owner.answer(3).starts_with("error") && owner.confirmed() == 2 && !pending.poll(ws),
        "an append of a deleted namespace was taken", owner.answers.back().c_str());
  }

  // The journal closes a term by itself, without a finish on CONTROL.
  static void grantOfClosedTerm(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && cluster.held() == 1);
    auto& control = *cluster.b.port->dataControl;
    data::Member self{"b", 9};
    data::PartnerAuthority authority{{cluster.server.bucket, self, control.peers.ticket(self)},
        data::listenerNamespace(), control.revocations};
    duringSide(*cluster.b.port, [&](LogSide& side) -> kj::Promise<void> {
      auto hold = side.partner().hold(authority);
      co_await side.partner().journal().finish(cluster.scope, 1, 2, {}, 1);
    }).wait(ws);
    settle(*cluster.b.port, ws);
    KJ_REQUIRE(cluster.fenced() && !cluster.held(), "a grant outlived the fence of its term");
    auto pending = owner.write('3');
    KJ_REQUIRE(owner.answer(3) == "refused" && owner.confirmed() == 2 && !pending.poll(ws));
  }

  static void fenceAfterGrant(kj::AsyncIoContext& io, const std::filesystem::path& root, bool visible) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    auto& store = cluster.server.store;
    const auto step = [&](const char* what) {
      auto journal = cluster.journal();
      std::cout << "[fence] " << (visible ? "end visible" : "end hidden ") << "  " << what << ": owner got \""
          << (owner.answers.empty() ? "" : owner.answers.back()) << "\", owner counts through " << owner.confirmed()
          << ", hits " << cluster.grants().hits << ", full " << cluster.grants().verifications() << ", held "
          << cluster.held() << ", TERM_OVER " << journal.termOver << std::endl;
    };

    // A cold append, then a hot one without a question to the store.
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED && owner.answer(1) == "confirmed 1");
    step("1 first append");
    auto asked = store.requests;
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && owner.answer(2) == "confirmed 2");
    KJ_REQUIRE(store.requests == asked && cluster.grants().hits == 1 && cluster.held() == 1, "the grant is not hot");
    step("2 second append, hot");

    // The takeover. The partner answers the successor and its refusal is on the disk.
    cluster.take();
    auto page = cluster.finish();
    KJ_REQUIRE(page.databases == std::vector{cluster.db} && cluster.fenced());
    step("3 taken, finish answered");
    if (!visible) store.hidden.insert(cluster.ended);
    const auto before = cluster.disk();
    KJ_REQUIRE(std::ranges::any_of(before, [](auto& file) { return file.first.ends_with(".fence"); }));

    // The old owner is still a member, and its session is the one from before.
    const auto alive = [&] {
      return cluster.b.port->dataPeer("a").has_value() &&
          cluster.sessions().find("\"b\":{\"connected\":true") != std::string::npos;
    };
    KJ_REQUIRE(alive() && cluster.sessions().find("\"disconnects\":0") != std::string::npos, cluster.sessions().c_str());

    const auto over = [&] { return cluster.journal().termOver; };
    auto pending = owner.write('3');
    size_t count = 3;
    const auto refused = [&](const char* what, uint64_t termOver) {
      auto answer = owner.answer(count++);
      step(what);
      KJ_REQUIRE(!answer.starts_with("confirmed") && !answer.starts_with("resume"), what, answer.c_str());
      KJ_REQUIRE(owner.confirmed() == 2 && !pending.poll(ws), "the owner counted an append of a fenced term", what);
      KJ_REQUIRE(cluster.disk() == before, "an append of a fenced term reached the disk", what);
      KJ_REQUIRE(over() == termOver && answer == (termOver ? "refused" : answer), what, over(), answer.c_str());
    };
    refused("4 append after the fence", visible ? 0 : 1);
    KJ_REQUIRE(alive() && cluster.sessions().find("\"disconnects\":0") != std::string::npos, "the session ended");
    asked = store.requests;
    owner.again(3);
    refused("5 the same append again", visible ? 0 : 2);
    if (!visible) {
      KJ_REQUIRE(store.requests == asked && cluster.grants().hits == 2 && cluster.held() == 1,
          "the second append did not meet a grant");
    }

    cluster.restartPartner();
    KJ_REQUIRE(cluster.fenced(), "the refusal did not survive the restart");
    KJ_REQUIRE(cluster.disk() == before, "the restart changed the journal");
    KJ_REQUIRE(cluster.b.port->dataPeer("a").has_value(), "the restarted partner does not know the owner");
    owner.again(3);
    refused("6 after a restart of the partner", visible ? 0 : 1);
    asked = store.requests;
    owner.again(3);
    refused("7 and again", visible ? 0 : 2);
    if (!visible) {
      KJ_REQUIRE(store.requests == asked && cluster.grants().hits == 1 && cluster.held() == 1);
    }
  }

  // The verification of an append lists the terms just before the end mark is written. Its answer comes after the
  // partner has fenced the term, so the append is admitted, and is late.
  static void fenceAheadOfAdmission(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    auto& store = cluster.server.store;
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && cluster.grants().hits == 1);
    cluster.b.port->dataControl->grants->endNode();
    auto gate = kj::newPromiseAndFulfiller<void>();
    bool listed = false;
    store.late = [&](const std::string& prefix) -> std::optional<kj::Promise<void>> {
      if (listed || !prefix.ends_with("/terms/")) return std::nullopt;
      listed = true;
      return kj::mv(gate.promise);
    };
    auto pending = owner.write('3');
    waitUntil(io, [&] { return listed; }, "the append did not ask for the terms");
    cluster.take();
    cluster.finish();
    KJ_REQUIRE(cluster.fenced() && owner.answers.size() == 2);
    const auto before = cluster.disk();
    gate.fulfiller->fulfill();
    auto answer = owner.answer(3);
    std::cout << "[fence] admitted before, arrives after: owner got \"" << answer << "\", owner counts through "
        << owner.confirmed() << ", TERM_OVER " << cluster.journal().termOver << ", held " << cluster.held() << std::endl;
    KJ_REQUIRE(answer == "refused" && owner.confirmed() == 2 && !pending.poll(ws),
        "the owner counted an append that was admitted before the fence", answer.c_str());
    KJ_REQUIRE(cluster.disk() == before, "an append that was admitted before the fence reached the disk after it");
    KJ_REQUIRE(cluster.journal().termOver == 1 && !cluster.held());
  }

  // The owner changes its partners in order: nobody asks this partner to refuse the earlier term. With the first record
  // of the later term its files of the earlier one go, and no late record brings one back. Either the bucket refuses it,
  // or it was admitted before the later term came and the journal does.
  // `noticed`: the owner opened a database with a history. It tells first what the bucket has.
  static void lateAfterOrderlyChange(kj::AsyncIoContext& io, const std::filesystem::path& root, bool admitted,
      bool noticed = false) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    auto& store = cluster.server.store;
    auto& control = *cluster.b.port->dataControl;
    data::Member self{"b", 9};
    data::PartnerAuthority authority{{cluster.server.bucket, self, control.peers.ticket(self)},
        data::listenerNamespace(), control.revocations};
    const auto uploaded = [&](data::Term term, uint64_t through) {
      duringSide(*cluster.b.port, [&](LogSide& side) -> kj::Promise<void> {
        auto hold = side.partner().hold(authority);
        co_await side.partner().journal().uploaded({cluster.db, cluster.scope.number, term, through}, 1);
      }).wait(ws);
    };
    const auto files = [&](data::Term term) {
      auto stem = cluster.scope.namespaceId + "-" + std::to_string(cluster.scope.number) + "-" + data::termDigits(term) + "-";
      return std::ranges::count_if(cluster.disk(), [&](auto& file) { return file.first.starts_with(stem); });
    };
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && cluster.held() == 1);
    uploaded(1, 2);
    KJ_REQUIRE(files(1) == 1);

    auto gate = kj::newPromiseAndFulfiller<void>();
    kj::Promise<void> late = kj::READY_NOW;
    const auto again = [&] {
      return owner.delivery.send("b", owner.sent.at(1).first, false).catch_([](kj::Exception&&) {}).eagerlyEvaluate(nullptr);
    };
    bool listed = false;
    if (admitted) {
      control.grants->endNode();
      store.late = [&](const std::string& prefix) -> std::optional<kj::Promise<void>> {
        if (listed || !prefix.ends_with("/terms/")) return std::nullopt;
        listed = true;
        return kj::mv(gate.promise);
      };
      late = again();
      waitUntil(io, [&] { return listed; }, "the late append did not ask for the terms");
    }

    auto second = cluster.term;
    second.number = 2;
    second.nonce = std::string(32, 'b');
    auto& format = cluster.server.bucket.format;
    store.objects.emplace(cluster.ended, data::encodeEnd({cluster.scope, 1, {"a", 7}, data::EndMark::CONTINUED}, format));
    store.objects.emplace(data::key(data::TermKey{cluster.scope, 2, data::TermKey::TERM}), data::encodeTerm(second, format));
    data::OwnerDelivery later(cluster.db, second, cluster.server.bucket, {
        [&](const std::string& id) -> kj::Promise<std::optional<data::PeerIdentity>> { co_return cluster.a.port->dataPeer(id); },
        [](bool) { return true; },
        [&](std::shared_ptr<const data::OwnerTransfer> job) { return owner.submit(std::move(job)); },
        [](std::string, data::TransferReply::Kind, data::rpc::Position::Reader) {},
        [] { return kj::Promise<void>(kj::NEVER_DONE); }});
    if (noticed) {
      uploaded(2, 1);
      waitUntil(io, [&] { return files(1) == 0; }, "the files of the earlier term stayed after a notice");
      KJ_REQUIRE(files(2) == 1);
    }
    auto first = owner.sent.at(1).first;
    first.term = 2;
    later.send("b", first, false).wait(ws);
    KJ_REQUIRE(owner.answers.back() == "confirmed 1", owner.answers.back().c_str());
    if (!noticed) uploaded(2, 1);
    const auto before = cluster.disk();
    KJ_REQUIRE(files(1) == 0 && files(2) == 1 && !cluster.fenced(), "the files of the earlier term stayed");

    const auto count = owner.answers.size();
    if (admitted) gate.fulfiller->fulfill();
    else late = again();
    late.wait(ws);
    std::cout << "[partner] late record of the earlier term, " << (admitted ? "admitted before" : "sent after") << ": owner got: "
        << owner.answers.back() << std::endl;
    KJ_REQUIRE(owner.answers.size() == count + 1 && owner.answers.back().find(
        admitted ? "a later term of the shard has begun" : "superseded partner term") != std::string::npos,
        owner.answers.back().c_str());
    KJ_REQUIRE(cluster.disk() == before, "a late record of the earlier term left a file");
    cluster.restartPartner();
    KJ_REQUIRE(cluster.disk() == before, "the restart changed the journal");
  }

  // The partner's disk fails in the middle of a write, and what is there cannot be read back. Then the partner does not
  // know what it holds and confirms nothing. Once the disk works, it goes on by itself.
  static void partnerAfterFailedDisk(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED);
    const auto view = onSide(*cluster.b.port, [](LogSide& side) { return side.log.partnerQueue().view; });
    const auto usable = [&] { return view->usable(); };
    // A directory in the place of the third record: it can neither be written nor read.
    std::filesystem::path third;
    for (auto& entry : std::filesystem::directory_iterator(root / "b" / "partner-records")) {
      auto name = entry.path().string();
      if (auto at = name.rfind(".2.record"); at != name.npos) third = name.substr(0, at) + ".3.record";
    }
    KJ_REQUIRE(!third.empty() && usable());
    std::filesystem::create_directory(third);
    auto pending = owner.write('3');
    auto answer = owner.answer(3);
    KJ_REQUIRE(answer.starts_with("error") && owner.confirmed() == 2 && !pending.poll(ws) && !usable(), answer.c_str());
    owner.again(3);
    KJ_REQUIRE(owner.answers.back().starts_with("error") && !usable(), owner.answers.back().c_str());
    std::filesystem::remove(third);
    // The owner sends it again and again, each second.
    waitUntil(io, [&] {
      owner.again(3);
      return owner.answers.back() == "confirmed 3";
    }, "the partner did not come back");
    KJ_REQUIRE(usable() && pending.wait(ws) == data::Confirmation::CONFIRMED);
  }

  // The worker that writes the partner's records stands still from the call until the returned hold goes away. It
  // opens a pipe in the owner directory that has no writer yet.
  static kj::Own<void> stallDisk(FenceCluster& cluster, kj::Promise<void>& scan) {
    const auto directory = cluster.root / "b" / "owner-records";
    std::filesystem::create_directories(directory);
    const auto pipe = directory / (data::ownerStem({{std::string(64, 'e'), FenceCluster::OBJECT}, 0}, 1) + ".recovery");
    KJ_SYSCALL(::mkfifo(pipe.c_str(), 0600));
    scan = duringLog(*cluster.b.port, [](DurableLog& log) { return log.rescanOwners().ignoreResult(); })
        .catch_([](kj::Exception&&) {}).eagerlyEvaluate(nullptr);
    return kj::heap(kj::defer([pipe] {
      // Both ends at once: this never waits, and the worker's own open returns.
      const auto fd = ::open(pipe.c_str(), O_RDWR | O_NONBLOCK);
      ::usleep(20000);
      std::filesystem::remove(pipe);
      if (fd >= 0) ::close(fd);
    }));
  }

  // A hot append waits for the disk when the takeover begins. The partner writes it before it makes the refusal
  // durable and answers the successor only when the bucket has it. Whatever comes after the refusal began is refused,
  // also while the refusal itself still waits for the disk.
  static void fenceBehindDiskQueue(kj::AsyncIoContext& io, const std::filesystem::path& root) {
    auto& ws = io.waitScope;
    FenceCluster cluster(io, root);
    FenceOwner owner(cluster);
    auto& store = cluster.server.store;
    KJ_REQUIRE(owner.write('1').wait(ws) == data::Confirmation::CONFIRMED);
    KJ_REQUIRE(owner.write('2').wait(ws) == data::Confirmation::CONFIRMED && cluster.grants().hits == 1);
    const auto retained = cluster.journal().retainedAppends;
    kj::Promise<void> scan = kj::READY_NOW;
    auto stalled = stallDisk(cluster, scan);
    auto third = owner.write('3');
    waitUntil(io, [&] { return cluster.journal().retainedAppends == retained + 1; }, "the append is not in the journal");
    io.provider->getTimer().afterDelay(50 * kj::MILLISECONDS).wait(ws);
    KJ_REQUIRE(owner.answers.size() == 2 && cluster.grants().hits == 2, "the disk did not stand still");

    cluster.take();
    bool answered = false;
    std::set<std::string> bucket;
    auto finish = cluster.c.port->finishPage(std::make_shared<const data::FinishTransfer>(
        data::FinishTransfer{cluster.next, cluster.c.port->dataPeer("b").value(), 1, {}, {}})).then([&](auto) {
      answered = true;
      for (auto& [name, bytes] : store.objects) bucket.insert(name);
    }).eagerlyEvaluate(nullptr);
    waitUntil(io, [&] { return cluster.journal().pendingFences == 1; }, "the refusal has not begun");
    store.hidden.insert(cluster.ended);
    KJ_REQUIRE(!cluster.fenced() && !answered && !cluster.held(), "a grant outlived the finish of its term");
    auto fourth = owner.write('4');
    KJ_REQUIRE(owner.answer(3) == "refused" && cluster.journal().termOver == 1, owner.answers.back().c_str());
    std::cout << "[fence] disk queue, new append while the refusal waits: owner got \"" << owner.answers.back()
        << "\", TERM_OVER 1" << std::endl;

    stalled = nullptr;
    finish.wait(ws);
    scan.wait(ws);
    auto queued = owner.answer(4);
    // The bucket as it was when the successor had its answer.
    const auto log = [&](uint64_t end) {
      return std::ranges::any_of(bucket, [&](const std::string& name) {
        for (uint64_t start = 1; start <= end; ++start) {
          if (name == data::key(data::FileKey{cluster.db, {data::File::SMALL_LOG, start, end, 1}})) return true;
        }
        return false;
      });
    };
    std::cout << "[fence] disk queue, append that was waiting: owner got \"" << queued << "\", owner counts through "
        << owner.confirmed() << ", in the bucket when the successor was answered: "
        << (log(3) ? "yes" : "no") << std::endl;
    KJ_REQUIRE(cluster.fenced() && !fourth.poll(ws) && !log(4), "an append behind the refusal was taken");
    KJ_REQUIRE(owner.confirmed() == 2 || (owner.confirmed() == 3 && log(3)),
        "the owner counts an append that the successor does not have");
  }

  // A caller-only node can designate a host, but never acquire the shard.
  // Use term ten to distinguish the new hex key even from decimal padded to 16.
  static void readOnlyRoutes(kj::AsyncIoContext& io) {
    PeerStore fixture(io);
    auto format = fixture.bucket.format;
    auto& store = fixture.store;
    const auto writes = store.written;
    const data::Shard scope{std::string(64, 'a'), 3};
    const data::Member self{"owner", 1};
    using data::TermKey;
    auto& wait = io.waitScope;
    auto& network = io.provider->getNetwork();
    auto& timer = io.provider->getTimer();
    MembershipView view;
    view.epoch = "1";
    view.conditionalPutAtomic = "true";
    // Even with a usable store, a host without its writer channels
    // cannot take a shard through either entry point.
    DurableShards unbound({"host"}, fixture.config, network, timer, view, [] { return false; });
    KJ_REQUIRE(unbound.route(scope.namespaceId, scope.number).wait(wait).kind == ShardRoute::Kind::REFUSE);
    KJ_REQUIRE(unbound.accept(scope.namespaceId, scope.number, 0).wait(wait).kind == ShardRoute::Kind::REFUSE);
    KJ_REQUIRE(!unbound.heldCount() && store.written == writes);

    DurableShards reader({"reader", 0}, fixture.config, network, timer, view, [] { return false; });
    reader.useReadOnlyRoutes(format);
    using Kind = ShardRoute::Kind;
    auto lookup = [&] { return reader.route(scope.namespaceId, scope.number).wait(wait); };
    KJ_REQUIRE(lookup().kind == Kind::REFUSE);
    view.members["owner"] = {"owner", "127.0.0.1:1234", "1", 1};
    auto first = lookup();
    KJ_REQUIRE(first.kind == Kind::FORWARD && first.nodeId == "owner" && !first.epoch);
    KJ_REQUIRE(store.written == writes);

    auto put = [&](TermKey keyName, std::string bytes) {
      store.objects.emplace(key(keyName), std::move(bytes));
    };
    data::TermRecord record{scope, 1, self, "one", std::string(32, 'a'), {}, 0};
    put({scope, 1, TermKey::TERM}, encodeTerm(record, format));
    auto open = lookup();
    KJ_REQUIRE(open.kind == Kind::FORWARD && open.nodeId == "owner" && open.nodeEpoch == 1 &&
        open.epoch == 1 && open.dataEpoch == 1);
    KJ_REQUIRE(reader.accept(scope.namespaceId, scope.number, 0).wait(wait).kind == Kind::REFUSE);
    view.members.at("owner").epoch = "2";
    auto restart = lookup();
    KJ_REQUIRE(restart.kind == Kind::FORWARD && restart.nodeEpoch == 2 && !restart.epoch);
    put({scope, 1, TermKey::END}, data::encodeEnd({scope, 1, self, data::EndMark::RELEASED}, format));
    view.members["other"] = {"other", "127.0.0.1:1235", "1", 1};
    auto next = lookup();
    KJ_REQUIRE(next.kind == Kind::FORWARD && next.nodeId == "other" && !next.epoch);
    put({scope, 2, TermKey::TERM}, "invalid");
    KJ_REQUIRE(lookup().kind == Kind::REFUSE);
    KJ_REQUIRE(store.written == writes);
  }

  static std::vector<ShippedCommitBatch> recoveryWal(const std::string& name,
      const std::vector<std::pair<std::string_view, bool>>& pages, uint32_t checkpoint = 0) {
    KJ_REQUIRE(!pages.empty());
    ShippedCommitBatch record;
    record.objectName = name;
    record.pageSize = pages.begin()->first.size();
    record.frames = record.firstFrame = record.commits = record.generation = 1;
    auto setWord = [](std::string& bytes, size_t at, uint32_t word) {
      for (unsigned i = 0; i < 4; ++i) bytes[at + i] = char(word >> (24 - 8 * i));
    };
    auto word = [](std::string_view bytes, size_t at) {
      uint32_t value = 0;
      for (unsigned i = 0; i < 4; ++i) value = (value << 8) | uint8_t(bytes[at + i]);
      return value;
    };
    uint32_t first = 0, second = 0;
    auto checksum = [&](std::string_view bytes, size_t at, size_t end) {
      for (; at < end; at += 8) {
        first += word(bytes, at) + second;
        second += word(bytes, at + 4) + first;
      }
    };
    record.header.resize(32);
    setWord(record.header, 0, 0x377f0683);
    setWord(record.header, 4, 3007000);
    setWord(record.header, 8, record.pageSize);
    setWord(record.header, 12, checkpoint);
    checksum(record.header, 0, 24);
    setWord(record.header, 24, first);
    setWord(record.header, 28, second);
    std::vector<ShippedCommitBatch> records;
    for (const auto& [page, commit] : pages) {
      KJ_REQUIRE(page.size() == record.pageSize);
      auto next = record;
      next.firstFrame = records.size() + 1;
      if (!records.empty()) next.header.clear();
      next.commits = commit;
      next.frameBytes.resize(24);
      setWord(next.frameBytes, 0, 1);  // All frames change the same page.
      setWord(next.frameBytes, 4, commit ? 1 : 0);
      checksum(next.frameBytes, 0, 8);
      checksum(page, 0, page.size());
      setWord(next.frameBytes, 16, first);
      setWord(next.frameBytes, 20, second);
      next.frameBytes += page;
      records.push_back(std::move(next));
    }
    return records;
  }

  static void continuedWal() {
    // SQLite resends this generation's header after a process restart.
    // Frame 2 must extend the checksum at frame 1 exactly once.
    auto batch = recoveryWal(std::string(64, 'a') + "/obj", {
        {std::string(512, 'a'), true}, {std::string(512, 'b'), true}});
    auto& first = batch.front();
    auto second = batch.back();
    second.header = first.header;
    auto end = first.frameBytes.substr(8, 16);
    auto salt = end, checksum = end, header = first.header;
    salt[7] ^= 1;
    checksum[15] ^= 1;
    header[31] ^= 1;
    WalValidator valid;
    KJ_REQUIRE(!valid.resumeValidation(first.header + "x", 512, 1, end));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 512, 1, end + "x"));
    KJ_REQUIRE(!valid.resumeValidation(header, 512, 1, end));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 512, 1, salt));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 4096, 1, end));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 512, 0, end));
    KJ_REQUIRE(valid.resumeValidation(first.header, 512, 1, end));
    KJ_REQUIRE(!valid.resumeValidation(first.header, 512, 1, end));
    KJ_REQUIRE(valid.apply(second, nullptr) && !valid.apply(second, nullptr));
    // A validated new WAL header permits frame 1 with fresh checksums.
    auto replacement = recoveryWal(first.objectName, {{std::string(512, 'c'), true}}, 1);
    WalValidator rollover;
    KJ_REQUIRE(rollover.resumeValidation(first.header, 512, 1, end) &&
        rollover.apply(replacement.front(), nullptr));
    WalValidator lost, gap, duplicate;
    KJ_REQUIRE(lost.resumeValidation(first.header, 512, 1, checksum) && !lost.apply(second, nullptr));
    KJ_REQUIRE(gap.resumeValidation(first.header, 512, 2, end) && !gap.apply(second, nullptr));
    KJ_REQUIRE(duplicate.resumeValidation(first.header, 512, 1, end) && !duplicate.apply(first, nullptr));
  }

  static void compactionGate(kj::AsyncIoContext& io, const std::filesystem::path& directory) {
    ObjectStoreConfig store;
    store.backend = "directory"; store.directory = directory / "store"; store.endpoint = "unused";
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    auto advance = [&](uint32_t ms) {
      clock.advanceTo(clock.now() + ms * kj::MILLISECONDS);
      io.waitScope.poll();
    };
    std::vector<std::string> lines;
    DurableLog log({"node", "instance", directory, {}}, store, io.provider->getNetwork(),
        clock, *io.lowLevelProvider, {},
        {.line = [&](std::string line) { lines.push_back(std::move(line)); }});
    log.nodeEpoch = log.registeredEpoch = 7;
    MemberTable table;
    table.grantedTtlSeconds = 15;
    table.listIntervalMs = 10000;
    table.members["node"] = {"node", "", "7", 0, "active", 0, 0, 1, "instance", PEER_KEEPS_COVERED_FILES};
    table.members["router"] = {"router", "", "1", 0, "active", 0, 0, 0};
    log.membership = table;
    KJ_REQUIRE(!log.compactionWait(1000).reason.empty());
    log.membership.compactionListMs = 1000;
    KJ_REQUIRE(log.compactionWait(1000).reason.empty() && !log.compactionWait(26000).reason.empty());
    log.membership.members.erase("node");
    KJ_REQUIRE(!log.compactionWait(1000).reason.empty());

    // A brief gap at startup or a failed listing closes the gate and
    // updates state immediately, without either a warning or a resume.
    log.setMembers(table);
    KJ_REQUIRE(!log.compactionAllowed() && lines.empty() &&
        log.json("{}").contains("wait for a current member list"));
    advance(59999);
    KJ_REQUIRE(lines.empty() && !log.compactionAllowed());
    table.compactionListMs = leaseClockMs();
    log.setMembers(table);
    advance(60000);
    KJ_REQUIRE(log.compactionAllowed() && lines.empty());

    table.compactionListMs = leaseClockMs() - 26000;
    log.setMembers(table);
    advance(59999);
    KJ_REQUIRE(lines.empty() && !log.compactionAllowed());
    advance(1);
    KJ_REQUIRE(lines.size() == 1 && lines.back().contains("wait for a current member list"));
    advance(599999);
    KJ_REQUIRE(lines.size() == 1);
    advance(1);
    KJ_REQUIRE(lines.size() == 2);
    table.compactionListMs = leaseClockMs();
    log.setMembers(table);
    KJ_REQUIRE(lines.size() == 3 && lines.back().contains("compaction-resumed"));
    lines.clear();

    table.compactionListMs = -1;
    table.unreadableMembers = "bad-record";
    log.setMembers(table);
    KJ_REQUIRE(!log.compactionAllowed() && log.json("{}").contains("unreadable records for bad-record"));
    advance(60000);
    KJ_REQUIRE(lines.size() == 1 && lines.back().contains("bad-record"));
    table.unreadableMembers.clear();
    table.compactionListMs = leaseClockMs();
    log.setMembers(table);
    KJ_REQUIRE(log.compactionAllowed() && lines.size() == 2 && lines.back().contains("compaction-resumed"));
    lines.clear();

    // A known older owner interrupts the grace period, even if the
    // table itself is stale. The original one-minute timer is cancelled.
    table.compactionListMs = -1;
    log.setMembers(table);
    advance(30000);
    table.members["old"] = {"old", "", "1", 0, "draining"};
    table.members["older"] = {"older", "", "1", 0};
    log.setMembers(table);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 1);
    KJ_REQUIRE(lines.front().contains("old, older") && lines.front().contains("65,536") &&
        lines.front().contains("Small files keep growing") &&
        log.json("{}").contains("\"compactionWait\":\"Merges and snapshots wait for old, older"));
    table.compactionListMs = leaseClockMs();
    log.setMembers(table);
    advance(599999);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 1);
    advance(1);
    KJ_REQUIRE(lines.size() == 2);

    // Refresh the last sighting. A clean restart leaves a one-listing
    // gap, then the same old version returns with another epoch.
    log.setMembers(table);
    table.members.at("old").peerCapabilities = PEER_KEEPS_COVERED_FILES;
    table.members.at("old").state = "active";
    table.recoveryMembers["older"] = table.members.at("older");
    table.members.erase("older");
    advance(10000);
    log.setMembers(table);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 2 &&
        log.json("{}").contains("wait until ") && log.json("{}").contains("an older owner left"));
    advance(10000);
    table.members["older"] = table.recoveryMembers.at("older");
    table.members.at("older").epoch = "2";
    log.setMembers(table);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 2 && log.json("{}").contains("older (older version)"));

    // It leaves for good. Neither the previous deadline nor a new local
    // registration can open the gate early. The recovery address stays.
    table.members.erase("older");
    log.setMembers(table);
    advance(580000);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 3 && lines.back().contains("an older owner left"));
    log.setNodeEpoch(8).wait(io.waitScope);
    KJ_REQUIRE(!log.compactionAllowed() && log.json("{}").contains("a current member list"));
    table.members.at("node").epoch = "8";
    table.compactionListMs = leaseClockMs();
    log.setMembers(table);
    advance(19999);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 3);
    advance(1);
    KJ_REQUIRE(log.compactionAllowed() && lines.size() == 4 && lines.back().contains("compaction-resumed") &&
        log.json("{}").contains("\"compactionWait\":\"\""));

    // A permanent departure can also expire exactly at the reminder.
    table.members["older"] = table.recoveryMembers.at("older");
    log.setMembers(table);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 5 && lines.back().contains("older"));
    table.members.erase("older");
    log.setMembers(table);
    advance(599999);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 5);
    advance(1);
    KJ_REQUIRE(lines.size() == 6 && lines.back().contains("compaction-resumed") && log.compactionAllowed());

    // A registration alone is insufficient, even after the hold expired.
    log.setNodeEpoch(9).wait(io.waitScope);
    KJ_REQUIRE(!log.compactionAllowed());
    table.members.at("node").epoch = "9";
    table.compactionListMs = -1;
    log.setMembers(table);
    KJ_REQUIRE(!log.compactionAllowed());
    table.compactionListMs = leaseClockMs();
    log.setMembers(table);
    KJ_REQUIRE(log.compactionAllowed() && lines.size() == 6);
    table.members["older"] = table.recoveryMembers.at("older");
    log.setMembers(table);
    KJ_REQUIRE(!log.compactionAllowed() && lines.size() == 7 && lines.back().contains("older"));
    log.stop().wait(io.waitScope);
    lines.clear();
    advance(600000);
    KJ_REQUIRE(lines.empty());
  }

  static void peerConnectCapabilities() {
    auto temp = (std::filesystem::temp_directory_path() / "peer-connect-capabilities-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
    KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
    const auto path = std::filesystem::path(temp) / "keys.json";
    std::ofstream(path) << "{\"keys\":[{\"id\":\"fixture\",\"secret\":\"" << std::string(64, '1') << "\"}]}";
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    compactionGate(io, temp);
    PeerAuth owner({path.string(), 30000}, "owner", timer);
    PeerAuth holder({path.string(), 30000}, "holder", timer);
    kj::HttpHeaderTable::Builder builder;
    auto table = builder.build();
    using Direction = PeerAuth::ConnectDirection;
    constexpr auto both = PEER_PROTECTED_APPEND | PEER_MULTIPART_WAL;
    constexpr auto future = 1ull << 63;

    // The signed request still verifies through the revision-2 verifier.
    kj::HttpHeaders request(*table);
    const auto challenge = owner.signConnect(request, "holder", both | future);
    const auto verified = holder.verify(request, "CONNECT", "coworkerd-peer");
    KJ_REQUIRE(verified.refusal.empty());
    const auto advertisedOwner = holder.verifyConnectCapabilities(request, verified.connect, Direction::REQUEST);
    KJ_REQUIRE(advertisedOwner == both);
    kj::HttpHeaders response(*table);
    holder.addConnectCapabilities(response, verified.connect, Direction::RESPONSE, both | future);
    const auto advertisedHolder = owner.verifyConnectCapabilities(response, challenge, Direction::RESPONSE);
    KJ_REQUIRE(advertisedHolder == both && peerStreamAcceptsMultipart(true, advertisedOwner, advertisedHolder));
    KJ_REQUIRE(!peerStreamAcceptsMultipart(false, both, both));
    KJ_REQUIRE(!peerStreamAcceptsMultipart(true, PEER_MULTIPART_WAL, both));
    KJ_REQUIRE(!peerStreamAcceptsMultipart(true, both, PEER_PROTECTED_APPEND));
    KJ_REQUIRE(!peerStreamAcceptsMultipart(true, both, 0));

    // A positive response belongs to this nonce and direction. An unsigned
    // status header and a legacy request/response negotiate no new format.
    kj::HttpHeaders otherRequest(*table);
    const auto other = owner.signConnect(otherRequest, "holder", both);
    KJ_REQUIRE(owner.verifyConnectCapabilities(response, other, Direction::RESPONSE) == 0);
    KJ_REQUIRE(owner.verifyConnectCapabilities(response, challenge, Direction::REQUEST) == 0);
    kj::HttpHeaders unsignedResponse(*table);
    unsignedResponse.addPtrPtr("X-Coworkerd-Peer-Capabilities", "3");
    KJ_REQUIRE(owner.verifyConnectCapabilities(unsignedResponse, challenge, Direction::RESPONSE) == 0);
    kj::HttpHeaders legacy(*table);
    owner.sign(legacy, "CONNECT", "coworkerd-peer", "holder");
    const auto legacyVerdict = holder.verify(legacy, "CONNECT", "coworkerd-peer");
    KJ_REQUIRE(legacyVerdict.refusal.empty() &&
        holder.verifyConnectCapabilities(legacy, legacyVerdict.connect, Direction::REQUEST) == 0);
    kj::HttpHeaders anonymousRequest(*table);
    PeerAuth anonymous({}, "owner", timer);
    KJ_REQUIRE(anonymous.signConnect(anonymousRequest, "holder", both).nonce.empty());
    KJ_REQUIRE(owner.verifyConnectCapabilities(response, {}, Direction::RESPONSE) == 0);

    MemberRecord record{"owner", "owner:8934", "active", "owner-instance", 7};
    record.peerCapabilities = both | PEER_KEEPS_COVERED_FILES | future;
    const auto advertised = parseMemberRecord(memberRecordJson(record));
    KJ_REQUIRE(advertised.has_value() && advertised->peerCapabilities == (both | PEER_KEEPS_COVERED_FILES));
    const auto oldMember = parseMemberRecord(R"({"nodeId":"holder","epoch":9,"instance":"legacy"})");
    KJ_REQUIRE(oldMember.has_value() && oldMember->peerCapabilities == 0);
    const auto invalid = parseMemberRecord(
        R"({"nodeId":"holder","epoch":9,"instance":"legacy","peerCapabilities":"18446744073709551616"})");
    KJ_REQUIRE(invalid.has_value() && invalid->peerCapabilities == 0);
  }

};

}  // namespace coworkerd

namespace coworkerd::data {
void nodePortTest(std::string_view mode);
void setPublicationFault(DurableLogPort& port, test::PublicationFault fault) {
  DurableLogChannelTest::onLog(port, [fault](DurableLog&) { test::publicationFault = fault; });
}
bool discoveryRequested(AlarmSchedule& alarms) { return DurableLogChannelTest::discoveryRequested(alarms); }
kj::Promise<bool> discoverOnce(AlarmSchedule& alarms) { return DurableLogChannelTest::discoverOnce(alarms); }
bool idleJournal(DurableLogPort& port, uint64_t uploaded) {
  return DurableLogChannelTest::idleJournal(port, uploaded);
}
void cancelServingOpen(DurableLogPort& port, const std::string& space) {
  DurableLogChannelTest::cancelServingOpen(port, space);
}
void coldChain(DurableLogPort& port, const Shard& shard) { DurableLogChannelTest::coldChain(port, shard); }
void selectFixtureGeneration(DurableLogPort& port) { DurableLogChannelTest::selectFixtureGeneration(port); }
IncomingStop partnerNotice(DurableLogPort& port, Member owner, Member sender, std::weak_ptr<const uint8_t> socket) {
  return DurableLogChannelTest::partnerNotice(port, owner, sender, socket);
}
ControlPeers::StopWatch watchStops(DurableLogPort& port, Member owner, ControlPeers::Stop receive) {
  return DurableLogChannelTest::watchStops(port, std::move(owner), std::move(receive));
}

void withDataListener(kj::AsyncIoContext& io,
    std::function<void(DurableLogPort::PeerSessions, std::shared_ptr<PeerPurposeRouter>, uint16_t)> serve) {
  DurableLogChannelTest::PeerNode peer(io, "peer", "peer.json");
  serve({&peer.auth, 0, peer.sockets}, peer.router, peer.forwarding.peerPort());
}
}
namespace coworkerd { void runDurableTransactionTests(); }

int main(int argc, char* argv[]) {
  const std::string_view mode = argc >= 2 ? argv[1] : "";
  if (mode == "peer-connect-capabilities") coworkerd::DurableLogChannelTest::peerConnectCapabilities();
  else if (mode == "transaction-boundaries") {
    coworkerd::runDurableTransactionTests();
    coworkerd::DurableLogChannelTest::continuedWal();
  }
  else if (mode == "lease-tracker") coworkerd::DurableLogChannelTest::leaseTracker();
  else if (mode == "peer-sessions") coworkerd::DurableLogChannelTest::peerSessions();
  else if (mode == "partner-fence") coworkerd::DurableLogChannelTest::partnerFence();
  else if (mode == "partner-grant") coworkerd::data::partnerGrantTest();
  else if (mode == "peer-inbox") coworkerd::DurableLogChannelTest::peerInbox();
  else if (mode == "peer-sessions-end") coworkerd::DurableLogChannelTest::peerSessionsEnd();
  else if (mode == "log-ends-in-flight") coworkerd::DurableLogChannelTest::logEndsInFlight();
  else if (mode == "log-cannot-go-on") coworkerd::DurableLogChannelTest::logCannotGoOn();
  else if (mode == "log-short-silences") coworkerd::DurableLogChannelTest::logShortSilences();
  else if (mode == "log-stands-still") coworkerd::DurableLogChannelTest::logStandsStill();
  else if (mode == "log-loop-trace") coworkerd::DurableLogChannelTest::logLoopTrace();
  else if (mode == "parked-websocket") coworkerd::DurableLogChannelTest::parkedWebSocket();
  else if (mode == "websocket-handoff-progress") coworkerd::DurableLogChannelTest::webSocketHandoffProgress();
  else if (mode == "websocket-handoff-position") coworkerd::DurableLogChannelTest::webSocketHandoffPosition();
  else if (mode == "websocket-frame-budget") coworkerd::DurableLogChannelTest::webSocketFrameBudget();
  else if (mode == "websocket-upload-metadata") coworkerd::DurableLogChannelTest::webSocketUploadMetadata();
  else if (mode == "websocket-delivery") coworkerd::DurableLogChannelTest::webSocketDelivery();
  else if (mode == "websocket-upload-budget") coworkerd::DurableLogChannelTest::webSocketUploadBudget();
  else if (mode == "threaded-alarms") coworkerd::DurableLogChannelTest::threadedAlarms();
  else if (mode == "shard-leaves") coworkerd::DurableLogChannelTest::shardLeaves();
  else if (mode == "process-end" || mode == "object-boundary" || mode == "startup-hooks" || mode == "startup-hooks-record" ||
      mode == "data-port" || mode == "data-port-bucket" || mode == "data-port-race" || mode == "data-port-lifetime" ||
      mode == "data-port-open" || mode == "data-port-writer" || mode == "data-port-process" || mode == "data-port-log" || mode == "data-port-fenced" ||
      mode == "data-port-cold" || mode == "data-port-switch" || mode == "data-port-finish" ||
      mode == "data-port-resume" || mode == "data-port-tail-return" || mode == "data-port-tail-release" ||
      mode == "data-port-recover" || mode == "data-port-return" || mode == "data-port-release" ||
      mode == "data-port-remote" || mode == "data-port-holder" || mode == "data-port-dropped" ||
      mode == "data-port-retirement" || mode == "data-port-contest" || mode == "data-port-end") {
    coworkerd::data::nodePortTest(mode);
  }
  else if (mode == "epoch-command") coworkerd::DurableLogChannelTest::epochCommand();
  else if (mode == "bounded-stop") coworkerd::DurableLogChannelTest::boundedStop();
  else if (mode == "object-news") coworkerd::DurableLogChannelTest::objectNews();
  else KJ_FAIL_REQUIRE("unknown durable channel test", mode.data());
}
