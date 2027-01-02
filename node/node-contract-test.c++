#include "control-native-execution.h"
#include "native-session-idle.h"
#include "bundle-cache.h"
#include "asset-layer.h"
#include "request-counters.h"
#include "config.h"
#include "code-package.h"
#include "invocation-contract.h"
#include "invocation-rejection.h"
#include "invocation-leases.h"
#include "admission-credits.h"
#include "admission-finish.h"
#include "execution-grant.h"
#include "execution-grant-handoff.h"
#include "execution-completions.h"
#include "execution-progress.h"
#include "membership.h"
#include <type_traits>
#include "ingress-routing.h"
#include "selected-ingress.h"
#include "desired-state.h"
#include "catalog/file-cache.h"
#include "package-io.h"
#include "durable-root-guard.h"
#include "state/keys.h"
#include "peer-liveness.h"
#include "request-lease.h"
#include "caller-lease.h"
#include "native-resource-plan.h"
#include "memory-watermark.h"
#include "event-loop.h"
#include "memory-events.h"
#include "tenant-line.h"
#include "trial-verdict.h"
#include "process-heat.h"
#include "cpu-capacity.h"
#include "node-cpu.h"
#include "placement-contract-test.h"
#include "json.h"
#include "invocation-json.h"
#include "process-culprit.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <barrier>
#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <chrono>
#include <cmath>
#include <deque>
#include <exception>
#include <fstream>
#include <future>
#include <iostream>
#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/encoding.h>
#include <strings.h>
#include <latch>
#include <limits>
#include <random>
#include <set>
#include <sstream>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/wait.h>
#ifdef __linux__
#include <sched.h>
#endif

namespace coworkerd {

struct RoutingViewTest {
  static size_t bucketIndex(const std::string& key) { return DeploymentState::RoutingView::slotBucket(key); }
  static const void* bucket(const DeploymentState::RoutingView& view, const std::string& key) {
    return view.bucket(bucketIndex(key));
  }
  static const void* entry(const DeploymentState::RoutingView& view, const std::string& key) {
    return view.find(key);
  }
};

struct AdmissionCreditsTest {
  static std::weak_ptr<const void> observeOwner(const AdmissionCredits& owner) { return owner.state; }
};

namespace {

// These observers stand in for process/durable/server side effects, but use
// the same finish routine as AdmissionSlot and real admission/lease lifetimes.
void admissionFinishOrder() {
  struct Process {
    bool dispatched = false, finished = false;
    std::function<void()> observe;
    void finish() { if (!finished) { observe(); finished = true; } }
  };
  struct Hold {
    std::function<void()> observe;
    void finish() { if (auto held = std::exchange(observe, {})) held(); }
  };
  struct Server {
    std::function<void()> observe;
    void objectEnd(const std::string& key, uint16_t hops) {
      KJ_REQUIRE(key == "object-key" && hops == 3);
      observe();
    }
  };
  struct Slot {
    AdmissionCredits::Reservation credit;
    std::shared_ptr<RequestLease> requestLease;
    std::shared_ptr<Process> process;
    bool closeLeaseOnFinish = true, decided = false;
    struct Activity { std::string key; uint16_t hops; };
    std::optional<Activity> objectActivity;
    Hold objectHold;
    Server* server = nullptr;
    std::function<void(bool)> decision;
    void decide(bool executed) { if (!std::exchange(decided, true)) decision(executed); }
  };
  auto io = kj::setupAsyncIo();
  // Ordinary pending/sent, durable pending/sent, no-process teardown, and an object reserved for a request that was
  // never sent; root/nested reservations; early durable admission return; shared leases.
  for (bool root : {false, true}) for (int path : {0, 1, 2, 3, 4, 5})
      for (bool closeLease : {false, true}) {
    AdmissionCredits credits;
    auto other = credits.reserve(!root);  // Never release another operation.
    Slot slot{credits.reserve(root), std::make_shared<RequestLease>(io.provider->getTimer()), {}};
    slot.closeLeaseOnFinish = closeLease;
    bool durable = path == 2 || path == 3;
    bool earlyReturn = path == 3;
    if (path != 4) slot.process = std::make_shared<Process>();
    if (slot.process) slot.process->dispatched = path == 1 || path == 3;
    if (earlyReturn) slot.credit.returnAdmission();
    const auto admissionBefore = earlyReturn ? 1u : 2u;
    std::vector<std::string> order;
    slot.decision = [&](bool executed) {
      KJ_REQUIRE(executed == (path == 1 || path == 3 || path == 4));
      KJ_REQUIRE(!slot.requestLease->isClosed());
      KJ_REQUIRE(!slot.process || !slot.process->finished);
      KJ_REQUIRE(credits.activeTotal() == 2 && credits.total() == admissionBefore);
      order.push_back("decision");
    };
    if (slot.process) slot.process->observe = [&] {
      KJ_REQUIRE(slot.decided && slot.requestLease->isClosed() == closeLease);
      KJ_REQUIRE(credits.activeTotal() == 2 && credits.total() == admissionBefore);
      KJ_REQUIRE(!durable || slot.objectActivity.has_value());
      order.push_back("process");
    };
    const auto held = [&] {
      KJ_REQUIRE(slot.process->finished && slot.requestLease->isClosed() == closeLease);
      KJ_REQUIRE(!slot.objectActivity.has_value(), "detach object activity before its callback");
      KJ_REQUIRE(credits.activeTotal() == 2 && credits.total() == admissionBefore,
          "durable notification must precede credit return");
      order.push_back("durable");
    };
    if (durable || path == 5) slot.objectHold.observe = held;
    Server server{[&] {
      KJ_REQUIRE(slot.process->finished && order.back() == "durable");
      KJ_REQUIRE(credits.activeTotal() == 1 && credits.total() == 1,
          "object cleanup must observe returned admission and execution credits");
      order.push_back("object");
    }};
    if (durable) {
      slot.objectActivity.emplace(Slot::Activity{"object-key", 3});
      slot.server = &server;
    }
    finishAdmissionSlot(slot);
    const std::vector<std::string> expected = durable
        ? std::vector<std::string>{"decision", "process", "durable", "object"}
        : path == 5 ? std::vector<std::string>{"decision", "process", "durable"}
        : path == 4 ? std::vector<std::string>{"decision"}
                    : std::vector<std::string>{"decision", "process"};
    KJ_REQUIRE(order == expected && credits.activeTotal() == 1 && credits.total() == 1);
    KJ_REQUIRE(slot.requestLease->isClosed() == closeLease);
    finishAdmissionSlot(slot);
    KJ_REQUIRE(order == expected && credits.activeTotal() == 1 && credits.total() == 1,
        "duplicate completion must not repeat effects or return another operation's credit");
  }
}

void executionIncarnationPublication() {
  struct Owner final: Membership {
    MembershipView state;
    const MembershipView& view() const override { return state; }
    kj::Promise<void> start() override { return kj::READY_NOW; }
    kj::Promise<void> run() override { return kj::NEVER_DONE; }
    kj::Promise<void> stop() override { return kj::READY_NOW; }
    kj::Promise<void> announceDraining() override { return kj::READY_NOW; }
    void adopt(std::string epoch) { state.epoch = epoch; publishExecutionIncarnation(std::move(epoch)); }
  };
  auto epoch = [](size_t n) { return std::to_string(n) + ":" + std::string(n % 2 ? 256 : 32, 'a' + n % 26); };
  auto owner = std::make_shared<Owner>();
  std::weak_ptr<Owner> weakOwner = owner;
  auto reader = owner->executionIncarnation();
  KJ_REQUIRE(reader->read().empty());
  owner->adopt(epoch(0));
  const auto registered = reader->read();
  std::barrier phases(5);
  std::latch ownerGone(1);
  std::vector<std::thread> transports;
  for (size_t i = 0; i < 4; ++i) {
    ExecutionGrant grant("call", i + 1, 80, "process", 9, "hash", "{}", false);
    grant.nodeIncarnation = reader;
    transports.emplace_back([&, grant = std::move(grant)] {
      for (size_t n = 0; n < 128; ++n) {
        phases.arrive_and_wait();
        const auto current = grant.nodeIncarnation->read();
        KJ_REQUIRE(current == epoch(n));
        if (n != 0) KJ_REQUIRE(current != registered, "an old registration must fail the fresh epoch comparison");
        phases.arrive_and_wait();
      }
      phases.arrive_and_wait();
      // Concurrent publications need no consumer turn, and a reader must never
      // combine a prefix/suffix from two different membership epochs.
      for (size_t n = 0; n < 2048; ++n) {
        const auto current = grant.nodeIncarnation->read();
        const auto revision = std::stoull(current.substr(0, current.find(':')));
        KJ_REQUIRE(current == epoch(revision));
      }
      phases.arrive_and_wait();
      ownerGone.wait();
      KJ_REQUIRE(weakOwner.expired() && grant.nodeIncarnation->read().empty());
      KJ_REQUIRE(registered == epoch(0), "retained registration bytes are owned, not a view into publication storage");
    });
  }
  for (size_t n = 0; n < 128; ++n) {
    owner->adopt(epoch(n));
    KJ_REQUIRE(owner->view().epoch == reader->read());
    phases.arrive_and_wait(); phases.arrive_and_wait();
  }
  phases.arrive_and_wait();
  for (size_t n = 128; n < 640; ++n) owner->adopt(epoch(n));
  phases.arrive_and_wait();
  owner.reset();
  ownerGone.count_down();
  for (auto& transport: transports) transport.join();
  Owner successor;
  successor.adopt(epoch(640));
  KJ_REQUIRE(successor.executionIncarnation() != reader && reader->read().empty());
  KJ_REQUIRE(successor.executionIncarnation()->read() == epoch(640));
}

void executionClientState() {
  for (unsigned mode = 0; mode < 3; ++mode) {
    auto budget = std::make_shared<NativeExecutionByteBudget>(ExecutionClientState::recordBytes());
    auto state = ExecutionClientState::reserve(budget, {1, 1, 1, 1});
    KJ_REQUIRE(state != nullptr);
    if (mode == 0) state->withdrawReceivingHttp();
    if (mode == 1) KJ_REQUIRE(state->handoffHttpToControl());
    bool taken = false;
    ExecutionClientState::HttpOwner ended = ExecutionClientState::HttpOwner::RECEIVING;
    std::latch begin(1);
    std::thread control([&] { begin.wait(); taken = state->handoffHttpToControl(); });
    std::thread receiver([&] { begin.wait(); ended = state->withdrawReceivingHttp(); });
    begin.count_down(); control.join(); receiver.join();
    KJ_REQUIRE(state->controlOwnsHttp() == (mode == 1 || taken));
    KJ_REQUIRE((ended == ExecutionClientState::HttpOwner::CONTROL) == state->controlOwnsHttp(),
        "withdrawal must settle on exactly the owner that won the handoff");
    KJ_REQUIRE(!state->handoffHttpToControl(), "a cancelled or transferred HTTP execution cannot move again");
    state.reset(); KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
  }

  constexpr size_t readers = 4, transitions = 128;
  auto memory = std::make_shared<NativeExecutionByteBudget>(2 * ExecutionClientState::recordBytes());
  const ExecutionReturnId id{1, 7, 80, 9}, nextId{2, 8, 81, 10};
  struct Control { std::shared_ptr<ExecutionClientState> state; };
  auto control = std::make_shared<Control>(Control{ExecutionClientState::reserve(memory, id)});
  std::weak_ptr<Control> weakControl = control;
  std::weak_ptr<const ExecutionClientState> weakState = control->state;
  auto successor = ExecutionClientState::reserve(memory, nextId);
  KJ_REQUIRE(control->state != nullptr && successor != nullptr && !successor->isWebSocketUpgraded());
  KJ_REQUIRE(ExecutionClientState::reserve(memory, {3, 9, 82, 11}) == nullptr);
  std::barrier phases(readers + 1);
  std::latch controlGone(1);
  std::vector<std::thread> loops;
  for (size_t i = 0; i < readers; ++i) {
    ExecutionGrant grant("call", 7, 80, "process", 9, "hash", "{}", false);
    grant.clientState = control->state;
    loops.emplace_back([&, grant = std::move(grant)]() mutable {
      KJ_REQUIRE(grant.clientState->identity() == id && grant.clientState->identity() != nextId);
      NativeExecutionLifetime local(std::move(grant.clientState));
      for (size_t n = 0; n < transitions; ++n) {
        phases.arrive_and_wait();
        KJ_REQUIRE(local.isWebSocketUpgraded() == bool(n % 2));
        phases.arrive_and_wait();
      }
      controlGone.wait();
      KJ_REQUIRE(weakControl.expired() && local.isWebSocketUpgraded(),
          "transport state must survive without retaining the control owner");
    });
  }
  for (size_t n = 0; n < transitions; ++n) {
    control->state->setWebSocketUpgraded(n % 2);
    phases.arrive_and_wait(); phases.arrive_and_wait();
    KJ_REQUIRE(!successor->isWebSocketUpgraded(), "another grant must not inherit an old upgrade");
  }
  control.reset();
  KJ_REQUIRE(weakControl.expired() && !weakState.expired());
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] ==
      2 * ExecutionClientState::recordBytes(), "readers must keep their own state charged");
  controlGone.count_down();
  for (auto& loop: loops) loop.join();
  KJ_REQUIRE(weakState.expired());
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] ==
      ExecutionClientState::recordBytes());
  successor.reset();
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);

  NativeExecutionLifetime durable;
  durable.upgradedToWebSocket = true;
  KJ_REQUIRE(durable.isWebSocketUpgraded());
  durable.upgradedToWebSocket = false;
  bool canceled = false;
  durable.closeSqlInput = [&] { canceled = true; };
  durable.sqlClientDisconnected();
  KJ_REQUIRE(!durable.isWebSocketUpgraded() && durable.sqlClientGone && canceled);
}

void nativeOpenReports() {
  using Outcome = NativeOpenAttempt::Outcome;
  using Refusal = v1::rpc::NativeExecutionRefusal;
  auto memory = std::make_shared<NativeExecutionByteBudget>(NativeStartReports::RECORD_BYTES);
  NativeStartReports reports(memory);
  auto sender = reports.reserve(7, 80, 9);
  KJ_REQUIRE(sender.has_value());
  const auto id = sender->identity();
  NativeInvocationOutcomes visible;
  visible.httpStatus = 504;
  visible.resultUncertain = true;
  std::latch callerGone(1), lateReceipt(1);
  std::thread transport([&, sender = std::move(*sender)]() mutable {
    auto source = std::move(sender).activate();
    auto outcomes = std::make_shared<NativeInvocationOutcomes>();
    auto lifetime = std::make_shared<NativeExecutionLifetime>();
    std::weak_ptr<NativeExecutionLifetime> weakLifetime = lifetime;
    auto operation = std::make_unique<NativeExecutionState>("call", 9, outcomes, true,
        std::move(lifetime), [] {}, [source](const NativeOpenSnapshot& report) { source->outcomes(report); });
    auto observe = operation->outcomeReporter();
    outcomes->openCount = 1;
    observe(); // queued, not yet submitted
    source->submitted();
    outcomes->opens[0] = {Outcome::PENDING_RECEIPT, Refusal::UNSPECIFIED, 1, 11, 21, 31, 4096, 43};
    observe();
    outcomes->opens[0].outcome = Outcome::REFUSED;
    outcomes->opens[0].refusal = Refusal::FENCED;
    observe();
    outcomes->openCount = 2;
    outcomes->opens[1] = {Outcome::PENDING_RECEIPT, Refusal::UNSPECIFIED, 2, 12, 22, 32, 8192, 44};
    observe();
    // The caller timed out. The independent receipt observer must retain its
    // own storage/publisher, but must not retain the caller's lifetime state.
    operation.reset(); source.reset();
    KJ_REQUIRE(weakLifetime.expired());
    callerGone.count_down(); lateReceipt.wait();
    outcomes->opens[1].outcome = Outcome::PREPARED;
    observe();
  });
  callerGone.wait();
  auto first = reports.take();
  KJ_REQUIRE(first.has_value() && first->id == id && !first->terminal);
  KJ_REQUIRE(first->report.submitted && !first->report.admitted && first->report.hasOutcomes);
  KJ_REQUIRE(first->report.outcomes.openCount == 2 &&
      first->report.outcomes.opens[0].outcome == Outcome::REFUSED &&
      first->report.outcomes.opens[1].outcome == Outcome::PENDING_RECEIPT);
  static_cast<NativeOpenSnapshot&>(visible) = first->report.outcomes;
  KJ_REQUIRE(visible.httpStatus == 504 && visible.resultUncertain);
  KJ_REQUIRE(reports.size() == 1 && !reports.reserve(8, 81, 9).has_value());
  lateReceipt.count_down(); transport.join();
  auto final = reports.take();
  KJ_REQUIRE(final.has_value() && final->id == id && final->terminal && final->revision > first->revision);
  KJ_REQUIRE(final->report.submitted && !final->report.admitted && final->report.hasOutcomes);
  static_cast<NativeOpenSnapshot&>(visible) = final->report.outcomes;
  KJ_REQUIRE(visible.openCount == 2 && visible.opens[0].outcome == Outcome::REFUSED &&
      visible.opens[0].refusal == Refusal::FENCED && visible.opens[0].sequence == 31 &&
      visible.opens[0].nodeOwner == 43 && visible.opens[0].owner == 1);
  KJ_REQUIRE(visible.opens[1].outcome == Outcome::PREPARED && visible.opens[1].session == 22 &&
      visible.opens[1].sequence == 32 && visible.opens[1].reservedOpenBytes == 8192 &&
      visible.opens[1].nodeOwner == 44 && visible.opens[1].owner == 2);
  KJ_REQUIRE(visible.httpStatus == 504 && visible.resultUncertain,
      "a late native receipt must not rewrite the response already returned to the client");
  KJ_REQUIRE(reports.size() == 0 && !reports.take().has_value());
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
}

void nativeSessionIdleBudget() {
  auto budget = std::make_shared<NativeSessionIdleBudget>(2);
  std::array<NativeSessionIdleState, 4> sessions;
  std::vector<unsigned> evicted;
  for (unsigned i = 0; i < sessions.size(); ++i) {
    sessions[i].acquire();
    sessions[i].enable(budget, [&, i] { evicted.push_back(i); });
  }
  sessions[0].release(); sessions[1].release();
  sessions[0].acquire(); sessions[0].release();  // 0 is now most recent.
  sessions[2].release();
  KJ_REQUIRE(evicted.size() == 1 && evicted[0] == 1 && budget->used() == 2);
  sessions[0].acquire();  // A retained invocation cannot be evicted.
  sessions[3].release();
  KJ_REQUIRE(evicted.size() == 1 && budget->used() == 2);
  sessions[0].release();
  KJ_REQUIRE(evicted.size() == 2 && evicted[1] == 2 && budget->used() == 2);
  for (auto& session: sessions) session.disable();
  KJ_REQUIRE(budget->used() == 0);
  NativeSessionIdleState control;
  for (unsigned i = 0; i < 100; ++i) { control.acquire(); control.release(); }
  KJ_REQUIRE(control.activeUses() == 0);  // No optional cache: no artificial cap.
}

// The real CONTROL owner, exercised without a child process. The fake call
// records only ProcessCall's accounting effects; all ordering lives in owner.
struct ControlExecutionTestCall {
    uint64_t invocationSequence = 7, generation = 9;
    bool tracked = true;
    unsigned submitted = 0, admitted = 0, refused = 0, discarded = 0;
    PreExecutionRefusal reason = PreExecutionRefusal::NONE;
    std::string reasonText;
    std::function<void()> onRefused;
    std::shared_ptr<NativeInvocationOutcomes> nativeOutcomes = std::make_shared<NativeInvocationOutcomes>();
    bool hasExecutionTracking() const { return tracked; }
    void discardUntrackedPreparation() { ++discarded; }
    void noteNativeSubmitted() { KJ_REQUIRE(tracked); ++submitted; }
    void noteNativeAdmitted() { KJ_REQUIRE(tracked && submitted == 1); ++admitted; }
    void noteNativeRefused(PreExecutionRefusal value, kj::StringPtr message) {
      KJ_REQUIRE(tracked); ++refused; reason = value; reasonText.assign(message.begin(), message.size());
      if (onRefused) onRefused();
    }
};
// Receiving durable HTTP may finish before its native receipt. Admission and
// the dispatch hold follow different boundaries; retained RPC values can keep
// a report source alive after both are settled.
void controlExecutionDurableReports() {
  using Call = ControlExecutionTestCall;
  auto io = kj::setupAsyncIo();
  auto memory = std::make_shared<NativeExecutionByteBudget>(1 << 20);
  NativeStartReports reports(memory);
  for (unsigned mode = 0; mode < 4; ++mode) {
    auto call = std::make_shared<Call>();
    auto sender = reports.reserve(7, 80, 9); KJ_REQUIRE(sender.has_value());
    auto id = sender->identity();
    auto source = std::move(*sender).activate();
    auto owner = std::make_shared<ControlNativeExecution<Call>>(id, call);
    auto lease = std::make_shared<RequestLease>(io.provider->getTimer());
    owner->bindRequestLease(lease);
    unsigned finished = 0, settled = 0;
    std::optional<bool> neverSent;
    owner->bindHttp({{}, [&] {
      KJ_REQUIRE(call->admitted + call->refused == 1,
          "HTTP release cannot precede the native admission decision");
      ++finished;
    }, {}}, true);
    owner->bindTerminal([&](bool unused) { ++settled; neverSent = unused; });
    auto consume = [&] { while (auto update = reports.take()) owner->consume(update->report, update->terminal); };
    if (mode != 2) source->submitted();
    if (mode == 3) owner->detachHttp();
    if (mode != 2) {
      source->httpRequestFinished(); consume();
      KJ_REQUIRE(finished == 0 && settled == 0,
          "caller teardown alone cannot settle a durable dispatch before its receipt");
      if (mode == 1) source->refused(PreExecutionRefusal::CAPACITY, "fixture capacity");
      else source->admitted();
      consume();
      if (mode == 0) {
        KJ_REQUIRE(finished == 1 && settled == 1 && neverSent == false && reports.size() == 1,
            "admitted bind releases its dispatch hold before a retained RPC value ends");
      } else if (mode == 1) {
        KJ_REQUIRE(finished == 1 && settled == 0,
            "refused admission is released but the dispatch hold still needs terminal proof");
      } else {
        const auto at = (io.provider->getTimer().now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS;
        source->responseEnded(at); source->requestReleased(at); consume();
        KJ_REQUIRE(finished == 0 && settled == 0 && call->submitted == 0 && call->admitted == 0 &&
            !lease->wasAbandoned() && std::isinf(lease->remainingMs()),
            "an HTTP handoff detaches the old owner before late report and lease facts");
      }
    }
    source.reset(); consume();
    KJ_REQUIRE(reports.size() == 0);
    if (mode == 3) { KJ_REQUIRE(settled == 0 && finished == 0); }
    else {
      KJ_REQUIRE(settled == 1 && neverSent == (mode == 2),
          mode, settled, neverSent.value_or(false),
          "terminal reports settle each hold once and only positive non-send can undo it");
      KJ_REQUIRE(finished == (mode == 2 ? 0 : 1));
    }
    owner.reset();
    KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
  }
}

void controlExecutionEntrances(bool mailbox) {
  if (mailbox) controlExecutionDurableReports();
  using Call = ControlExecutionTestCall;
  auto io = kj::setupAsyncIo();
  auto memory = std::make_shared<NativeExecutionByteBudget>(1 << 20);
  NativeStartReports reports(memory);
  for (unsigned scenario = 0; scenario < 6; ++scenario) {
    auto call = std::make_shared<Call>();
    if (scenario == 0) { call->tracked = false; call->reason = PreExecutionRefusal::UNAVAILABLE; }
    auto diagnostics = call->nativeOutcomes;
    std::shared_ptr<NativeStartReports::Source> source;
    ExecutionReturnId id{0, 7, 80, 9};
    if (mailbox) {
      auto sender = reports.reserve(7, 80, 9); KJ_REQUIRE(sender.has_value());
      id = sender->identity(); source = std::move(*sender).activate();
    }
    auto owner = std::make_shared<ControlNativeExecution<Call>>(id, call);
    auto lease = std::make_shared<RequestLease>(io.provider->getTimer());
    owner->bindRequestLease(lease);
    unsigned starts = 0, finishes = 0;
    std::optional<bool> decided;
    owner->bindHttp({[&] { ++starts; if (!decided) decided = true; },
        [&] { ++finishes; if (!decided) decided = false; }, {}});
    auto consume = [&] { while (auto update = reports.take()) owner->consume(update->report, update->terminal); };
    auto close = [&] { if (mailbox) { source.reset(); consume(); } else owner->close(); };
    auto submit = [&] { if (mailbox) source->submitted(); else owner->submitted(); };
    auto admit = [&] { if (mailbox) source->admitted(); else owner->admitted(); };
    auto finish = [&] { if (mailbox) source->httpRequestFinished(); else owner->httpRequestFinished(); };
    auto start = [&] { if (mailbox) source->httpResponseStarted(); else owner->httpResponseStarted(); };
    if (scenario < 2) {
      close(); owner->close();
      KJ_REQUIRE(call->submitted == 0 && call->admitted == 0);
      KJ_REQUIRE(call->discarded == (scenario == 0) && call->refused == (scenario == 1));
      KJ_REQUIRE(call->reason == (scenario == 0 ? PreExecutionRefusal::UNAVAILABLE : PreExecutionRefusal::CAPACITY));
    } else if (scenario == 2) {
      auto text = std::string(NativeStartReport::REFUSAL_TEXT_BYTES - 1, 'x');
      auto oversized = text + 'x';
      KJ_REQUIRE(kj::runCatchingExceptions([&] {
        if (mailbox) source->refused(PreExecutionRefusal::LEASE_EXPIRED, oversized.c_str());
        else owner->refused(PreExecutionRefusal::LEASE_EXPIRED, oversized.c_str());
      }) != kj::none);
      if (mailbox) {
        source->refused(PreExecutionRefusal::LEASE_EXPIRED, text.c_str());
        source->refused(PreExecutionRefusal::LEASE_EXPIRED, text.c_str());
      } else {
        owner->refused(PreExecutionRefusal::LEASE_EXPIRED, text.c_str());
        owner->refused(PreExecutionRefusal::LEASE_EXPIRED, text.c_str());
      }
      finish(); close();
      KJ_REQUIRE(call->refused == 1 && call->reason == PreExecutionRefusal::LEASE_EXPIRED && !*decided);
      KJ_REQUIRE(call->reasonText == text, "the full bounded refusal survives either entrance");
    } else {
      submit(); submit(); admit(); admit();
      if (scenario == 3) { start(); finish(); }
      else { finish(); start(); }
      finish();
      if (mailbox) { source->httpOutcome(503, "RESULT_UNCERTAIN"); source->httpOutcome(200, ""); }
      else { owner->httpOutcome(503, "RESULT_UNCERTAIN"); owner->httpOutcome(200, ""); }
      consume();
      KJ_REQUIRE(call->submitted == 1 && call->admitted == 1 && call->refused == 0);
      KJ_REQUIRE(finishes == 1 && decided == (scenario == 3));
      KJ_REQUIRE(diagnostics->httpStatus == 503 && diagnostics->resultUncertain);
      // Late receipt and tree-lease facts remain useful after ProcessCall dies.
      call.reset();
      const auto now = (io.provider->getTimer().now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS;
      NativeOpenSnapshot receipt; receipt.openCount = 1;
      receipt.opens[0].outcome = NativeOpenAttempt::Outcome::PREPARED;
      if (mailbox) {
        source->outcomes(receipt);
        if (scenario == 5) source->requestReleased(now);
        source->responseEnded(now); source->requestReleased(now);
      } else {
        static_cast<NativeOpenSnapshot&>(*diagnostics) = receipt;
        if (scenario == 5) owner->requestReleased(now);
        owner->responseEnded(now); owner->requestReleased(now);
      }
      close();
      KJ_REQUIRE(diagnostics->openCount == 1 && diagnostics->httpStatus == 503 && diagnostics->resultUncertain);
      KJ_REQUIRE(lease->wasAbandoned() == (scenario == 5));
    }
    KJ_REQUIRE(reports.size() == 0);
    if (!mailbox) {
      KJ_REQUIRE(std::ranges::all_of(memory->snapshot(), [](auto n) { return n == 0; }),
          "direct entry must reserve no report storage");
    }
  }
}

// A cancelled open drops its last owner before submission. Refusal must run in
// a subsequent CONTROL task, not inside the cancellation/destruction stack.
void controlExecutionCancellation() {
  auto io = kj::setupAsyncIo();
  struct Handler final: kj::TaskSet::ErrorHandler {
    unsigned errors = 0;
    void taskFailed(kj::Exception&& error) override {
      KJ_REQUIRE(error.getDescription().contains("test admission failure"));
      ++errors;
    }
  } handler;
  kj::TaskSet tasks(handler);
  using Owner = ControlNativeExecution<ControlExecutionTestCall>;
  for (bool throws: {false, true}) {
    auto call = std::make_shared<ControlExecutionTestCall>();
    auto owner = std::make_shared<Owner>(ExecutionReturnId{0, 7, 80, 9}, call);
    std::weak_ptr<Owner> weak = owner;
    bool inCancellation = false;
    call->onRefused = [&] {
      KJ_REQUIRE(!inCancellation, "refusal re-entered the cancelling operation");
      if (throws) KJ_FAIL_REQUIRE("test admission failure");
    };
    kj::Promise<void> pending = kj::Promise<void>(kj::NEVER_DONE).attach(
        kj::defer([&tasks, owner = std::move(owner)] { Owner::cancel(tasks, owner); }));
    inCancellation = true;
    pending = nullptr;
    KJ_REQUIRE(call->refused == 0 && !weak.expired());
    inCancellation = false;
    tasks.onEmpty().wait(io.waitScope);
    KJ_REQUIRE(weak.expired() && call->refused == 1 && call->submitted == 0 && call->admitted == 0);
    KJ_REQUIRE(call->reason == PreExecutionRefusal::CAPACITY);
  }
  KJ_REQUIRE(handler.errors == 1, "callback exception must reach the task handler exactly once");
  // Shutdown/allocation-failure fallback also cannot leak a callback exception
  // out of a noexcept owner destructor. The expected diagnostic is on stderr.
  for (bool standard: {false, true}) {
    auto call = std::make_shared<ControlExecutionTestCall>();
    call->onRefused = [standard] {
      if (standard) throw std::bad_alloc();
      KJ_FAIL_REQUIRE("test destructor fallback");
    };
    { auto owner = std::make_shared<Owner>(ExecutionReturnId{0, 7, 80, 9}, call); }
    KJ_REQUIRE(call->refused == 1);
  }
}

void executionHttpReports() {
  static_assert(std::is_trivially_copyable_v<ExecutionHttpEvents>);
  constexpr size_t count = 32;
  auto memory = std::make_shared<NativeExecutionByteBudget>(count * NativeStartReports::RECORD_BYTES);
  NativeStartReports reports(memory);
  AdmissionCredits credits;
  std::vector<AdmissionCredits::Reservation> admissions;
  std::vector<NativeStartReports::Sender> senders;
  std::vector<ExecutionReturnId> ids;
  for (size_t i = 0; i < count; ++i) {
    auto sender = reports.reserve(i + 1, 80 + i, 9); KJ_REQUIRE(sender.has_value());
    ids.push_back(sender->identity()); senders.push_back(std::move(*sender));
    admissions.push_back(credits.reserve(true));
  }
  const auto full = memory->snapshot();
  KJ_REQUIRE(!reports.reserve(99, 1, 9).has_value());
  std::latch published(4), release(1);
  std::vector<std::thread> owners;
  for (size_t owner = 0; owner < 4; ++owner) owners.emplace_back([&, owner] {
    std::vector<std::shared_ptr<NativeStartReports::Source>> keep;
    for (size_t i = owner; i < count; i += 4) {
      auto source = std::move(senders[i]).activate();
      if (i % 4 == 0) {
        source->httpResponseStarted(); source->httpRequestFinished(); source->httpOutcome(200, "");
      } else if (i % 4 == 1) {
        source->httpRequestFinished(); source->httpResponseStarted(); source->httpOutcome(503, "RESULT_UNCERTAIN");
      } else if (i % 4 == 2) {
        source->httpRequestFinished(); // Client cancelled before response.
      } // Fourth case: preparation/Open dropped without HTTP ever starting.
      if (i % 4 < 3) KJ_REQUIRE(!source->httpRequestFinished());
      if (i % 4 < 2) {
        KJ_REQUIRE(!source->httpResponseStarted());
        KJ_REQUIRE(!source->httpOutcome(500, "LATER_FAILURE")); // First outcome wins.
      }
      keep.push_back(std::move(source));
    }
    published.count_down(); release.wait();
  });
  auto join = kj::defer([&] { release.count_down(); for (auto& owner: owners) owner.join(); });
  published.wait();
  KJ_REQUIRE(credits.total() == count && memory->snapshot() == full);
  std::array<ExecutionHttpEvents, count> consumed;
  std::array<unsigned, count> finishes{}, outcomes{};
  std::array<std::optional<bool>, count> decisions;
  const auto control = std::this_thread::get_id();
  auto consume = [&] {
    while (auto update = reports.take()) {
      const auto i = update->id.invocationSequence - 1;
      KJ_REQUIRE(update->id == ids[i]);
      ExecutionHttpCallbacks callbacks{
        [&, i] {
          KJ_REQUIRE(std::this_thread::get_id() == control);
          if (!decisions[i]) decisions[i] = true;
        },
        [&, i] {
          KJ_REQUIRE(std::this_thread::get_id() == control);
          if (!decisions[i]) decisions[i] = false;
          ++finishes[i]; admissions[i].release();
        },
        [&, i](uint status, kj::StringPtr code) {
          KJ_REQUIRE(std::this_thread::get_id() == control);
          ++outcomes[i];
          KJ_REQUIRE(status == (i % 4 == 0 ? 200 : 503));
          KJ_REQUIRE(code == (i % 4 == 0 ? "" : "RESULT_UNCERTAIN"));
        }
      };
      update->report.httpEvents.apply(consumed[i], callbacks);
      consumed[i] = update->report.httpEvents;
      // A CONTROL owner dropping its final retained slot also returns admission
      // when preparation/Open was abandoned before any HTTP request existed.
      if (update->terminal && !consumed[i].requestFinished) callbacks.requestFinished();
    }
  };
  consume();
  KJ_REQUIRE(credits.total() == count / 4 && credits.activeTotal() == count / 4);
  KJ_REQUIRE(memory->snapshot() == full, "HTTP finish must not return source/report capacity");
  release.count_down(); for (auto& owner: owners) owner.join(); join.cancel();
  consume();
  KJ_REQUIRE(credits.total() == 0 && credits.activeTotal() == 0 && reports.size() == 0);
  for (size_t i = 0; i < count; ++i) {
    KJ_REQUIRE(finishes[i] == 1 && decisions[i].value() == (i % 4 == 0));
    KJ_REQUIRE(outcomes[i] == (i % 4 < 2 ? 1 : 0));
  }
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
  ExecutionHttpEvents invalid;
  auto oversized = std::string(ExecutionHttpEvents::CODE_BYTES, 'x');
  KJ_REQUIRE(kj::runCatchingExceptions([&] { invalid.report(503, oversized.c_str()); }) != kj::none);
  KJ_REQUIRE(invalid.status == 0 && invalid.codeSize == 0);
}

void requestReleaseReports() {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  const auto origin = kj::origin<kj::TimePoint>();
  constexpr int64_t at = 1'500'000'123;
  kj::TimerImpl clock(origin);
  auto memory = std::make_shared<NativeExecutionByteBudget>(4 * NativeStartReports::RECORD_BYTES);
  NativeStartReports reports(memory);
  std::vector<NativeStartReports::Sender> senders;
  std::vector<ExecutionReturnId> ids;
  std::array<std::unique_ptr<RequestLease>, 4> leases;
  std::vector<kj::Promise<void>> interrupted;
  for (size_t i = 0; i < 4; ++i) {
    auto sender = reports.reserve(i + 1, i + 20, 8);
    KJ_REQUIRE(sender.has_value()); ids.push_back(sender->identity());
    senders.push_back(std::move(*sender));
    leases[i] = std::make_unique<RequestLease>(clock);
    interrupted.push_back(leases[i]->whenPendingCallInterrupted());
  }
  const auto full = memory->snapshot();
  KJ_REQUIRE(!reports.reserve(5, 25, 8).has_value());
  std::latch published(4), finish(1);
  std::vector<std::thread> owners;
  for (size_t i = 0; i < 4; ++i) owners.emplace_back([&, i, sender = std::move(senders[i])]() mutable {
    auto source = std::move(sender).activate();
    // Equal timestamps deliberately cannot be used to reconstruct producer
    // order. One call is canceled before submission; a normal completion's
    // later scope release must not masquerade as abandonment.
    if (i != 2) source->submitted();
    if (i == 0 || i == 3) { KJ_REQUIRE(source->responseEnded(at)); }
    if (i != 3) { KJ_REQUIRE(source->requestReleased(at)); }
    if (i == 1) { KJ_REQUIRE(source->responseEnded(at)); }
    if (i != 3) { KJ_REQUIRE(!source->requestReleased(at + 60'000'000'000)); }
    published.count_down(); finish.wait();
  });
  published.wait();
  KJ_REQUIRE(memory->snapshot() == full);
  clock.advanceTo(origin + 20 * kj::SECONDS);
  std::array<RequestLeaseEvents, 4> consumed;
  size_t count = 0;
  while (auto update = reports.take()) {
    const auto i = update->id.invocationSequence - 1;
    KJ_REQUIRE(update->id == ids[i] && !update->terminal);
    const auto& events = update->report.leaseEvents;
    KJ_REQUIRE(events.requestReleased == (i != 3) && events.responseEnded == (i != 2));
    KJ_REQUIRE(events.releaseBeforeResponse == (i == 1 || i == 2));
    events.apply(*leases[i], consumed[i]);
    consumed[i] = events;
    KJ_REQUIRE(leases[i]->wasAbandoned() == (i == 1 || i == 2));
    KJ_REQUIRE(interrupted[i].poll(waitScope) == (i == 1 || i == 2));
    KJ_REQUIRE(!leases[i]->whenPendingCallInterrupted().poll(waitScope),
        "background work begun during drain keeps the existing deadline");
    KJ_REQUIRE(std::abs(leases[i]->remainingMs() - 11'500.000123) < 0.000001);
    ++count;
  }
  KJ_REQUIRE(count == 4 && memory->snapshot() == full);
  clock.advanceTo(origin + at * kj::NANOSECONDS + REQUEST_DRAIN_LIMIT);
  for (auto& lease: leases) KJ_REQUIRE(lease->whenClosed().poll(waitScope));
  clock.advanceTo(origin + 90 * kj::SECONDS);
  finish.count_down();
  for (auto& owner: owners) owner.join();
  count = 0;
  while (auto update = reports.take()) {
    const auto i = update->id.invocationSequence - 1;
    KJ_REQUIRE(update->terminal && update->id == ids[i]);
    const auto& events = update->report.leaseEvents;
    events.apply(*leases[i], consumed[i]);
    KJ_REQUIRE(leases[i]->isClosed());
    RequestLease delayed(clock);
    events.apply(delayed, {});
    KJ_REQUIRE(delayed.isClosed() && delayed.wasAbandoned() == (i == 1 || i == 2));
    ++count;
  }
  KJ_REQUIRE(count == 4 && reports.size() == 0);
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
}

void responseEndReports() {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  const auto origin = kj::origin<kj::TimePoint>();
  kj::TimerImpl clock(origin);
  constexpr int64_t observed = 1'500'000'123;
  auto memory = std::make_shared<NativeExecutionByteBudget>(4 * NativeStartReports::RECORD_BYTES);
  NativeStartReports reports(memory);
  std::vector<NativeStartReports::Sender> senders;
  std::vector<ExecutionReturnId> ids;
  for (size_t i = 0; i < 4; ++i) {
    auto sender = reports.reserve(i + 1, i + 10, 7);
    KJ_REQUIRE(sender.has_value()); ids.push_back(sender->identity());
    senders.push_back(std::move(*sender));
  }
  const auto full = memory->snapshot();
  KJ_REQUIRE(!reports.reserve(5, 15, 7).has_value());
  std::latch published(4), finish(1);
  std::vector<std::thread> owners;
  for (auto& sender: senders) owners.emplace_back([&, sender = std::move(sender)]() mutable {
    auto source = std::move(sender).activate();
    source->submitted(); source->admitted();
    KJ_REQUIRE(source->responseEnded(observed));
    KJ_REQUIRE(!source->responseEnded(observed + 60'000'000'000),
        "a duplicate response end cannot move the original timestamp");
    published.count_down(); finish.wait();
  });
  // A paused CONTROL must not prevent the producer from publishing at full
  // budget. No KJ object, lease, timer, or callback crosses to these producers.
  published.wait();
  KJ_REQUIRE(memory->snapshot() == full);
  RequestLease live(clock), expired(clock), fixed(clock), abandoned(clock);
  fixed.startFixed(15 * kj::MINUTES);
  abandoned.abandon(5 * kj::SECONDS);
  auto waiting = live.whenPendingCallInterrupted();
  auto closing = live.whenClosing();
  clock.advanceTo(origin + 20 * kj::SECONDS);
  std::array<RequestLease*, 4> leases{&live, &expired, &fixed, &abandoned};
  std::set<uint64_t> seen;
  while (auto update = reports.take()) {
    const auto i = update->id.invocationSequence - 1;
    KJ_REQUIRE(update->id == ids[i] && !update->terminal && seen.insert(i).second);
    KJ_REQUIRE(update->report.leaseEvents.responseEnded && update->report.leaseEvents.responseEndedAtNanos == observed);
    KJ_REQUIRE(update->report.submitted && update->report.admitted);
    if (i != 1) leases[i]->beginDrainAt(origin + update->report.leaseEvents.responseEndedAtNanos * kj::NANOSECONDS);
  }
  KJ_REQUIRE(seen.size() == 4 && closing.poll(waitScope) && !waiting.poll(waitScope));
  KJ_REQUIRE(std::abs(live.remainingMs() - 11'500.000123) < 0.000001);
  KJ_REQUIRE(fixed.remainingMs() == 880'000 && abandoned.isClosed() && abandoned.wasAbandoned());
  clock.advanceTo(origin + observed * kj::NANOSECONDS + REQUEST_DRAIN_LIMIT);
  KJ_REQUIRE(live.whenClosed().poll(waitScope) && waiting.poll(waitScope));
  // Terminal delivery may be delayed even longer than the entire drain limit.
  clock.advanceTo(origin + 90 * kj::SECONDS);
  finish.count_down();
  for (auto& owner: owners) owner.join();
  seen.clear();
  while (auto update = reports.take()) {
    const auto i = update->id.invocationSequence - 1;
    KJ_REQUIRE(update->terminal && update->id == ids[i] && seen.insert(i).second);
    KJ_REQUIRE(update->report.leaseEvents.responseEndedAtNanos == observed);
    leases[i]->beginDrainAt(origin + update->report.leaseEvents.responseEndedAtNanos * kj::NANOSECONDS);
  }
  KJ_REQUIRE(seen.size() == 4 && reports.size() == 0);
  KJ_REQUIRE(live.isClosed() && expired.isClosed() && abandoned.isClosed());
  KJ_REQUIRE(expired.whenClosing().poll(waitScope) && expired.whenPendingCallInterrupted().poll(waitScope));
  KJ_REQUIRE(fixed.remainingMs() == 810'000, "response reporting must not replace a fixed alarm deadline");
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
}

void nativeRefusalReports() {
  constexpr char memoryReason[] = "ordinary admission resource unavailable: memory";
  const std::array<std::string, 8> reasons = {
    memoryReason, "ordinary admission resource unavailable: descriptors",
    "copy-lease-timeout", "request ended before native execution submission",
    "shared execution generation is retiring", "node native open memory", "",
    std::string(NativeStartReport::REFUSAL_TEXT_BYTES - 1, 'x')
  };
  constexpr size_t count = 32;
  auto memory = std::make_shared<NativeExecutionByteBudget>(NativeStartReports::RECORD_BYTES * count);
  NativeStartReports reports(memory);
  std::vector<NativeStartReports::Sender> senders;
  std::vector<ExecutionReturnId> ids;
  for (size_t i = 0; i < count; ++i) {
    auto sender = reports.reserve(i + 1, 100 + i, 9);
    KJ_REQUIRE(sender.has_value()); ids.push_back(sender->identity());
    senders.push_back(std::move(*sender));
  }
  KJ_REQUIRE(!reports.reserve(90, 90, 9).has_value());
  const auto full = memory->snapshot();
  std::latch published(4), release(1);
  std::vector<std::thread> owners;
  for (size_t loop = 0; loop < 4; ++loop) owners.emplace_back([&, loop] {
    std::vector<std::shared_ptr<NativeStartReports::Source>> sources;
    for (size_t i = loop; i < count; i += 4) {
      auto source = std::move(senders[i]).activate();
      // Exercise a refusal before sending and a confirmed rejection after Open.
      if (i % 2) source->submitted();
      std::string message = reasons[i % reasons.size()];
      auto reason = i % 3 == 0 ? PreExecutionRefusal::CAPACITY
          : i % 3 == 1 ? PreExecutionRefusal::UNAVAILABLE : PreExecutionRefusal::LEASE_EXPIRED;
      KJ_REQUIRE(source->refused(reason, message.c_str()));
      KJ_REQUIRE(!source->refused(reason, message.c_str()));
      message.assign(message.size(), '?'); // No borrowed exception/message storage.
      sources.push_back(std::move(source));
    }
    published.count_down(); release.wait();
  });
  published.wait();
  KJ_REQUIRE(memory->snapshot() == full && reports.size() == count);
  std::set<uint64_t> seen;
  while (auto update = reports.take()) {
    const auto i = update->id.invocationSequence - 1;
    KJ_REQUIRE(update->id == ids[i] && !update->terminal && seen.insert(update->id.ticket).second);
    KJ_REQUIRE(update->report.submitted == bool(i % 2) && !update->report.admitted);
    KJ_REQUIRE(update->report.refusalMessage() == reasons[i % reasons.size()].c_str());
    KJ_REQUIRE(update->report.refusalText[update->report.refusalSize] == 0);
    KJ_REQUIRE(update->report.refusal == (i % 3 == 0 ? PreExecutionRefusal::CAPACITY
        : i % 3 == 1 ? PreExecutionRefusal::UNAVAILABLE : PreExecutionRefusal::LEASE_EXPIRED));
  }
  KJ_REQUIRE(seen.size() == count && memory->snapshot() == full);
  release.count_down();
  for (auto& owner: owners) owner.join();
  seen.clear();
  while (auto update = reports.take()) {
    const auto i = update->id.invocationSequence - 1;
    KJ_REQUIRE(update->terminal && update->id == ids[i] && seen.insert(update->id.ticket).second);
    KJ_REQUIRE(update->report.refusalMessage() == reasons[i % reasons.size()].c_str());
  }
  KJ_REQUIRE(seen.size() == count && reports.size() == 0);
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);

  auto sender = reports.reserve(1, 101, 10);
  KJ_REQUIRE(sender.has_value() && sender->identity() != ids[0]);
  auto source = std::move(*sender).activate();
  const auto oversized = std::string(NativeStartReport::REFUSAL_TEXT_BYTES, 'x');
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    source->refused(PreExecutionRefusal::CAPACITY, oversized.c_str());
  }) != kj::none);
  KJ_REQUIRE(!reports.take().has_value(), "an oversized local reason must not publish truncated text");
  KJ_REQUIRE(source->refused(PreExecutionRefusal::CAPACITY, memoryReason));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { source->refused(PreExecutionRefusal::UNAVAILABLE, "changed"); }) != kj::none);
  source.reset();
  auto final = reports.take();
  KJ_REQUIRE(final.has_value() && final->terminal && !final->report.submitted && !final->report.admitted);
  KJ_REQUIRE(final->report.refusalMessage() == memoryReason);
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
}

void nativeStartReports() {
  // A failed registration can be uncertain while the transport still proves
  // that no Open left it. Receipt uncertainty after submission never can.
  for (unsigned mode = 0; mode < 3; ++mode) {
    auto budget = std::make_shared<NativeExecutionByteBudget>(NativeStartReports::RECORD_BYTES);
    NativeStartReports events(budget);
    auto sender = events.reserve(1, 1, 1);
    KJ_REQUIRE(sender.has_value());
    {
      auto source = std::move(*sender).activate();
      NativeOpenSnapshot snapshot;
      snapshot.openCount = 1;
      snapshot.opens[0].outcome = NativeOpenAttempt::Outcome::UNCERTAIN;
      source->outcomes(snapshot);
      if (mode != 0) source->neverSubmitted();
      if (mode == 2) source->submitted(); // Submission wins over a stale proof.
    }
    auto end = events.take();
    KJ_REQUIRE(end.has_value() && end->terminal && end->report.provesNeverSent() == (mode == 1),
        "registration uncertainty needs positive non-send proof; submission always wins");
  }
  constexpr size_t count = 4;
  auto memory = std::make_shared<NativeExecutionByteBudget>(NativeStartReports::RECORD_BYTES * count);
  NativeStartReports reports(memory);
  std::vector<ExecutionGrant> grants;
  std::vector<ExecutionReturnId> ids;
  for (size_t i = 0; i < count; ++i) {
    auto sender = reports.reserve(i + 1, 80 + i, 9);
    KJ_REQUIRE(sender.has_value()); ids.push_back(sender->identity());
    ExecutionGrant grant("call", i + 1, 80 + i, "process", 9, "hash", "{}", false);
    grant.nativeStart = std::move(sender);
    grants.push_back(std::move(grant));
  }
  KJ_REQUIRE(!reports.reserve(99, 1, 9).has_value());
  const auto full = memory->snapshot();
  std::latch submitted(count), admit(1), admitted(count), finish(1);
  std::vector<std::thread> owners;
  for (auto& grant: grants) owners.emplace_back([&, grant = std::move(grant)]() mutable {
    auto source = std::move(*grant.nativeStart).activate();
    KJ_REQUIRE(source->submitted() && !source->submitted());
    submitted.count_down(); admit.wait();
    auto receiptCallback = source;
    KJ_REQUIRE(receiptCallback->admitted() && !receiptCallback->admitted());
    source.reset(); // Another callback still owns the right to report.
    admitted.count_down(); finish.wait();
  });
  submitted.wait();
  std::set<uint64_t> seen;
  while (auto update = reports.take()) {
    KJ_REQUIRE(update->report.submitted && !update->report.admitted && !update->terminal);
    KJ_REQUIRE(update->revision == 1 && update->id == ids.at(update->id.invocationSequence - 1));
    seen.insert(update->id.ticket);
  }
  KJ_REQUIRE(seen.size() == count && reports.size() == count && memory->snapshot() == full);
  admit.count_down(); admitted.wait(); seen.clear();
  while (auto update = reports.take()) {
    KJ_REQUIRE(update->report.submitted && update->report.admitted && !update->terminal);
    KJ_REQUIRE(update->revision == 2 && update->id == ids.at(update->id.invocationSequence - 1));
    seen.insert(update->id.ticket);
  }
  KJ_REQUIRE(seen.size() == count && reports.size() == count && memory->snapshot() == full);
  finish.count_down();
  for (auto& owner: owners) owner.join();
  seen.clear();
  while (auto update = reports.take()) {
    KJ_REQUIRE(update->report.submitted && update->report.admitted && update->terminal && update->revision == 3);
    seen.insert(update->id.ticket);
  }
  KJ_REQUIRE(seen.size() == count && reports.size() == 0 && memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);

  // An unactivated or overwritten grant must release its exact record without
  // inventing a submission. A slow consumer can still see all phases at once.
  auto abandoned = reports.reserve(100, 91, 10);
  auto replacement = reports.reserve(101, 92, 11);
  const auto oldId = abandoned->identity(), newId = replacement->identity();
  *abandoned = std::move(*replacement);
  auto terminal = reports.take();
  KJ_REQUIRE(terminal.has_value() && terminal->id == oldId && terminal->terminal &&
      !terminal->report.submitted && !terminal->report.admitted);
  {
    auto source = std::move(*abandoned).activate();
    source->submitted(); source->admitted();
  }
  terminal = reports.take();
  KJ_REQUIRE(terminal.has_value() && terminal->id == newId && terminal->terminal &&
      terminal->report.submitted && terminal->report.admitted && terminal->revision == 3);
  KJ_REQUIRE(reports.size() == 0 && memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
  KJ_REQUIRE(!reports.reserve(102, 93, 11, UINT64_MAX).has_value());

  // Shutdown may destroy CONTROL before the transport drops its last source.
  std::optional<NativeStartReports::Sender> survivor;
  {
    NativeStartReports gone(memory);
    survivor = gone.reserve(103, 94, 12);
    KJ_REQUIRE(survivor.has_value());
  }
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == NativeStartReports::RECORD_BYTES);
  std::thread late([sender = std::move(*survivor)]() mutable {
    auto source = std::move(sender).activate();
    source->submitted(); source->admitted();
  });
  late.join();
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
}

void executionProgressSnapshots() {
  struct Report { uint64_t phases = 0; double responseEndedAt = 0; };
  using Queue = ExecutionProgress<Report>;
  constexpr size_t count = 32;
  auto memory = std::make_shared<NativeExecutionByteBudget>(Queue::RECORD_BYTES * count);
  Queue queue(memory);
  std::vector<ExecutionReturnId> ids;
  for (size_t i = 0; i < count; ++i) {
    auto id = queue.reserve(i + 1, 81, 9);
    KJ_REQUIRE(id.has_value()); ids.push_back(*id);
  }
  KJ_REQUIRE(!queue.reserve(99, 81, 9).has_value());
  const auto full = memory->snapshot();
  std::latch start(4);
  std::vector<std::thread> producers;
  for (size_t loop = 0; loop < 4; ++loop) producers.emplace_back([&, loop] {
    start.arrive_and_wait();
    for (size_t i = loop; i < count; i += 4) {
      for (uint64_t phase = 1; phase <= 16; ++phase) {
        KJ_REQUIRE(queue.publish(ids[i], phase, {(1ull << phase) - 1, 1000.5}));
        KJ_REQUIRE(!queue.publish(ids[i], phase, {0, 0}));
      }
    }
  });
  // Full byte budget and paused consumer: every producer must still finish.
  for (auto& producer: producers) producer.join();
  KJ_REQUIRE(queue.size() == count && memory->snapshot() == full);
  std::set<uint64_t> consumed;
  while (auto update = queue.take()) {
    KJ_REQUIRE(consumed.insert(update->id.ticket).second);
    KJ_REQUIRE(update->revision == 16 && update->report.phases == 65535 &&
        update->report.responseEndedAt == 1000.5 && !update->terminal);
  }
  KJ_REQUIRE(consumed.size() == count && queue.size() == count && memory->snapshot() == full);
  KJ_REQUIRE(!queue.reserve(99, 81, 9).has_value() && !queue.withdraw(ids[0]));

  // Consume while four producers advance independently. Each operation's
  // observed revisions increase; coalescing never resets an earlier phase or
  // moves the actual response-end timestamp to the delayed consumer's clock.
  producers.clear();
  for (size_t loop = 0; loop < 4; ++loop) producers.emplace_back([&, loop] {
    for (uint64_t phase = 17; phase <= 32; ++phase) {
      for (size_t i = loop; i < count; i += 4)
        KJ_REQUIRE(queue.publish(ids[i], phase, {(1ull << phase) - 1, 1000.5}, phase == 32));
      std::this_thread::yield();
    }
  });
  std::vector<uint64_t> last(count, 16);
  consumed.clear();
  while (consumed.size() != count) {
    auto update = queue.take();
    if (!update) { std::this_thread::yield(); continue; }
    const auto i = update->id.invocationSequence - 1;
    KJ_REQUIRE(update->id == ids[i] && update->revision > last[i]);
    last[i] = update->revision;
    KJ_REQUIRE(update->report.phases == (1ull << update->revision) - 1 &&
        update->report.responseEndedAt == 1000.5);
    if (update->terminal) {
      KJ_REQUIRE(update->revision == 32 && consumed.insert(update->id.ticket).second);
      KJ_REQUIRE(!queue.publish(update->id, 33, {}, true));
    }
  }
  for (auto& producer: producers) producer.join();
  KJ_REQUIRE(queue.size() == 0 && !queue.take().has_value());
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);

  auto next = queue.reserve(1, 82, 10);
  KJ_REQUIRE(next.has_value() && next->ticket != ids[0].ticket);
  auto wrong = *next; --wrong.leaseGeneration;
  KJ_REQUIRE(!queue.publish(wrong, 1, {}) && !queue.withdraw(wrong));
  wrong = *next; --wrong.processGeneration;
  KJ_REQUIRE(!queue.publish(wrong, 1, {}));
  wrong = *next; ++wrong.invocationSequence;
  KJ_REQUIRE(!queue.publish(wrong, 1, {}));
  KJ_REQUIRE(!queue.publish(ids[0], 100, {}) && !queue.publish(*next, 0, {}));
  KJ_REQUIRE(queue.publish(*next, 1, {1, 9}, true));
  KJ_REQUIRE(!queue.publish(*next, 2, {3, 10}) && !queue.withdraw(*next));
  auto terminal = queue.take();
  KJ_REQUIRE(terminal.has_value() && terminal->terminal && terminal->report.phases == 1);
  auto unused = queue.reserve(2, 82, 10, 64);
  KJ_REQUIRE(unused.has_value() && queue.withdraw(*unused));
  KJ_REQUIRE(!queue.reserve(3, 82, 10, UINT64_MAX).has_value());
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
}

void executionCompletionReservations() {
  struct Report {
    enum Kind { FINISHED, CLIENT_GONE, RETIRED, DRAINED } kind = FINISHED;
    uint32_t status = 0;
  };
  using Queue = ExecutionCompletions<Report>;
  constexpr size_t count = 64;
  auto memory = std::make_shared<NativeExecutionByteBudget>(Queue::RECORD_BYTES * count);
  Queue queue(memory);
  AdmissionCredits admission;
  std::map<uint64_t, AdmissionCredits::Reservation> credits;
  std::vector<ExecutionReturnId> ids;
  for (size_t i = 0; i < count; ++i) {
    auto id = queue.reserve(i + 1, 81, 9);
    KJ_REQUIRE(id.has_value());
    ids.push_back(*id);
    credits.emplace(id->ticket, admission.reserve(true));
  }
  KJ_REQUIRE(!queue.reserve(100, 81, 9).has_value());
  KJ_REQUIRE(!queue.take().has_value() && queue.size() == count);
  const auto full = memory->snapshot();
  KJ_REQUIRE(full[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == memory->limit);
  std::latch start(4);
  std::atomic<unsigned> duplicateCompletions{0};
  std::vector<std::thread> loops;
  for (size_t loop = 0; loop < 4; ++loop) loops.emplace_back([&, loop] {
    start.arrive_and_wait();
    for (size_t i = loop; i < count; i += 4) {
      const Report report{static_cast<Report::Kind>(i % 4), i % 4 == 0 ? 200u : 0u};
      KJ_REQUIRE(queue.publish(ids[i], report));
      if (queue.publish(ids[i], {Report::FINISHED, 599})) ++duplicateCompletions;
    }
  });
  // Do not pump the control consumer until every producer has finished. A full
  // mailbox cannot park a producer waiting for the consumer to make room.
  for (auto& loop : loops) loop.join();
  KJ_REQUIRE(duplicateCompletions.load() == 0, "duplicate completions cannot replace the first report");
  KJ_REQUIRE(memory->snapshot() == full && queue.size() == count);
  KJ_REQUIRE(admission.total() == count && admission.activeTotal() == count);
  std::set<uint64_t> settled;
  while (auto completion = queue.take()) {
    const auto& id = completion->id;
    KJ_REQUIRE(id.leaseGeneration == 81 && id.processGeneration == 9);
    KJ_REQUIRE(settled.insert(id.ticket).second);
    const auto index = id.invocationSequence - 1;
    KJ_REQUIRE(completion->report.kind == static_cast<Report::Kind>(index % 4));
    KJ_REQUIRE(completion->report.status == (index % 4 == 0 ? 200u : 0u));
    credits.at(id.ticket).release();
    credits.at(id.ticket).release();
    KJ_REQUIRE(!queue.publish(id, {Report::CLIENT_GONE, 0}));
    KJ_REQUIRE(admission.activeTotal() == count - settled.size());
  }
  KJ_REQUIRE(settled.size() == count && queue.size() == 0);
  KJ_REQUIRE(admission.total() == 0 && admission.activeTotal() == 0);
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);

  // Reusing a logical invocation after a generation change must not allow its
  // delayed completion, nor a forged/mismatched generation, to settle it.
  auto next = queue.reserve(ids[0].invocationSequence, 82, 10);
  KJ_REQUIRE(next.has_value() && next->ticket != ids[0].ticket);
  KJ_REQUIRE(!queue.publish(ids[0], {Report::FINISHED, 200}));
  auto stale = *next; stale.leaseGeneration = 81;
  KJ_REQUIRE(!queue.publish(stale, {Report::FINISHED, 200}));
  stale = *next; stale.processGeneration = 9;
  KJ_REQUIRE(!queue.publish(stale, {Report::FINISHED, 200}));
  stale = *next; ++stale.invocationSequence;
  KJ_REQUIRE(!queue.publish(stale, {Report::FINISHED, 200}));
  KJ_REQUIRE(!queue.take().has_value() && queue.size() == 1);
  std::atomic<unsigned> accepted{0};
  std::latch race(4); loops.clear();
  for (int i = 0; i < 4; ++i) loops.emplace_back([&, i] {
    race.arrive_and_wait();
    if (queue.publish(*next, {static_cast<Report::Kind>(i), 0})) ++accepted;
  });
  for (auto& loop : loops) loop.join();
  KJ_REQUIRE(accepted.load() == 1);
  KJ_REQUIRE(!queue.withdraw(*next), "a published completion must survive a withdrawal");
  auto result = queue.take();
  KJ_REQUIRE(result.has_value() && result->id == *next);
  KJ_REQUIRE(!queue.take().has_value() && queue.size() == 0);
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
  auto unissued = queue.reserve(77, 82, 10, 64);
  KJ_REQUIRE(unissued.has_value());
  auto wrong = *unissued; ++wrong.leaseGeneration;
  KJ_REQUIRE(!queue.withdraw(wrong) && queue.withdraw(*unissued));
  KJ_REQUIRE(queue.size() == 0 && !queue.publish(*unissued, {}));
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
  KJ_REQUIRE(!queue.reserve(78, 82, 10, UINT64_MAX));
  KJ_REQUIRE(!queue.reserve(78, 82, 10, UINT64_MAX - Queue::RECORD_BYTES, "overflow"));

  // CONTROL supplies the name at reservation. Publication needs only the ID,
  // even if the producer runs after the original name has been freed.
  const std::string expected = "a-long-invocation-outliving-the-grant";
  auto first = queue.reserve(80, 82, 10, 0, std::string(expected));
  auto second = queue.reserve(81, 83, 10, 0, "other");
  KJ_REQUIRE(first.has_value() && second.has_value() && queue.publish(*second, {}) && queue.publish(*first, {}));
  auto returned = queue.take();
  KJ_REQUIRE(returned.has_value() && returned->id == *second && returned->invocation == "other");
  returned = queue.take();
  KJ_REQUIRE(returned.has_value() && returned->id == *first && returned->invocation == expected);
  KJ_REQUIRE(queue.size() == 0 && memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
}

void executionBudgetReturnLifecycle() {
  static_assert(!std::is_copy_constructible_v<ExecutionBudgetReturns::Token>);
  static_assert(std::is_nothrow_move_constructible_v<ExecutionBudgetReturns::Token>);
  constexpr size_t count = 32;
  const std::string name = "returned-invocation";
  const auto charge = ExecutionBudgetReturns::RECORD_BYTES + name.size() + 3;
  auto memory = std::make_shared<NativeExecutionByteBudget>(charge * count);
  ExecutionBudgetReturns returns(memory);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  InvocationLeases leases(timer);
  std::vector<ExecutionGrant> grants;
  std::vector<InvocationLeaseGeneration> generations;
  for (size_t i = 0; i < count; ++i) {
    const auto invocation = name + (i < 10 ? "0" : "") + std::to_string(i);
    auto generation = leases.add(invocation, InvocationLeaseState{invocation, {4, 2}, 0, 100, nullptr, "ingress"});
    leases.holdBudget(invocation, generation);
    generations.push_back(generation);
    auto token = returns.reserve(invocation, i + 1, static_cast<uint64_t>(generation), 9);
    KJ_REQUIRE(token.has_value());
    grants.emplace_back(invocation, i + 1, static_cast<uint64_t>(generation), "process", 9, "hash", "{}", false);
    grants.back().budgetReturn = std::move(token);
  }
  KJ_REQUIRE(!returns.reserve(name + "99", 99, 99, 9));
  const auto full = memory->snapshot();
  KJ_REQUIRE(full[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == memory->limit);
  std::vector<std::thread> producers;
  std::latch start(4);
  // Destroy complete owned grants on four producer threads while control does
  // not consume. No callback or lease object accompanies the granted sender.
  for (size_t lane = 0; lane < 4; ++lane) {
    std::vector<ExecutionGrant> batch;
    for (size_t i = lane; i < count; i += 4) batch.push_back(std::move(grants[i]));
    producers.emplace_back([&start, batch = std::move(batch)]() mutable {
      start.arrive_and_wait();
      batch.clear();
    });
  }
  for (auto& producer : producers) producer.join();
  KJ_REQUIRE(memory->snapshot() == full && returns.size() == count);
  for (size_t i = 0; i < count; ++i) KJ_REQUIRE(leases.find(name + (i < 10 ? "0" : "") + std::to_string(i))->budgetHeld);
  // The original lease expires, is replaced, and then its queued old return
  // arrives. Identity matching must leave the replacement's budget untouched.
  leases.discard(name + "00", generations[0]);
  auto replacement = leases.add(name + "00", InvocationLeaseState{name, {4, 2}, 0, 100, nullptr, "ingress"});
  leases.holdBudget(name + "00", replacement);
  size_t settled = 0;
  while (auto returned = returns.take()) {
    KJ_REQUIRE(returned->id.processGeneration == 9);
    const auto index = returned->id.invocationSequence - 1;
    KJ_REQUIRE(returned->invocation == name + (index < 10 ? "0" : "") + std::to_string(index));
    const auto expired = leases.releaseBudget(returned->invocation,
        InvocationLeaseGeneration(returned->id.leaseGeneration), 200);
    KJ_REQUIRE(expired == (index != 0));
    ++settled;
  }
  KJ_REQUIRE(settled == count && returns.size() == 0);
  KJ_REQUIRE(leases.find(name + "00")->budgetHeld && leases.find(name + "00")->generation == replacement);
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);

  // Explicit release plus destruction cannot publish twice. A token also
  // remains safe if shutdown destroys the control receiver before transport.
  {
    auto token = returns.reserve(name, 40, 42, 10);
    KJ_REQUIRE(token.has_value() && token->release() && !token->release());
  }
  KJ_REQUIRE(returns.take().has_value() && !returns.take().has_value());
  std::optional<ExecutionBudgetReturns::Token> late;
  {
    ExecutionBudgetReturns owner(memory);
    late = owner.reserve(name, 41, 43, 10);
    KJ_REQUIRE(late.has_value());
  }
  late.reset();
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
}

void executionDestinationRetirement() {
  auto memory = std::make_shared<NativeExecutionByteBudget>(64 * 1024);
  ExecutionBudgetReturns returns(memory);
  auto original = std::make_shared<ExecutionDestination>("process", 9, "unix:/run/process-9.sock");
  auto successor = std::make_shared<ExecutionDestination>("process", 10, "unix:/run/process-10.sock");
  std::weak_ptr<const ExecutionDestination> observed = original;
  std::latch holding(4), inspect(1);
  std::vector<std::thread> readers;
  for (size_t lane = 0; lane < 4; ++lane) {
    ExecutionGrant grant("invocation-" + std::to_string(lane), lane + 1, lane + 11,
        "process", 9, "hash", "{}", false);
    grant.destination = original;
    grant.budgetReturn = returns.reserve(grant.invocationId, lane + 1, lane + 11, 9);
    KJ_REQUIRE(grant.destinationMatches() && grant.budgetReturn.has_value());
    readers.emplace_back([&holding, &inspect, grant = std::move(grant)]() mutable {
      KJ_REQUIRE(!grant.destination->isRetired());
      holding.count_down();
      // Exercise concurrent publication, not merely a read after thread join.
      while (!grant.destination->isRetired()) std::this_thread::yield();
      inspect.wait();
      KJ_REQUIRE(grant.destinationMatches());
      KJ_REQUIRE(grant.destination->address == "unix:/run/process-9.sock");
      KJ_REQUIRE(grant.destination->identity == "process:9");
      // A grant rejected before opening returns its reserved budget once even
      // when the control process owner is already gone. No control callback.
      KJ_REQUIRE(grant.budgetReturn->release() && !grant.budgetReturn->release());
    });
  }
  holding.wait();
  original->retire();
  original->retire();
  original.reset();
  KJ_REQUIRE(!observed.expired() && !successor->isRetired());
  inspect.count_down();
  for (auto& reader: readers) reader.join();
  KJ_REQUIRE(observed.expired() && !successor->isRetired());
  size_t count = 0;
  while (auto returned = returns.take()) {
    KJ_REQUIRE(returned->id.processGeneration == 9);
    KJ_REQUIRE(returned->id.invocationSequence + 10 == returned->id.leaseGeneration);
    ++count;
  }
  KJ_REQUIRE(count == 4 && returns.size() == 0);
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::ATTEMPT)] == 0);
  ExecutionGrant stale("old", 1, 1, "process", 9, "hash", "{}", false);
  stale.destination = successor;
  KJ_REQUIRE(!stale.destinationMatches());
  stale.destination = std::make_shared<ExecutionDestination>("other", 9, "unix:/run/other.sock");
  KJ_REQUIRE(!stale.destinationMatches());
}

void executionGrantHandoff() {
  using Handoff = ExecutionGrantHandoff;
  auto memory = std::make_shared<NativeExecutionByteBudget>(16 * 1024 * 1024);
  NativeStartReports starts(memory);
  ExecutionBudgetReturns budgets(memory);
  uint64_t sequence = 0;
  auto grant = [&] {
    const auto id = ++sequence;
    ExecutionGrant value(std::to_string(id), id, 3, "process", 9, "hash", "{}", false);
    value.nativeStart = starts.reserve(id, 3, 9);
    value.budgetReturn = budgets.reserve(value.invocationId, id, 3, 9);
    KJ_REQUIRE(value.nativeStart.has_value() && value.budgetReturn.has_value());
    return value;
  };
  auto settled = [&](unsigned count, unsigned pending = 0) {
    unsigned returned = 0, terminal = 0;
    while (budgets.take()) ++returned;
    while (auto event = starts.take()) {
      KJ_REQUIRE(event->terminal && !event->report.submitted && !event->report.admitted,
          "abandonment cannot submit native execution");
      ++terminal;
    }
    KJ_REQUIRE(returned == count && terminal == count && starts.size() == pending && budgets.size() == pending,
        returned, terminal, count, pending, starts.size(), budgets.size());
  };
  {
    auto receiver = Handoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
    auto sender = receiver->sender();
    KJ_REQUIRE(!receiver->take(), "pending take must not consume a future delivery");
    auto initial = grant();
    std::get<OrdinaryLoad>(initial.load).definition = std::make_shared<const std::string>(32768, 'x');
    auto before = memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::INGRESS)];
    KJ_REQUIRE(sender.publish(std::move(initial)) == Handoff::Published::ACCEPTED);
    KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::INGRESS)] >= before + 32768);
    KJ_REQUIRE(sender.publish(grant()) == Handoff::Published::ALREADY_SETTLED);
    settled(1, 1); // The accepted first grant is still waiting for its consumer.
    auto result = receiver->take(); KJ_REQUIRE(result.has_value() && result->grant.invocationSequence == 1);
    KJ_REQUIRE(!receiver->take(), "one grant cannot reach two consumers");
    receiver->cancel(); receiver.reset();
    KJ_REQUIRE(!budgets.take(), "receiver cancellation cannot revoke a taken grant");
    result.reset(); settled(1);
    KJ_REQUIRE(sender.publish(grant()) == Handoff::Published::CANCELLED); settled(1);
  }
  for (bool before: {true, false}) {
    auto receiver = Handoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
    auto sender = receiver->sender();
    if (before) receiver->cancel();
    KJ_REQUIRE(sender.publish(grant()) ==
        (before ? Handoff::Published::CANCELLED : Handoff::Published::ACCEPTED));
    receiver.reset(); settled(1);
  }
  {
    auto receiver = Handoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
    auto sender = receiver->sender();
    auto first = grant(), second = grant();
    std::barrier start(2);
    std::atomic<unsigned> accepted{0};
    auto publish = [&](ExecutionGrant value) {
      start.arrive_and_wait();
      const auto result = sender.publish(std::move(value));
      KJ_REQUIRE(result == Handoff::Published::ACCEPTED || result == Handoff::Published::ALREADY_SETTLED);
      if (result == Handoff::Published::ACCEPTED) ++accepted;
    };
    std::thread a(publish, std::move(first)), b(publish, std::move(second));
    a.join(); b.join(); KJ_REQUIRE(accepted == 1); settled(1, 1);
    std::barrier take(2); std::atomic<unsigned> consumed{0};
    auto consume = [&] {
      take.arrive_and_wait();
      if (auto result = receiver->take()) ++consumed;
    };
    std::thread x(consume), y(consume); x.join(); y.join();
    KJ_REQUIRE(consumed == 1); receiver.reset(); settled(1);
  }
  // Race publisher/cancellation after preparation, without a model or event
  // loop involved. Every reservation must settle exactly once without Open.
  for (unsigned i = 0; i < 128; ++i) {
    auto receiver = Handoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
    auto sender = receiver->sender(); auto value = grant();
    std::barrier start(2);
    std::thread publisher([&start, sender, value = std::move(value)]() mutable {
      start.arrive_and_wait();
      const auto result = sender.publish(std::move(value));
      KJ_REQUIRE(result == Handoff::Published::ACCEPTED || result == Handoff::Published::CANCELLED);
    });
    start.arrive_and_wait(); receiver->cancel(); publisher.join();
    KJ_REQUIRE(!receiver->take()); receiver.reset(); settled(1);
  }
  {
    auto tiny = std::make_shared<NativeExecutionByteBudget>(Handoff::RECORD_BYTES);
    auto receiver = Handoff::reserve(tiny); KJ_REQUIRE(receiver.has_value());
    KJ_REQUIRE(!Handoff::reserve(tiny), "reserve before retaining handoff state");
    {
      auto sender = receiver->sender();
      KJ_REQUIRE(sender.publish(grant()) == Handoff::Published::NO_MEMORY);
      KJ_REQUIRE(!receiver->take()); settled(1); receiver.reset();
      KJ_REQUIRE(tiny->snapshot()[static_cast<size_t>(NativeExecutionBytes::INGRESS)] == Handoff::RECORD_BYTES,
          "weak publisher still retains the charged shared allocation");
      KJ_REQUIRE(!Handoff::reserve(tiny), "a stale producer cannot hide its retained memory");
    }
    KJ_REQUIRE(tiny->snapshot() == NativeExecutionByteBudget::Totals{});
  }
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
}

void executionGrantOwnership() {
  {
    OrdinaryDefinitions cache;
    uint builds = 0;
    auto original = [&] {
      ++builds;
      return std::string(R"(,"variables":[{"name":"STABLE","type":"text","value":"v1"}])");
    };
    auto plan = cache.get("tenant-A:revision-1", original);
    KJ_REQUIRE(cache.get("tenant-A:revision-1", original) == plan && builds == 1);
    KJ_REQUIRE(cache.get("tenant-B:revision-1", original) != plan);
    KJ_REQUIRE(cache.get("tenant-A:revision-2", original) != plan);
    const std::string prefix = R"({"invocationId":"first")";
    const std::string dynamic = prefix + R"(,"rootPlan":{"versionFingerprint":"x"}})";
    LoadFallback old{plan, R"(,"secrets":[{"name":"S","value":"old"}])", prefix.size()};
    LoadFallback fresh{plan, R"(,"secrets":[{"name":"S","value":"new"}])", prefix.size()};
    // Metadata is shared, while the two grants use their own deployment views.
    KJ_REQUIRE(old.full(dynamic) == prefix + *plan + old.secrets + "}");
    KJ_REQUIRE(fresh.full(dynamic) == prefix + *plan + fresh.secrets + "}");
    KJ_REQUIRE(plan->find("secrets") == std::string::npos);
    for (size_t i = 0; i <= OrdinaryDefinitions::MAX_BYTES / 32768; ++i) {
      cache.get(std::to_string(i), [] { return std::string(32768, 'x'); });
    }
    KJ_REQUIRE(cache.get("tenant-A:revision-1", original) != plan);
    KJ_REQUIRE(old.full(dynamic) == prefix + *plan + old.secrets + "}",
        "eviction must not change a grant already in the mailbox");
  }
  static_assert(!std::is_copy_constructible_v<ExecutionGrant>);
  static_assert(std::is_nothrow_move_constructible_v<ExecutionGrant>);
  auto produce = [] {
    std::string invocation = "invocation-37", process = "process-9", hash(64, 'a');
    std::string descriptor = R"({"invocationId":"invocation-37","nested":{"order":37}})";
    ExecutionGrant grant(invocation, 37, 81, process, 9, hash, descriptor, false);
    // Change and destroy the producer's inputs before the consumer runs.
    invocation.assign(200, 'x'); process.clear(); hash.clear(); descriptor.assign(1000, 'y');
    return grant;
  };
  auto grant = produce();
  auto consume = [](ExecutionGrant value) {
    KJ_REQUIRE(value.matches("invocation-37", 37, "process-9", 9));
    KJ_REQUIRE(!value.matches("replacement", 37, "process-9", 9));
    KJ_REQUIRE(!value.matches("invocation-37", 38, "process-9", 9));
    KJ_REQUIRE(!value.matches("invocation-37", 37, "other-process", 9));
    KJ_REQUIRE(!value.matches("invocation-37", 37, "process-9", 10));
    KJ_REQUIRE(value.leaseGeneration == 81 && value.definitionHash == std::string(64, 'a') && !value.threadedSql);
    KJ_REQUIRE(value.descriptor == R"({"invocationId":"invocation-37","nested":{"order":37}})");
  };
  consume(std::move(grant));
}

void ingressRoutingView() {
  using Kind = DeploymentState::Selection::Kind;
  DeploymentInput input;
  auto version = [&](const char* worker, const char* revision, std::vector<BindingDefinition> bindings = {},
                     std::vector<std::string> secrets = {}) {
    auto value = std::make_shared<VersionDefinition>();
    value->workerId = worker;
    value->versionId = revision;
    value->format = "v2";
    value->compatibilityDate = "2026-01-01";
    value->mainModule = "index.js";
    value->contentHash = deploymentSha256(value->key());
    value->bindings = std::move(bindings);
    value->secrets = std::move(secrets);
    value->definitionHash = deploymentSha256(definitionEncoding(*value));
    input.versions.emplace(value->key(), value);
    return versionPin(*value);
  };
  const auto root = version("alpha/root", "one", {{"API", "alpha/child", {}}});
  const auto childOne = version("alpha/child", "one");
  const auto childTwo = version("alpha/child", "two");
  const auto other = version("beta/root", "one", {}, {"INPUT"});
  input.active = {{root.workerId, root}, {childOne.workerId, childOne}, {other.workerId, other}};
  input.routes = {{"tenant.example", "/app", other.workerId}, {"*", "/app", root.workerId},
                  {"tenant.example", "/app/deep", root.workerId}};
  // Find two beta routes that exercise both kinds of sharing, regardless of the
  // standard library's string hash. Only the two alpha slots change on the flip.
  const std::string changedSlot = "*/app";
  const auto changedBucket = RoutingViewTest::bucketIndex(changedSlot);
  const auto deepBucket = RoutingViewTest::bucketIndex("tenant.example/app/deep");
  const std::string sharingHost = "sharing.example";
  std::string collidingPath, separatePath;
  for (size_t i = 0; i < 65536 && (collidingPath.empty() || separatePath.empty()); ++i) {
    auto path = "/sharing/" + std::to_string(i);
    auto index = RoutingViewTest::bucketIndex(sharingHost + path);
    if (index == changedBucket && collidingPath.empty()) collidingPath = std::move(path);
    else if (index != changedBucket && index != deepBucket && separatePath.empty()) separatePath = std::move(path);
  }
  KJ_REQUIRE(!collidingPath.empty() && !separatePath.empty());
  input.routes.push_back({sharingHost, collidingPath, other.workerId});
  input.routes.push_back({sharingHost, separatePath, other.workerId});
  uint64_t revision = 1;
  auto deployment = DeploymentState::fromInput(input, revision, 1);
  const auto secretKey = deploymentSecretKey(other.workerId, "INPUT");
  deployment.apply({{secretKey, secretRecordJson("fixture-one", 1)}}, false, ++revision);
  const auto read = [](const IngressRoutingView& view, const char* path) {
    return view.select("Tenant.Example.", path);
  };
  const IngressRoutingView beforeRevocation(deployment, nullptr);
  const auto direct = read(beforeRevocation, "/app");
  KJ_REQUIRE(direct.kind == Kind::SELECTED && direct.workerId == other.workerId, direct.reason.c_str());
  deployment.apply({{secretKey, secretRecordJson("fixture-two", 2)}}, false, ++revision);
  const auto rotated = read(IngressRoutingView(deployment, nullptr), "/app");
  KJ_REQUIRE(rotated.version == direct.version && rotated.pins == direct.pins);
  const auto* liveSecret = deployment.secret(other.workerId, "INPUT");
  KJ_REQUIRE(liveSecret && liveSecret->value == "fixture-two");
  deployment.apply({{secretKey, std::nullopt}}, false, ++revision);
  KJ_REQUIRE(read(IngressRoutingView(deployment, nullptr), "/app").kind == Kind::WORKER_INVALID);
  KJ_REQUIRE(read(beforeRevocation, "/app").version == direct.version);
  KJ_REQUIRE(deployment.missingSecrets(*direct.version) == std::vector<std::string>{"INPUT"},
      "current secret checks must still see revocation for a retained definition");

  TenantView tenants;
  TenantRecord alpha, beta;
  alpha.name = "alpha";
  beta.name = "beta";
  alpha.hostnames = {"tenant.example"};
  tenants.update({{alpha.name, alpha}, {beta.name, beta}}, 1, true);
  const IngressRoutingView first(deployment, &tenants);
  const auto firstRoute = read(first, "/app");
  KJ_REQUIRE(firstRoute.kind == Kind::SELECTED && firstRoute.workerId == root.workerId);
  KJ_REQUIRE(firstRoute.pins->at(childOne.workerId) == childOne);
  KJ_REQUIRE(read(first, "/app/deep/end").routeKey == "tenant.example/app/deep");
  KJ_REQUIRE(read(first, "/app-other").kind == Kind::NOT_FOUND);
  KJ_REQUIRE(first.select("tenant.example/invalid", "/app").kind == Kind::NOT_FOUND);

  const auto beforeFlip = deployment.routingView();
  const auto key = deploymentActiveKey(childOne.workerId);
  deployment.apply({{key, activePointerJson(childTwo.versionId, childTwo.definitionHash)}}, false, ++revision);
  const auto afterFlip = deployment.routingView();
  const auto* oldAlpha = RoutingViewTest::entry(*beforeFlip, changedSlot);
  const auto* newAlpha = RoutingViewTest::entry(*afterFlip, changedSlot);
  KJ_REQUIRE(oldAlpha && newAlpha && oldAlpha != newAlpha, "the changed route must get a new entry");
  KJ_REQUIRE(RoutingViewTest::bucket(*beforeFlip, changedSlot) != RoutingViewTest::bucket(*afterFlip, changedSlot),
      "the changed slot must get a new bucket");
  for (const auto& path : {collidingPath, separatePath}) {
    const auto slot = sharingHost + path;
    const auto* oldBeta = RoutingViewTest::entry(*beforeFlip, slot);
    KJ_REQUIRE(oldBeta && RoutingViewTest::entry(*afterFlip, slot) == oldBeta,
        "an unchanged route must share its lookup entry even if its bucket was copied");
    for (const auto& view : {beforeFlip, afterFlip}) {
      const auto selected = view->select(sharingHost, path, nullptr);
      KJ_REQUIRE(selected.kind == Kind::WORKER_INVALID && selected.routeKey == slot &&
          selected.workerId == other.workerId);
    }
  }
  const auto separateSlot = sharingHost + separatePath;
  KJ_REQUIRE(RoutingViewTest::bucket(*beforeFlip, separateSlot) == RoutingViewTest::bucket(*afterFlip, separateSlot),
      "an untouched slot bucket must be shared");
  const IngressRoutingView second(deployment, &tenants);
  KJ_REQUIRE(read(second, "/app").pins->at(childTwo.workerId) == childTwo);
  KJ_REQUIRE(read(first, "/app").pins->at(childOne.workerId) == childOne,
      "a retained route must still select the old transitive pins");

  deployment.apply({{key, std::nullopt}}, false, ++revision);
  const auto invalid = read(IngressRoutingView(deployment, &tenants), "/app");
  KJ_REQUIRE(invalid.kind == Kind::WORKER_INVALID && !invalid.reason.empty());
  KJ_REQUIRE(read(second, "/app").kind == Kind::SELECTED);

  IngressRoutingPublication publication;
  IngressRoutingPublication::Reader retained(publication), latest(publication);
  KJ_REQUIRE(latest.get() == nullptr && latest.revision() == 0);
  publication.publish(IngressRoutingView(deployment, &tenants));
  const auto* beforeSharing = retained.get();
  KJ_REQUIRE(beforeSharing && retained.revision() == 1);
  beta.hostnames = alpha.hostnames;
  tenants.update({{alpha.name, alpha}, {beta.name, beta}}, 3, true);
  const IngressRoutingView shared(deployment, &tenants);
  publication.publish(shared);
  const auto* afterSharing = latest.get();
  KJ_REQUIRE(afterSharing && latest.revision() == 2);
  KJ_REQUIRE(read(*beforeSharing, "/app").kind == Kind::WORKER_INVALID);
  KJ_REQUIRE(read(*afterSharing, "/app").kind == Kind::NOT_FOUND, "a hostname-only change must publish");
  publication.publish(shared);
  KJ_REQUIRE(latest.get() == afterSharing && latest.revision() == 2,
      "unchanged routing inputs keep the same publication and cached handle");
  KJ_REQUIRE(read(shared, "/app").kind == Kind::NOT_FOUND);
  KJ_REQUIRE(read(first, "/app").kind == Kind::SELECTED);
  tenants.update({{beta.name, beta}}, 2, true);
  KJ_REQUIRE(read(IngressRoutingView(deployment, &tenants), "/app").kind == Kind::NOT_FOUND,
      "a late tenant revision must not replace the hostname owners");

  const auto damaged = deploymentRouteKey("tenant.example", "/app");
  deployment.apply({{damaged, "{"}}, false, ++revision);
  KJ_REQUIRE(read(IngressRoutingView(deployment, &tenants), "/app").kind == Kind::ROUTE_INVALID);
  KJ_REQUIRE(read(shared, "/app").kind == Kind::NOT_FOUND);
  deployment.apply({{damaged, std::nullopt}}, false, ++revision);
  KJ_REQUIRE(read(IngressRoutingView(deployment, nullptr), "/app").kind == Kind::WORKER_INVALID);
}

// The pre-view DeploymentState::route() at f5bf5c4, using the live catalog's
// public accessors. Rebuild its prefix lengths without the production view.
class LegacyRoutingReference {
public:
  explicit LegacyRoutingReference(const DeploymentState& state): state(state) {
    for (const auto& [key, route] : state.routes()) {
      if (!route.slotPrefix.empty()) lengths.insert(route.slotPrefix.size());
    }
  }

  DeploymentState::Selection select(const std::string& rawHost, const std::string& path,
      const std::string* owner) const {
    using Selection = DeploymentState::Selection;
    const auto host = requestHost(rawHost);
    if (host.find('/') != std::string::npos) return {};
    for (auto length = lengths.rbegin(); length != lengths.rend(); ++length) {
      if (*length > path.size()) continue;
      const auto prefix = path.substr(0, *length);
      if (path.size() != prefix.size() && !prefix.ends_with('/') && path[prefix.size()] != '/') continue;
      for (const auto& candidate : {host, std::string("*")}) {
        auto found = state.routes().find(candidate + prefix);
        if (found == state.routes().end() || found->second.slotPrefix != prefix ||
            found->second.slotHost != candidate) continue;
        const auto& route = found->second;
        if (owner && !route.value.workerId.empty() && tenantOf(route.value.workerId) != *owner) continue;
        Selection result;
        result.routeKey = found->first;
        result.workerId = route.value.workerId;
        if (!route.error.empty()) {
          result.kind = Selection::Kind::ROUTE_INVALID;
          result.reason = route.error;
        } else if (const auto* worker = state.worker(result.workerId); !worker || !worker->valid) {
          result.kind = Selection::Kind::WORKER_INVALID;
          result.reason = route.reason;
        } else {
          result.kind = Selection::Kind::SELECTED;
          result.version = worker->version;
          result.pins = worker->closure;
        }
        return result;
      }
    }
    return {};
  }

private:
  const DeploymentState& state;
  std::set<size_t> lengths;
};

bool sameRouteSelection(const DeploymentState::Selection& actual, const DeploymentState::Selection& expected) {
  return actual.kind == expected.kind && actual.routeKey == expected.routeKey && actual.workerId == expected.workerId &&
      actual.reason == expected.reason && actual.version == expected.version && actual.pins == expected.pins;
}

void ingressRoutingDifferential(uint32_t seed) {
  using Selection = DeploymentState::Selection;
  constexpr size_t steps = 4000;
  constexpr size_t versionsPerWorker = 3;
  const std::array<std::string, 3> tenantNames = {"alpha", "beta", "gamma"};
  const std::array<std::string, 3> workerNames = {"w0", "w1", "w2"};
  const std::array<std::string, 4> hosts = {"*", "a.example", "b.example", "c.example"};
  const std::array<std::string, 8> prefixes = {"/", "/app", "/app/deep", "/app/deep/er", "/x", "/alpha", "/alpha/",
      "/app-other"};
  const std::array<std::string, 7> probeHosts = {"a.example", "A.Example.", "b.example", "c.example", "d.example",
      "a.example/x", "*"};
  const std::array<std::string, 15> probePaths = {"/", "/app", "/app/", "/app/deep", "/app/deep/end", "/app-other",
      "/app-other/x", "/x", "/x/y", "/alpha", "/alpha/z", "/nothing", "/app/deep/er", "/app/deep/erx", ""};
  std::mt19937 random(seed);
  // Use the same mutation sequence with each standard library.
  auto pick = [&](size_t n) { return random() % n; };
  std::vector<std::string> workers;
  std::vector<VersionDefinition> definitions;
  for (const auto& tenant : tenantNames) for (const auto& name : workerNames) {
    const auto& worker = workers.emplace_back(tenant + "/" + name);
    for (size_t v = 0; v < versionsPerWorker; ++v) {
      auto& definition = definitions.emplace_back();
      definition.workerId = worker;
      definition.versionId = "v" + std::to_string(v);
      definition.format = "v2";
      definition.compatibilityDate = "2026-01-01";
      definition.mainModule = "index.js";
      definition.contentHash = deploymentSha256(definition.key());
      for (size_t b = 0, count = pick(3); b < count; ++b)
        definition.bindings.push_back({"B" + std::to_string(b), tenant + "/" + workerNames[pick(workerNames.size())], {}});
      if (pick(4) == 0) definition.secrets.push_back("S1");
      definition.definitionHash = deploymentSha256(definitionEncoding(definition));
    }
  }

  const auto wrongHash = deploymentSha256("wrong");
  auto changeKey = [&]() -> DeploymentState::Change {
    switch (pick(10)) {
      case 0: case 1: {
        const auto& definition = definitions[pick(definitions.size())];
        auto key = deploymentDefinitionKey(definition.workerId, definition.versionId);
        if (pick(4) == 0) return {key, std::nullopt};
        return {key, pick(12) == 0 ? "{" : definitionJson(definition)};
      }
      case 2: case 3: case 4: {
        const auto worker = pick(workers.size());
        auto key = deploymentActiveKey(workers[worker]);
        const auto& definition = definitions[worker * versionsPerWorker + pick(versionsPerWorker)];
        switch (pick(12)) {
          case 0: return {key, std::nullopt};
          case 1: return {key, "{"};
          case 2: return {key, activePointerJson(definition.versionId, wrongHash)};
          default: return {key, activePointerJson(definition.versionId, definition.definitionHash)};
        }
      }
      case 5: {
        auto key = deploymentSecretKey(workers[pick(workers.size())], "S1");
        switch (pick(6)) {
          case 0: case 1: return {key, std::nullopt};
          case 2: return {key, "{"};
          default: return {key, secretRecordJson("fixture-" + std::to_string(pick(3)), 1)};
        }
      }
      default: {
        const auto hostIndex = pick(hosts.size());
        const auto& host = hosts[hostIndex];
        const auto& prefix = prefixes[pick(prefixes.size())];
        auto key = deploymentRouteKey(host, prefix);
        auto kind = pick(12);
        if (kind < 3) return {key, std::nullopt};
        if (kind == 3) return {key, "{"};
        const auto& target = kind == 4 ? hosts[(hostIndex + 1) % hosts.size()] : host;
        const auto worker = kind == 5 ? "delta/w0" : workers[pick(workers.size())];
        return {key, routeValueJson({target, prefix, worker})};
      }
    }
  };

  struct Expected { Selection selection; VersionPins pins; };
  struct Retained { IngressRoutingView view; std::vector<Expected> expected; };
  std::deque<Retained> retained;
  std::map<std::string, std::string> keys, owners;
  DeploymentState deployment;
  TenantView tenants;
  uint64_t tenantRevision = 0;
  size_t compared = 0, retainedCompared = 0, forkCompared = 0, fullApplies = 0, ownerChangedResult = 0;
  size_t selected = 0, workerInvalid = 0, routeInvalid = 0, absent = 0, bindingPins = 0;
  auto compare = [&](const Selection& actual, const Selection& expected, size_t step, const std::string& host,
                     const std::string& path, const char* mode) {
    KJ_REQUIRE(sameRouteSelection(actual, expected), mode, seed, step, host.c_str(), path.c_str(),
        static_cast<int>(actual.kind), static_cast<int>(expected.kind), actual.routeKey.c_str(), expected.routeKey.c_str(),
        actual.reason.c_str(), expected.reason.c_str());
  };
  for (size_t step = 1; step <= steps; ++step) {
    std::vector<DeploymentState::Change> changes;
    for (size_t i = 0, count = 1 + pick(3); i < count; ++i) {
      auto change = changeKey();
      if (change.value) keys[change.key] = *change.value;
      else keys.erase(change.key);
      changes.push_back(std::move(change));
    }
    const bool full = pick(40) == 0;
    if (full) {
      ++fullApplies;
      changes.clear();
      for (const auto& [key, value] : keys) changes.push_back({key, value});
    }
    deployment.apply(changes, full, step);
    if (step == 1 || pick(6) == 0) {
      std::map<std::string, std::optional<TenantRecord>> named;
      for (const auto& name : tenantNames) {
        TenantRecord record;
        record.name = name;
        for (size_t h = 1; h < hosts.size(); ++h) if (pick(4) == 0) record.hostnames.push_back(hosts[h]);
        named.emplace(name, std::move(record));
      }
      owners.clear();
      for (size_t h = 1; h < hosts.size(); ++h) {
        std::vector<std::string> matches;
        for (const auto& [name, record] : named) {
          if (std::find(record->hostnames.begin(), record->hostnames.end(), hosts[h]) != record->hostnames.end())
            matches.push_back(name);
        }
        // An explicitly shared host was indexed under the empty tenant.
        if (!matches.empty()) owners.emplace(hosts[h], matches.size() == 1 ? matches.front() : "");
      }
      tenants.update(named, ++tenantRevision, true);
    }
    if (pick(50) == 0) {
      DeploymentState fork = deployment;
      fork.apply({changeKey()}, false, step + 1);
      const LegacyRoutingReference reference(fork);
      const IngressRoutingView forked(fork, nullptr);
      for (const auto& host : probeHosts) for (const auto& path : probePaths) {
        compare(forked.select(host, path), reference.select(host, path, nullptr), step, host, path, "fork");
        ++forkCompared;
      }
    }

    const LegacyRoutingReference reference(deployment);
    const IngressRoutingView withTenants(deployment, &tenants), withoutTenants(deployment, nullptr);
    const bool keep = step % 13 == 0;
    Retained snapshot{withTenants, {}};
    for (const auto& host : probeHosts) {
      auto found = owners.find(requestHost(host));
      const auto* owner = found == owners.end() ? nullptr : &found->second;
      for (const auto& path : probePaths) {
        const auto expected = reference.select(host, path, owner);
        const auto plain = reference.select(host, path, nullptr);
        compare(withTenants.select(host, path), expected, step, host, path, "with tenants");
        compare(withoutTenants.select(host, path), plain, step, host, path, "without tenants");
        compared += 2;
        if (owner && !sameRouteSelection(expected, plain)) ++ownerChangedResult;
        switch (expected.kind) {
          case Selection::Kind::SELECTED:
            ++selected;
            if (expected.pins && expected.pins->size() > 1) ++bindingPins;
            break;
          case Selection::Kind::WORKER_INVALID: ++workerInvalid; break;
          case Selection::Kind::ROUTE_INVALID: ++routeInvalid; break;
          case Selection::Kind::NOT_FOUND: ++absent; break;
        }
        if (keep) snapshot.expected.push_back({expected, expected.pins ? *expected.pins : VersionPins{}});
      }
    }
    for (const auto& old : retained) {
      size_t i = 0;
      for (const auto& host : probeHosts) for (const auto& path : probePaths) {
        const auto actual = old.view.select(host, path);
        const auto& expected = old.expected[i++];
        compare(actual, expected.selection, step, host, path, "retained view");
        KJ_REQUIRE(!actual.pins || *actual.pins == expected.pins, "retained Binding pins changed",
            seed, step, host.c_str(), path.c_str());
        ++retainedCompared;
      }
    }
    if (keep) {
      retained.push_back(std::move(snapshot));
      if (retained.size() > 4) retained.pop_front();
    }
  }
  KJ_REQUIRE(fullApplies && forkCompared && retainedCompared && ownerChangedResult && selected && workerInvalid &&
      routeInvalid && absent && bindingPins, "routing differential coverage", seed);
  std::cout << "seed=" << seed << " steps=" << steps << " current=" << compared << " forks=" << forkCompared
            << " retained=" << retainedCompared << " fullApplies=" << fullApplies << " selected=" << selected
            << " workerInvalid=" << workerInvalid << " routeInvalid=" << routeInvalid << " absent=" << absent
            << " bindingPins=" << bindingPins << " ownerChangedResult=" << ownerChangedResult << std::endl;
}

void admissionCreditLifetime() {
  AdmissionCredits owner;
  auto original = owner.reserve(true);
  auto root = std::move(original);
  auto nested = owner.reserve(false);
  original.release();
  KJ_REQUIRE(owner.roots() == 1 && owner.nested() == 1);
  root.release();
  { auto replacement = owner.reserve(true);
    root.release();
    KJ_REQUIRE(owner.roots() == 1, "duplicate completion debited a new credit"); }
  KJ_REQUIRE(owner.total() == 1);
  nested.release();
  KJ_REQUIRE(owner.total() == 0);
  { auto durable = owner.reserve(false);
    KJ_REQUIRE(owner.nested() == 1); }
  KJ_REQUIRE(owner.total() == 0 && owner.activeTotal() == 0);

  {
    auto answered = owner.reserve(false);
    answered.returnAdmission();
    KJ_REQUIRE(owner.nested() == 0,
        "response completion returns node admission");
    KJ_REQUIRE(owner.activeRoots() == 0 && owner.activeNested() == 1,
        "the answered transport still counts as executing");

    auto transport = std::move(answered);
    auto replacement = owner.reserve(false);
    answered.release();
    transport.returnAdmission();
    KJ_REQUIRE(owner.nested() == 1 && owner.activeNested() == 2,
        "the replacement uses the returned credit while both transports are active");
    transport.release();
    transport.release();
    KJ_REQUIRE(owner.nested() == 1 && owner.activeNested() == 1,
        "teardown only returns the answered transport's execution count");
  }
  KJ_REQUIRE(owner.total() == 0 && owner.activeTotal() == 0);

  {
    AdmissionCredits retiring;
    auto stopped = retiring.reserve(false);
    retiring.stop();
    stopped.release();
    KJ_REQUIRE(retiring.total() == 1 && retiring.activeTotal() == 1, "a stopped owner must ignore completion");
  }

  std::optional<AdmissionCredits::Reservation> late;
  std::weak_ptr<const void> oldOwner;
  {
    AdmissionCredits retiring;
    oldOwner = AdmissionCreditsTest::observeOwner(retiring);
    late.emplace(retiring.reserve(true));
    KJ_REQUIRE(!oldOwner.expired() && retiring.total() == 1);
  }
  KJ_REQUIRE(oldOwner.expired(), "a live reservation must not extend its owner's lifetime");
  auto live = owner.reserve(true);
  late->release();
  KJ_REQUIRE(owner.total() == 1,
      "a late completion from the retired owner must not touch a live owner");
}

struct TempDir {
  std::string path = (std::filesystem::temp_directory_path() / "coworkerd-contract-XXXXXX").string();
  TempDir() { KJ_REQUIRE(::mkdtemp(path.data()) != nullptr); }
  ~TempDir() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  std::filesystem::path operator/(const char* file) const { return std::filesystem::path(path) / file; }
};

void durableHomePlan() {
  constexpr uint64_t MiB = 1ull << 20;
  KJ_REQUIRE(planDurableHomes(327 * MiB, 0, 200, true).ceiling == 200);
  const auto smallHomes = planDurableHomes(327 * MiB, 0, 200);
  KJ_REQUIRE(smallHomes.requested == 512 && smallHomes.ceiling == 512 && smallHomes.threadsPerGeneration == 163);
  const auto taskLimitedHomes = planDurableHomes(2621 * MiB, 0, 400);
  KJ_REQUIRE(taskLimitedHomes.requested == 2621 && taskLimitedHomes.ceiling == 400 &&
      taskLimitedHomes.threadsPerGeneration == 400);
  const auto configuredHomes = planDurableHomes(327 * MiB, 6, 200);
  KJ_REQUIRE(configuredHomes.ceiling == 6 && configuredHomes.threadsPerGeneration == 6);
  KJ_REQUIRE(planDurableHomes(327 * MiB, 6, 5).ceiling == 5);

}

void durableAdmissionBudget() {
  constexpr ExecutionSlots defaults{3, 1}, constrained{1, 1}, empty{0, 0}, onlyDurable{0, 1};
  static_assert(defaults.fixedThreads() == 145 && constrained.fixedThreads() == 91);
  static_assert(empty.count() == 0 && poolDescriptors(0, 0) == 256);
  static_assert(onlyDurable.fixedThreads() == 64);
  static_assert(poolDescriptors(3, 1) == 770 && poolDescriptors(1, 1) == 514);
  const auto descriptors = poolDescriptors(0, 1);
  KJ_REQUIRE(descriptors == 256 + 128 + 2);
  const auto hardLimit = descriptors + OTHER_INGRESS_DESCRIPTORS + DESCRIPTORS_PER_WEBSOCKET;
  KJ_REQUIRE(planIngressDescriptors(0, hardLimit - 1, descriptors, 1).webSockets == 0);
  const auto minimal = planIngressDescriptors(0, hardLimit, descriptors, 1);
  KJ_REQUIRE(minimal.webSockets == 1 && minimal.softLimit == hardLimit);

  using Refusal = PreExecutionRefusal;
  const auto retired = durableStartRefusalContract(Refusal::RETIRING);
  KJ_REQUIRE(retired.status == 503 && std::string_view(retired.code) == "DO_UNAVAILABLE" &&
      retired.notExecuted && retired.retryable);
  const auto capacity = durableStartRefusalContract(Refusal::CAPACITY);
  KJ_REQUIRE(capacity.status == 503 && std::string_view(capacity.code) == "OVERLOADED" &&
      capacity.notExecuted && capacity.retryable);
  const auto unavailable = durableStartRefusalContract(Refusal::UNAVAILABLE);
  KJ_REQUIRE(unavailable.status == 503 && std::string_view(unavailable.code) == "DO_UNAVAILABLE" &&
      unavailable.notExecuted && unavailable.retryable);
  const auto canceled = durableStartRefusalContract(Refusal::LEASE_EXPIRED);
  KJ_REQUIRE(canceled.status == 503 && std::string_view(canceled.code) == "LEASE_EXPIRED" &&
      canceled.notExecuted && !canceled.retryable);
  const auto evaluation = durableStartRefusalContract(Refusal::LOAD_EVALUATION_FAILED);
  KJ_REQUIRE(evaluation.status == 503 && std::string_view(evaluation.code) == "LOAD_FAILED" &&
      std::string_view(evaluation.category) == "evaluation" && evaluation.notExecuted && !evaluation.retryable);
  const auto package = durableStartRefusalContract(Refusal::LOAD_PACKAGE_UNAVAILABLE);
  KJ_REQUIRE(package.status == 503 && std::string_view(package.code) == "LOAD_FAILED" &&
      std::string_view(package.category) == "package-unavailable" && package.notExecuted && package.retryable);
  const auto limit = durableStartRefusalContract(Refusal::LOAD_LIMIT_EXCEEDED);
  KJ_REQUIRE(limit.status == 503 && std::string_view(limit.code) == "LOAD_FAILED" &&
      std::string_view(limit.category) == "limit" && limit.notExecuted && !limit.retryable);
  const auto wal = durableStartRefusalContract(Refusal::WAL_UNAVAILABLE);
  KJ_REQUIRE(wal.status == 503 && std::string_view(wal.code) == "DO_UNAVAILABLE" && wal.notExecuted && wal.retryable);
  const auto route = durableStartRefusalContract(Refusal::INVALID_DURABLE_ROUTE);
  KJ_REQUIRE(route.status == 503 && std::string_view(route.code) == "DO_UNAVAILABLE" &&
      route.notExecuted && !route.retryable);
  const auto unanswered = durableStartRefusalContract(Refusal::NONE);
  KJ_REQUIRE(unanswered.status == 503 && std::string_view(unanswered.code) == "RESULT_UNCERTAIN" &&
      !unanswered.notExecuted && !unanswered.retryable);
}

// An alarm answer counts against the retries when the handler failed or the Worker's own code cannot be loaded; a
// code package that cannot be fetched or verified, and a refusal before the handler, count against nothing.
void alarmAnswerClassification() {
  using Refusal = PreExecutionRefusal;
  const auto counted = [](Refusal refusal) {
    const auto contract = durableStartRefusalContract(refusal);
    return alarmAnswerFailed(contract.status, contract.code, contract.category);
  };
  KJ_REQUIRE(alarmAnswerFailed(500, "EXECUTION_FAILED", ""), "a handler that threw is a failed attempt");
  KJ_REQUIRE(counted(Refusal::LOAD_EVALUATION_FAILED), "code that cannot be evaluated is a failed attempt");
  KJ_REQUIRE(counted(Refusal::LOAD_LIMIT_EXCEEDED), "code over its limit while loading is a failed attempt");
  KJ_REQUIRE(!counted(Refusal::LOAD_PACKAGE_UNAVAILABLE), "a package that cannot be fetched is not counted");
  KJ_REQUIRE(!counted(Refusal::UNAVAILABLE), "an unavailable durable owner is not counted");
}

void peerHalfClose() {
  auto io = kj::setupAsyncIo();
  int fds[2];
  KJ_REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  auto server = io.lowLevelProvider->wrapSocketFd(fds[0], kj::LowLevelAsyncIoProvider::TAKE_OWNERSHIP);
  auto client = io.lowLevelProvider->wrapSocketFd(fds[1], kj::LowLevelAsyncIoProvider::TAKE_OWNERSHIP);

  auto halfClosed = server->whenPeerClosedWrite();
  kj::byte request = 'q';
  client->write(kj::arrayPtr(&request, 1)).wait(io.waitScope);
  KJ_REQUIRE(!halfClosed.poll(io.waitScope), "readable data alone is not a half-close");
  client->shutdownWrite();
  io.provider->getTimer().timeoutAfter(2 * kj::SECONDS, kj::mv(halfClosed)).wait(io.waitScope);

  kj::byte received = 0;
  KJ_REQUIRE(server->tryRead(&received, 1, 1).wait(io.waitScope) == 1 && received == request,
      "half-close notification must preserve unread input");
  KJ_REQUIRE(server->whenPeerClosedWrite().poll(io.waitScope), "an observed half-close must stay visible");

  kj::byte response = 'a';
  server->write(kj::arrayPtr(&response, 1)).wait(io.waitScope);
  KJ_REQUIRE(client->tryRead(&received, 1, 1).wait(io.waitScope) == 1 && received == response,
      "the peer can still read after shutting down its writes");
}

void httpReadBeforeFin() {
  struct SilentService final: kj::HttpService {
    kj::PromiseFulfillerPair<void> started = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> read = kj::newPromiseAndFulfiller<void>();
    std::array<char, 4> received{};
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream& body, Response&) override {
      started.fulfiller->fulfill();
      co_await read.promise;
      co_await body.tryRead(received.data(), received.size(), received.size());
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }
  } service;
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto table = kj::HttpHeaderTable::Builder().build();
  kj::HttpServer server(timer, *table, service, {.cancelHttpOnClientDisconnect = true});
  int fds[2];
  KJ_REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  auto served = server.listenHttp(io.lowLevelProvider->wrapSocketFd(fds[0], kj::LowLevelAsyncIoProvider::TAKE_OWNERSHIP));
  auto client = io.lowLevelProvider->wrapSocketFd(fds[1], kj::LowLevelAsyncIoProvider::TAKE_OWNERSHIP);
  client->write(kj::StringPtr("POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\nbody").asBytes())
      .wait(io.waitScope);
  client->shutdownWrite();
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(service.started.promise)).wait(io.waitScope);
  KJ_REQUIRE(!served.poll(io.waitScope), "a FIN must leave the buffered request body available");
  service.read.fulfiller->fulfill();
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(served)).wait(io.waitScope);
  KJ_REQUIRE(std::string_view(service.received.data(), service.received.size()) == "body",
      "the parser delivered all request bytes before cancellation");
}

void peerSessionLiveness() {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  const auto start = kj::origin<kj::TimePoint>();
  for (const bool stall : {false, true}) {
    kj::TimerImpl timer(start);
    PeerLivenessClock clock(timer);
    PeerReceiveLiveness receiver(clock);
    auto expired = receiver.whenExpired();
    const auto advance = [&](kj::Duration elapsed) {
      const auto target = start + elapsed;
      while (timer.now() < target) {
        timer.advanceTo(kj::min(target, timer.now() + 250 * kj::MILLISECONDS));
        waitScope.poll();
      }
    };
    unsigned sent = 0;
    bool timedOut = false;
    auto unanswered = kj::newPromiseAndFulfiller<void>();
    auto inFlight = runPeerKeepalive(clock, [&]() -> kj::Promise<void> {
      ++sent;
      if (sent == 1) {
        receiver.receivedPing();
        return kj::READY_NOW;
      }
      if (sent == 2) return kj::mv(unanswered.promise);
      return kj::NEVER_DONE;
    }).catch_([&](kj::Exception&&) { timedOut = true; });
    advance(1999 * kj::MILLISECONDS);
    KJ_REQUIRE(sent == 0);
    advance(2 * kj::SECONDS);
    KJ_REQUIRE(sent == 1);
    advance(4 * kj::SECONDS);
    KJ_REQUIRE(sent == 2);
    auto lastAcknowledgement = 2 * kj::SECONDS;

    if (stall) {
      // Let the ready timer events run first on resume. The ping and its
      // reply are still buffered in the transport at this point.
      timer.advanceTo(start + 10 * kj::SECONDS);
      waitScope.poll();
      KJ_REQUIRE(!expired.poll(waitScope) && !inFlight.poll(waitScope),
          "a local stall must not expire the session before the loop reads queued traffic");
      auto queued = kj::evalLater([&]() {
        receiver.receivedPing();
        unanswered.fulfiller->fulfill();
      });
      queued.wait(waitScope);
      waitScope.poll();
      KJ_REQUIRE(!expired.poll(waitScope) && !inFlight.poll(waitScope));
      lastAcknowledgement = 10 * kj::SECONDS;
    }

    const auto cutoff = lastAcknowledgement + PEER_KEEPALIVE_TIMEOUT;
    advance(cutoff - kj::MILLISECONDS);
    KJ_REQUIRE(!expired.poll(waitScope) && !inFlight.poll(waitScope));
    advance(cutoff);
    KJ_REQUIRE(expired.poll(waitScope), "the receiving session expires five seconds after the last ping");
    KJ_REQUIRE(inFlight.poll(waitScope), "the outgoing session expires five seconds after the last acknowledgement");
    inFlight.wait(waitScope);
    KJ_REQUIRE(timedOut && !unanswered.fulfiller->isWaiting());
    KJ_REQUIRE(kj::runCatchingExceptions([&]() { receiver.receivedPing(); }) != kj::none,
        "a late ping cannot reopen a session");
  }
}

void callerLeaseWireState(kj::WaitScope& waitScope) {
  class DelayedNotice final: public v1::rpc::CallerLease::Server {
  public:
    DelayedNotice(std::shared_ptr<RequestLease> parent, kj::Promise<void> drain, kj::Promise<void> end)
        : parent(std::move(parent)), drain(kj::mv(drain)), end(kj::mv(end)) {}
    kj::Promise<void> waitForDrain(WaitForDrainContext context) override {
      co_await parent->whenClosing();
      const auto remaining = parent->remainingMs();
      const bool abandoned = parent->wasAbandoned();
      co_await kj::mv(drain);
      context.getResults().setRemainingMs(remaining);
      context.getResults().setAbandoned(abandoned);
    }
    kj::Promise<void> waitForEnd(WaitForEndContext) override {
      co_await parent->whenClosed();
      co_await kj::mv(end);
    }
  private:
    std::shared_ptr<RequestLease> parent;
    kj::Promise<void> drain, end;
  };

  for (bool deliverEnd: {false, true}) {
    const auto originStart = kj::origin<kj::TimePoint>() + 100 * kj::SECONDS;
    const auto copyStart = kj::origin<kj::TimePoint>() + 900 * kj::SECONDS;
    kj::TimerImpl origin(originStart), receiver(copyStart);
    auto parent = std::make_shared<RequestLease>(origin);
    parent->abandon(20 * kj::MILLISECONDS);
    capnp::MallocMessageBuilder message;
    auto state = message.initRoot<v1::rpc::CallerLeaseState>();
    writeCallerLeaseState(origin, snapshotCallerLease(origin, *parent), state);
    KJ_REQUIRE(state.getClosing() && state.getAbandoned() && state.getRemainingMs() == 20);

    // The message spends d=7ms in transit between clocks with different origins.
    origin.advanceTo(originStart + 7 * kj::MILLISECONDS);
    receiver.advanceTo(copyStart + 7 * kj::MILLISECONDS);
    const auto initial = readCallerLeaseState(receiver, state.asReader());
    auto drain = kj::newPromiseAndFulfiller<void>();
    auto end = kj::newPromiseAndFulfiller<void>();
    auto copy = watchCallerLease(receiver,
        kj::heap<DelayedNotice>(parent, kj::mv(drain.promise), kj::mv(end.promise)), initial);
    auto pending = copy->whenPendingCallInterrupted();
    waitScope.poll();
    KJ_REQUIRE(copy->wasAbandoned() && !pending.poll(waitScope),
        "a call sent during abandonment retains its pending open");
    KJ_REQUIRE(copy->remainingMs() == 20);

    origin.advanceTo(originStart + 12 * kj::MILLISECONDS);
    receiver.advanceTo(copyStart + 12 * kj::MILLISECONDS);
    drain.fulfiller->fulfill();
    waitScope.poll();
    KJ_REQUIRE(copy->remainingMs() == 15 && !pending.poll(waitScope),
        "a delayed drain notice cannot reset the initial deadline or withdraw the new call");
    // A relay and a delayed local handoff both subtract their local holding time.
    capnp::MallocMessageBuilder relayMessage;
    auto relay = relayMessage.initRoot<v1::rpc::CallerLeaseState>();
    writeCallerLeaseState(receiver, initial, relay);
    KJ_REQUIRE(relay.getRemainingMs() == 15);

    origin.advanceTo(originStart + 20 * kj::MILLISECONDS);
    receiver.advanceTo(copyStart + 20 * kj::MILLISECONDS);
    waitScope.poll();
    KJ_REQUIRE(parent->isClosed() && !copy->isClosed() && copy->remainingMs() == 7);
    if (deliverEnd) {
      end.fulfiller->fulfill();
      waitScope.poll();
      KJ_REQUIRE(copy->isClosed(), "the origin end notice still ends a copy with an initial deadline");
    } else {
      receiver.advanceTo(copyStart + 27 * kj::MILLISECONDS);
      waitScope.poll();
      KJ_REQUIRE(copy->isClosed() && pending.poll(waitScope),
          "without an end notice the copy ends no later than delivery delay d after the origin");
      end.fulfiller->fulfill();
    }
    writeCallerLeaseState(receiver, initial, relay);
    KJ_REQUIRE(relay.getRemainingMs() == (deliverEnd ? 7 : 0));
  }

  // A call sent while open remains a pre-departure call even if the client
  // leaves before the receiver creates its copy.
  kj::TimerImpl clock(kj::origin<kj::TimePoint>());
  auto parent = std::make_shared<RequestLease>(clock);
  capnp::MallocMessageBuilder message;
  auto state = message.initRoot<v1::rpc::CallerLeaseState>();
  writeCallerLeaseState(clock, snapshotCallerLease(clock, *parent), state);
  KJ_REQUIRE(!state.getClosing() && !state.getAbandoned() && state.getRemainingMs() == 0);
  parent->abandon();
  auto copy = watchCallerLease(clock, kj::heap<CallerLeaseServer>(parent),
      readCallerLeaseState(clock, state.asReader()));
  auto pending = copy->whenPendingCallInterrupted();
  waitScope.poll();
  KJ_REQUIRE(pending.poll(waitScope), "a call sent before departure is withdrawn on the later notice");
  parent->close();
  writeCallerLeaseState(clock, snapshotCallerLease(clock, *parent), state);
  auto expired = watchCallerLease(clock, kj::heap<CallerLeaseServer>(parent),
      readCallerLeaseState(clock, state.asReader()));
  KJ_REQUIRE(expired->isClosed(), "an expired wire snapshot closes the copy before any wait");

  auto future = std::make_shared<RequestLease>(clock);
  future->beginDrainAt(clock.now() + 5 * kj::SECONDS);
  writeCallerLeaseState(clock, snapshotCallerLease(clock, *future), state);
  KJ_REQUIRE(state.getClosing() && !state.getAbandoned() && state.getRemainingMs() == 30000,
      "a producer ahead of this cached clock exports at most thirty seconds");
}

void callerLeaseTransitions() {
  auto io = kj::setupAsyncIo();
  callerLeaseWireState(io.waitScope);
  for (bool abandoned: {false, true}) {
    kj::TimerImpl clock(kj::origin<kj::TimePoint>());
    auto parent = std::make_shared<RequestLease>(clock);
    auto child = watchCallerLease(clock, kj::heap<CallerLeaseServer>(parent));
    io.waitScope.poll();
    clock.advanceTo(clock.now() + 31 * kj::SECONDS);
    io.waitScope.poll();
    KJ_REQUIRE(!child->isClosed() && std::isinf(child->remainingMs()),
        "a streaming parent grants no independent child drain deadline");
    auto unsent = child->whenPendingCallInterrupted();
    if (abandoned) parent->abandon(20 * kj::MILLISECONDS);
    else parent->beginDrain(20 * kj::MILLISECONDS);
    io.waitScope.poll();
    KJ_REQUIRE(child->wasAbandoned() == abandoned && child->remainingMs() <= 20 &&
        unsent.poll(io.waitScope) == abandoned, "caller cancellation withdraws a preexisting unsent call");
    clock.advanceTo(clock.now() + 10 * kj::MILLISECONDS);
    const auto snapshot = snapshotCallerLease(clock, *parent);
    auto duringDrain = watchCallerLease(clock, kj::heap<CallerLeaseServer>(parent), snapshot);
    auto backgroundOpen = duringDrain->whenPendingCallInterrupted();
    io.waitScope.poll();
    KJ_REQUIRE(!backgroundOpen.poll(io.waitScope),
        "a new background open must not mistake initial abandonment for a later cancellation");
    KJ_REQUIRE(duringDrain->remainingMs() <= 10 && !duringDrain->isClosed(),
        "a later child gets only the remaining parent drain");
    clock.advanceTo(clock.now() + 11 * kj::MILLISECONDS);
    io.waitScope.poll();
    KJ_REQUIRE(parent->isClosed() && child->isClosed() && duringDrain->isClosed());
    KJ_REQUIRE(backgroundOpen.poll(io.waitScope));
    auto delayed = watchCallerLease(clock, kj::heap<CallerLeaseServer>(parent), snapshot);
    KJ_REQUIRE(delayed->isClosed(), "delivery time cannot extend the captured drain deadline");
  }
  // A producer-time event may be ahead of this loop's cached timer. Both RPC
  // and snapshot senders cap the exported remaining drain to thirty seconds.
  kj::TimerImpl clock(kj::origin<kj::TimePoint>());
  auto parent = std::make_shared<RequestLease>(clock);
  parent->beginDrainAt(clock.now() + 5 * kj::SECONDS);
  KJ_REQUIRE(parent->remainingMs() == 35000);
  v1::rpc::CallerLease::Client server(kj::heap<CallerLeaseServer>(parent));
  auto sent = server.waitForDrainRequest().send().wait(io.waitScope);
  KJ_REQUIRE(sent.getRemainingMs() == 30000);
  const auto snapshot = snapshotCallerLease(clock, *parent);
  KJ_REQUIRE(snapshot.deadlineNanos == 30000ll * 1000000);
  auto child = watchCallerLease(clock, kj::cp(server), snapshot);
  io.waitScope.poll();
  KJ_REQUIRE(!child->isClosed() && child->remainingMs() == 30000);
  clock.advanceTo(clock.now() + 30 * kj::SECONDS);
  io.waitScope.poll();
  KJ_REQUIRE(child->isClosed() && !parent->isClosed());
}

void liveRequestLease() {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  const auto start = kj::origin<kj::TimePoint>();
  kj::TimerImpl clock(start);
  RequestLease root(clock);
  auto closing = root.whenClosing();
  auto closed = root.whenClosed();
  auto interrupted = root.whenPendingCallInterrupted();
  clock.advanceTo(start + 120 * kj::SECONDS);
  KJ_REQUIRE(!closing.poll(waitScope) && !closed.poll(waitScope) && std::isinf(root.remainingMs()));
  root.beginDrain();
  KJ_REQUIRE(closing.poll(waitScope) && root.remainingMs() == 30'000);
  root.abandon();
  KJ_REQUIRE(!root.wasAbandoned() && !interrupted.poll(waitScope));
  clock.advanceTo(start + 140 * kj::SECONDS);
  root.beginDrain();
  KJ_REQUIRE(root.remainingMs() == 10'000, "a duplicate drain must keep the original deadline");
  clock.advanceTo(start + 149999 * kj::MILLISECONDS);
  KJ_REQUIRE(!closed.poll(waitScope));
  clock.advanceTo(start + 150 * kj::SECONDS);
  KJ_REQUIRE(closed.poll(waitScope) && interrupted.poll(waitScope) && root.isClosed() && root.remainingMs() == 0);

  RequestLease dropped(clock);
  auto waiting = dropped.whenPendingCallInterrupted();
  dropped.abandon();
  KJ_REQUIRE(waiting.poll(waitScope) && dropped.wasAbandoned() && dropped.remainingMs() == 30'000);
  KJ_REQUIRE(!dropped.whenPendingCallInterrupted().poll(waitScope));
  dropped.close();
  KJ_REQUIRE(dropped.whenPendingCallInterrupted().poll(waitScope));

  RequestLease alarm(clock);
  alarm.startFixed(15 * kj::MINUTES);
  alarm.beginDrain();
  KJ_REQUIRE(alarm.remainingMs() == 900'000, "an alarm has a fixed wall limit");
  alarm.close();
  KJ_REQUIRE(alarm.whenClosing().poll(waitScope) && alarm.whenClosed().poll(waitScope));

  {
    const auto now = clock.now();
    RequestLease caller(clock), answered(clock);
    answered.watchCaller(caller.whenClosed().then([&]() { answered.close(); }));
    auto retained = answered.whenClosed();
    answered.stopWatchingCaller();
    caller.beginDrain();
    clock.advanceTo(now + 35 * kj::SECONDS);
    KJ_REQUIRE(!retained.poll(waitScope) && caller.isClosed() && std::isinf(answered.remainingMs()),
        "an answered transport outlives the incoming request's drain");
    answered.abandon();
    clock.advanceTo(now + 65 * kj::SECONDS);
    KJ_REQUIRE(retained.poll(waitScope) && answered.isClosed(),
        "the transport's cancellation still ends its own bounded drain");
  }
  {
    const auto now = clock.now();
    RequestLease alreadyDraining(clock);
    alreadyDraining.watchCaller(kj::NEVER_DONE);
    alreadyDraining.abandon(5 * kj::SECONDS);
    auto ended = alreadyDraining.whenClosed();
    alreadyDraining.stopWatchingCaller();
    clock.advanceTo(now + 5 * kj::SECONDS);
    KJ_REQUIRE(ended.poll(waitScope) && alreadyDraining.wasAbandoned(),
        "response ownership cannot renew a cancellation deadline incurred before headers");
  }
}

void invocationLeaseLifecycle() {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  InvocationLeases leases(timer);
  const auto pins = std::make_shared<const VersionPins>();
  auto make = [&](std::shared_ptr<RequestLease> request = {}) {
    InvocationLeaseState lease{"tree", {4, 2}, 1, 100, pins, "ingress"};
    lease.requestLease = std::move(request);
    return lease;
  };
  const auto fixed = leases.add("fixed", make());
  KJ_REQUIRE(leases.expiryCount() == 1 && leases.find("fixed")->presents(100));
  leases.holdBudget("fixed", fixed);
  KJ_REQUIRE(leases.expire(100) == 0 && leases.find("fixed")->hasActiveBudget(100));
  KJ_REQUIRE(leases.releaseBudget("fixed", fixed, 100) && !leases.find("fixed"));
  KJ_REQUIRE(!leases.releaseBudget("fixed", fixed, 100));

  const auto early = leases.add("early", make());
  leases.holdBudget("early", early);
  KJ_REQUIRE(!leases.releaseBudget("early", early, 99) && leases.find("early")->live(99));
  KJ_REQUIRE(leases.expire(100) == 1 && !leases.find("early"));

  auto caller = std::make_shared<RequestLease>(timer);
  const auto live = leases.add("live", make(caller));
  leases.holdBudget("live", live);
  KJ_REQUIRE(leases.expiryCount() == 0 && leases.find("live")->childDeadline(110, 30) == 140);
  KJ_REQUIRE(!leases.releaseBudget("live", live, 110) && !leases.find("live"));
  KJ_REQUIRE(!caller->isClosed(), "dropping the record detaches its watch while the caller is still live");
  // A Worker passing on another socket can finish its event before the
  // forwarding loop registers the 101 on CONTROL.
  auto upgrade = [&] {
    auto state = make(caller);
    state.webSocketUpgrade = true;
    const auto generation = leases.add("upgrade", std::move(state));
    leases.holdBudget("upgrade", generation);
    return generation;
  };
  const auto earlyReturn = upgrade();
  KJ_REQUIRE(!leases.releaseBudget("upgrade", earlyReturn, 110));
  leases.holdSocket("upgrade", earlyReturn, 130);
  auto accepted = leases.shareTaskLease(*leases.find("upgrade"));
  auto* registered = leases.find("upgrade");
  KJ_REQUIRE(registered != nullptr && registered->held && !registered->budgetHeld &&
      registered->requestLease == accepted, "returning the event budget must not lose a pending upgrade");
  leases.releaseSocket("upgrade", earlyReturn, timer.now(), 120);
  KJ_REQUIRE(accepted->isClosed() && !leases.find("upgrade") && !caller->isClosed());

  const auto declined = upgrade();
  leases.cancelUpgrade("upgrade", declined);
  auto* pending = leases.find("upgrade");
  KJ_REQUIRE(pending != nullptr && pending->budgetHeld && !pending->webSocketUpgrade);
  KJ_REQUIRE(!leases.releaseBudget("upgrade", declined, 110) && !leases.find("upgrade"));

  const auto withdrawn = upgrade();
  KJ_REQUIRE(!leases.releaseBudget("upgrade", withdrawn, 110));
  leases.cancelUpgrade("upgrade", declined);
  KJ_REQUIRE(leases.find("upgrade") != nullptr, "a stale decline must not cancel the next upgrade");
  leases.cancelUpgrade("upgrade", withdrawn);
  KJ_REQUIRE(!leases.find("upgrade") && !caller->isClosed());

  // A committed handoff can leave the HTTP caller open for the lifetime
  // of the object's socket. The ordinary Worker's pins must not follow it.
  auto ordinary = make(caller);
  ordinary.webSocketUpgrade = true;
  ordinary.pins = std::make_shared<const VersionPins>();
  std::weak_ptr<const VersionPins> ordinaryPins = ordinary.pins;
  const auto handedOff = leases.add("handoff", std::move(ordinary));
  leases.holdBudget("handoff", handedOff);
  KJ_REQUIRE(!leases.releaseBudget("handoff", handedOff, 110) && !ordinaryPins.expired());
  leases.cancelUpgrade("handoff", handedOff);
  KJ_REQUIRE(ordinaryPins.expired() && !caller->isClosed());

  auto timed = make();
  timed.webSocketUpgrade = true;
  const auto timedUpgrade = leases.add("timed", std::move(timed));
  leases.holdBudget("timed", timedUpgrade);
  KJ_REQUIRE(!leases.releaseBudget("timed", timedUpgrade, 99));
  leases.cancelUpgrade("timed", timedUpgrade);
  KJ_REQUIRE(leases.find("timed") && !leases.find("timed")->webSocketUpgrade);
  KJ_REQUIRE(leases.expire(100) == 1 && !leases.find("timed"));

  const auto heldFirst = upgrade();
  leases.holdSocket("upgrade", heldFirst, 130);
  auto draining = leases.shareTaskLease(*leases.find("upgrade"));
  leases.cancelUpgrade("upgrade", heldFirst);
  KJ_REQUIRE(leases.find("upgrade") != nullptr && leases.find("upgrade")->held);
  leases.releaseSocket("upgrade", heldFirst, timer.now(), 120);
  KJ_REQUIRE(!leases.releaseBudget("upgrade", heldFirst, 121) && !leases.find("upgrade") && draining->isClosed(),
      "a socket drain must not reopen the wait for a 101");

  const auto abandoned = upgrade();
  KJ_REQUIRE(!leases.releaseBudget("upgrade", abandoned, 110));
  caller->close();
  leases.cancelUpgrade("upgrade", abandoned);
  KJ_REQUIRE(!leases.find("upgrade"));

  caller = std::make_shared<RequestLease>(timer);
  const auto expiredUpgrade = upgrade();
  const auto closing = leases.add("closing", make(caller));
  leases.holdBudget("closing", closing);
  caller->close();
  KJ_REQUIRE(leases.releaseBudget("upgrade", expiredUpgrade, 110) && !leases.find("upgrade"));
  KJ_REQUIRE(leases.releaseBudget("closing", closing, 110) && !leases.find("closing"));

  auto http = std::make_shared<RequestLease>(timer);
  const auto socket = leases.add("socket", make(http));
  leases.holdBudget("socket", socket);
  leases.holdSocket("socket", socket, 130);
  auto* held = leases.find("socket");
  KJ_REQUIRE(held->held && !held->requestLease && held->presents(100) && !held->presents(130));
  http->beginDrain();
  timer.advanceTo(timer.now() + 40 * kj::SECONDS);
  KJ_REQUIRE(http->whenClosed().poll(waitScope) && held->live(40'100));
  KJ_REQUIRE(held->childDeadline(40'100, 30) == 40'130,
      "a quiet open socket gives each new child a fresh preparation bound");
  KJ_REQUIRE(validBindingParent(held, "tree", 100, 40'100) && !held->requestLease,
      "idle time and a parent check must not require a dependent task");
  auto connection = leases.shareTaskLease(*held);
  auto child = make(leases.shareTaskLease(*held));
  KJ_REQUIRE(connection != nullptr && child.requestLease == connection && connection != http &&
      !connection->isClosing(), "all socket children inherit one scope independent of HTTP");
  auto closed = connection->whenClosed();
  auto interrupted = connection->whenPendingCallInterrupted();
  KJ_REQUIRE(held->budget.debit(true) == BudgetDebit::charged);
  using SocketMessage = InvocationLeases::SocketMessage;
  uint64_t nextFrame = 0;
  auto receive = [&](double deadline) { return leases.receiveSocketMessage("socket", socket, ++nextFrame, deadline, [] {}); };
  KJ_REQUIRE(receive(130) == SocketMessage::ACCEPTED && held->budget.remaining == 4 && held->budget.d1Remaining == 2);
  KJ_REQUIRE(receive(140) == SocketMessage::RENEWED);
  KJ_REQUIRE(receive(160) == SocketMessage::RENEWED);
  KJ_REQUIRE(!leases.releaseBudget("socket", socket, 141) && leases.expire(140) == 0);
  leases.releaseSocket("socket", socket, timer.now(), 141);
  KJ_REQUIRE(closed.poll(waitScope) && interrupted.poll(waitScope) && !child.live(141));
  KJ_REQUIRE(child.childDeadline(141, 30) == 141 && leases.records().empty(),
      "closing the socket cancels inherited work and cannot grant a new preparation interval");

  {
    auto generation = leases.add("revoked", make());
    leases.holdSocket("revoked", generation, 130);
    auto* state = leases.find("revoked");
    auto task = leases.shareTaskLease(*state);
    KJ_REQUIRE(task != nullptr);
    task->close();
    KJ_REQUIRE(leases.shareTaskLease(*state) == task && !validBindingParent(state, "tree", 100, 141));
    KJ_REQUIRE(leases.receiveSocketMessage("revoked", generation, 1, 160, [] {
      KJ_FAIL_REQUIRE("a late frame cannot resume a canceled task");
    }) == SocketMessage::STALE);
    leases.releaseSocket("revoked", generation, timer.now(), 141);
    KJ_REQUIRE(!leases.find("revoked"));
  }

  for (const bool abandoned: {false, true}) {
    const auto generation = leases.add("draining-socket", make());
    leases.holdBudget("draining-socket", generation);
    leases.holdSocket("draining-socket", generation, 130);
    auto drain = leases.shareTaskLease(*leases.find("draining-socket"));
    auto* state = leases.find("draining-socket");
    KJ_REQUIRE(state->budget.debit(true) == BudgetDebit::charged);
    auto pending = drain->whenPendingCallInterrupted();
    auto ended = drain->whenClosed();
    leases.releaseSocket("draining-socket", generation, timer.now(), 1000, abandoned);
    KJ_REQUIRE(drain->wasAbandoned() == abandoned && pending.poll(waitScope) == abandoned);
    KJ_REQUIRE(state->socketDraining && !state->held && state->live(1000) &&
        state->childDeadline(1000, 30'000) == 31'000 && state->presents(100));
    KJ_REQUIRE(leases.receiveSocketMessage("draining-socket", generation, 1, 80'000, [] {
      KJ_FAIL_REQUIRE("a draining socket cannot begin a message log event");
    }) == SocketMessage::STALE);
    KJ_REQUIRE(state->budget.remaining == 3 && state->budget.d1Remaining == 1);
    timer.advanceTo(timer.now() + 29 * kj::SECONDS);
    leases.releaseSocket("draining-socket", generation, timer.now(), 30'000, !abandoned);
    KJ_REQUIRE(drain->remainingMs() == 1000 && state->expiresAtMonotonicMs == 31'000 &&
        state->childDeadline(30'000, 30'000) == 31'000 && !ended.poll(waitScope),
        "another end notification cannot extend the connection drain");
    KJ_REQUIRE(leases.expire(30'999) == 0);
    timer.advanceTo(timer.now() + kj::SECONDS);
    KJ_REQUIRE(ended.poll(waitScope) && !state->live(31'000) &&
        state->childDeadline(31'000, 30'000) == 31'000,
        "no call can prepare or begin after the original drain limit");
    KJ_REQUIRE(leases.expire(31'000) == 1 && !leases.find("draining-socket"),
        "the drain limit retires the record even if the old native token is still held");
    KJ_REQUIRE(!leases.releaseBudget("draining-socket", generation, 31'000));

    const auto finished = leases.add("finished-socket", make());
    leases.holdBudget("finished-socket", finished);
    leases.holdSocket("finished-socket", finished, 130);
    auto event = leases.shareTaskLease(*leases.find("finished-socket"));
    leases.releaseSocket("finished-socket", finished, timer.now(), 2000, abandoned);
    KJ_REQUIRE(!event->isClosed() && leases.expiryCount() == 1);
    KJ_REQUIRE(!leases.releaseBudget("finished-socket", finished, 2001) &&
        event->isClosed() && !leases.find("finished-socket") && leases.expiryCount() == 0,
        "native event completion retires the drain and its deadline immediately");
  }

  // A burst of closes shares one deadline. Only the unfinished waitUntil
  // retains a record, even when a later connection reuses an invocation ID.
  {
    auto startDrain = [&](const std::string& id) {
      auto lease = make(std::make_shared<RequestLease>(timer));
      lease.webSocketUpgrade = true;
      const auto generation = leases.add(id, std::move(lease));
      leases.holdBudget(id, generation);
      leases.holdSocket(id, generation, 130);
      leases.releaseSocket(id, generation, timer.now(), 2000);
      return generation;
    };
    startDrain("still-running");
    auto pending = leases.find("still-running")->requestLease;
    const std::string key = "reused-socket-invocation";
    const auto discarded = startDrain(key);
    leases.discard(key, discarded);
    for (unsigned i = 0; i < 256; ++i) {
      const auto generation = startDrain(key);
      KJ_REQUIRE(!leases.releaseBudget(key, discarded, 2001) && leases.expiryCount() == 2);
      KJ_REQUIRE(!leases.releaseBudget(key, generation, 2001) && !leases.find(key) && leases.expiryCount() == 1);
    }
    KJ_REQUIRE(leases.expire(31'999) == 0 && !pending->isClosed());
    timer.advanceTo(timer.now() + REQUEST_DRAIN_LIMIT);
    KJ_REQUIRE(leases.expire(32'000) == 1 && pending->isClosed() && leases.expiryCount() == 0);
  }

  // A local endpoint publishes without a per-frame CONTROL callback.
  // A later snapshot must neither grant the budget twice nor advance
  // logging twice. A new invocation must not inherit the old source.
  {
    const auto generation = leases.add("local-publication", make());
    leases.holdBudget("local-publication", generation);
    leases.holdSocket("local-publication", generation, 130);
    auto& lease = *leases.find("local-publication");
    auto reports = WebSocketPolicyReports::reserve(std::make_shared<NativeExecutionByteBudget>(4096));
    KJ_REQUIRE(reports != nullptr && !reports->sharedProgress());
    reports->bindAccount(lease.budget, "tree", 100, true);
    lease.socketReports = reports;
    KJ_REQUIRE(reports->sharedProgress());
    for (uint64_t i = 1; i <= 3; ++i) {
      KJ_REQUIRE(reports->publish({i, timer.now()}));
      KJ_REQUIRE(lease.budget.debit(true) == BudgetDebit::charged);
      KJ_REQUIRE(lease.budget.balance().subrequests == 3);
    }
    auto frame = reports->publishedFrame();
    KJ_REQUIRE(frame.sequence == 3 && frame.observedAt == timer.now() && lease.socketMessageSequence == 0);
    KJ_REQUIRE(reports->advanceLog(3));
    KJ_REQUIRE(leases.receiveSocketProgress("local-publication", generation, frame.sequence, 200, [&] {
      KJ_REQUIRE(!reports->advanceLog(3) && !reports->advanceLog(2));
    }) == SocketMessage::RENEWED);
    KJ_REQUIRE(lease.budget.balance().subrequests == 3 && lease.expiresAtMonotonicMs == 200);
    KJ_REQUIRE(reports->close({timer.now(), false, 1000, 3}));
    reports->retireProgress();
    KJ_REQUIRE(!reports->sharedProgress());
    KJ_REQUIRE(leases.applyPublishedSocketEnd("local-publication", generation, *reports, 200, [](uint64_t) {
      KJ_FAIL_REQUIRE("duplicate observation at close");
    }));
    KJ_REQUIRE(!lease.held && lease.socketReports.expired());
    leases.releaseBudget("local-publication", generation, 201);
    const auto replacement = leases.add("local-publication", make());
    leases.holdSocket("local-publication", replacement, 300);
    KJ_REQUIRE(leases.receiveSocketProgress("local-publication", generation, 4, 400, [] {
      KJ_FAIL_REQUIRE("late frame applied to a replacement invocation");
    }) == SocketMessage::STALE);
    KJ_REQUIRE(leases.find("local-publication")->socketReports.expired());
    leases.releaseSocket("local-publication", replacement, timer.now(), 301);
  }

  // CONTROL first sees the last message and the clean close together when
  // the call caused by the message arrives. Only that message can refill.
  {
    const auto generation = leases.add("last-frame", make());
    leases.holdBudget("last-frame", generation);
    leases.holdSocket("last-frame", generation, 130);
    auto& budget = leases.find("last-frame")->budget;
    for (int i = 0; i < 4; ++i) KJ_REQUIRE(budget.debit(false) == BudgetDebit::charged);
    auto reports = WebSocketPolicyReports::reserve(std::make_shared<NativeExecutionByteBudget>(4096));
    KJ_REQUIRE(reports->publish({1, timer.now()}));
    KJ_REQUIRE(reports->close({timer.now(), false, 1000, 1}));
    unsigned events = 0;
    auto advance = [&](uint64_t through) {
      KJ_REQUIRE(through == 1);
      ++events;
    };
    KJ_REQUIRE(leases.applyPublishedSocketEnd("last-frame", generation, *reports, 1000, advance));
    KJ_REQUIRE(budget.debit(false) == BudgetDebit::charged);
    KJ_REQUIRE(!reports->publish({2, timer.now()}));
    KJ_REQUIRE(leases.applyPublishedSocketEnd("last-frame", generation, *reports, 1001, advance));
    KJ_REQUIRE(leases.receiveSocketProgress("last-frame", generation, 2, 32000, [] {
      KJ_FAIL_REQUIRE("a closed socket cannot start another event");
    }) == SocketMessage::STALE);
    KJ_REQUIRE(events == 1 && budget.remaining == 3);
    leases.releaseBudget("last-frame", generation, 1002);
    leases.expire(32000);
  }

  // The accepting owner can finish while CONTROL is stalled. The terminal
  // observation carries the original time, including when its drain is over.
  for (const auto delay: {20 * kj::SECONDS, 31 * kj::SECONDS}) {
    const auto generation = leases.add("delayed-socket", make());
    leases.holdBudget("delayed-socket", generation);
    leases.holdSocket("delayed-socket", generation, 130);
    const auto endedAt = timer.now();
    auto reports = WebSocketPolicyReports::reserve(std::make_shared<NativeExecutionByteBudget>(4096));
    KJ_REQUIRE(reports->publish({1, endedAt}));
    auto alreadyApplied = [](uint64_t) { KJ_FAIL_REQUIRE("a frame must not refill twice"); };
    KJ_REQUIRE(!leases.applyPublishedSocketEnd("delayed-socket", generation, *reports, 1000, alreadyApplied));
    KJ_REQUIRE(leases.receiveSocketProgress("delayed-socket", generation, 1, 130, [] {}) == SocketMessage::ACCEPTED);
    KJ_REQUIRE(!leases.find("delayed-socket")->requestLease, "a message alone needs no task lease");
    KJ_REQUIRE(reports->close({endedAt, true, 1006, 1}));
    timer.advanceTo(endedAt + delay);
    const auto now = 1000.0 + delay / kj::MILLISECONDS;
    KJ_REQUIRE(leases.applyPublishedSocketEnd("delayed-socket", generation, *reports, now, alreadyApplied));
    auto* state = leases.find("delayed-socket");
    auto connection = leases.shareTaskLease(*state);
    KJ_REQUIRE(connection != nullptr, "a first child during close must inherit the original drain");
    KJ_REQUIRE(!state->held && state->socketDraining && state->live(now) == (delay < REQUEST_DRAIN_LIMIT));
    KJ_REQUIRE(leases.receiveSocketProgress("delayed-socket", generation, 1, now + 30000, [] {
      KJ_FAIL_REQUIRE("late progress must not refill after a published end");
    }) == SocketMessage::STALE);
    KJ_REQUIRE(reports->takeTerminal().has_value() && !reports->takeTerminal());
    leases.releaseSocket("delayed-socket", generation, timer.now(), now, false);
    const auto expected = kj::max(0.0, 31'000.0 - now);
    KJ_REQUIRE(connection->wasAbandoned() && connection->remainingMs() == expected);
    const auto deadline = now + expected;
    KJ_REQUIRE(leases.find("delayed-socket")->expiresAtMonotonicMs == deadline);
    if (expected > 0) {
      KJ_REQUIRE(leases.expire(deadline - 1) == 0);
      timer.advanceTo(endedAt + REQUEST_DRAIN_LIMIT);
      KJ_REQUIRE(connection->whenClosed().poll(waitScope));
    }
    KJ_REQUIRE(connection->isClosed() && leases.expire(deadline) == 1);
  }
}

void invocationLeaseGeneration(const std::string_view which) {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  InvocationLeases leases(timer);
  AdmissionCredits credits;
  const std::string key = "node.invocation";
  auto oldRequest = std::make_shared<RequestLease>(timer);
  InvocationLeaseState previous{"old-tree", {4, 2}, 0, 100, nullptr, "ingress"};
  if (which == "expiry") {
    // Discard removes the fixed expiry before reusing the invocation ID.
    const auto old = leases.add(key, std::move(previous));
    leases.discard(key, old);
    KJ_REQUIRE(leases.expiryCount() == 0);
    auto replacement = std::make_shared<RequestLease>(timer);
    InvocationLeaseState next{"new-tree", {4, 2}, 0, 100, nullptr, "ingress"};
    next.requestLease = replacement;
    leases.add(key, std::move(next));
    KJ_REQUIRE(leases.expire(100) == 0 && leases.find(key) && leases.find(key)->requestLease == replacement,
        "a queued old expiry must not remove the replacement");
    return;
  }

  previous.requestLease = oldRequest;
  const auto old = leases.add(key, std::move(previous));
  leases.holdBudget(key, old);
  auto oldCredit = credits.reserve(true);
  auto ready = kj::newPromiseAndFulfiller<void>();
  auto finishOld = [&] {
    if (which == "budget") {
      leases.releaseBudget(key, old, 100);
    } else if (which == "discard") {
      leases.discard(key, old);
    } else {
      KJ_REQUIRE(which == "socket");
      leases.receiveSocketMessage(key, old, 1, 200, [] {});
      leases.releaseSocket(key, old, timer.now(), 100);
    }
    oldCredit.release();
  };
  auto delayed = ready.promise.then(finishOld);
  KJ_REQUIRE(!delayed.poll(waitScope));
  // Cancellation closes the old caller and retires the record before its
  // delayed completion runs. Reuse the very same invocation and tenant keys.
  oldRequest->close();
  leases.discard(key, old);
  auto currentRequest = std::make_shared<RequestLease>(timer);
  InvocationLeaseState next{"new-tree", {4, 2}, 0, 100, nullptr, "ingress"};
  next.requestLease = currentRequest;
  const auto current = leases.add(key, std::move(next));
  KJ_REQUIRE(current != old);
  leases.holdBudget(key, current);
  if (which == "socket") leases.holdSocket(key, current, 150);
  auto* lease = leases.find(key);
  KJ_REQUIRE(lease && lease->budget.debit(true) == BudgetDebit::charged);
  auto newCredit = credits.reserve(true);
  KJ_REQUIRE(credits.roots() == 2);

  ready.fulfiller->fulfill();
  delayed.wait(waitScope);
  auto checkReplacement = [&] {
    auto* live = leases.find(key);
    KJ_REQUIRE(live && live->generation == current && live->treeId == "new-tree" && live->budgetHeld,
        "the old completion must leave the replacement lease and budget held");
    KJ_REQUIRE(live->budget.remaining == 3 && live->budget.d1Remaining == 1 && !currentRequest->isClosed(),
        "the old completion must leave the replacement balance and request untouched");
    KJ_REQUIRE(live->held == (which == "socket") && live->expiresAtMonotonicMs == (which == "socket" ? 150 : 100));
    KJ_REQUIRE(credits.roots() == 1);
  };
  checkReplacement();
  finishOld();
  checkReplacement();

  if (which == "socket") {
    leases.releaseSocket(key, current, timer.now(), 150);
    KJ_REQUIRE(leases.receiveSocketMessage(key, current, 1, 300, [] {
      KJ_FAIL_REQUIRE("a closed socket must not start another log event");
    }) == InvocationLeases::SocketMessage::STALE);
    KJ_REQUIRE(leases.find(key)->budget.remaining == 3 && leases.find(key)->live(150));
    KJ_REQUIRE(!leases.releaseBudget(key, current, 150));
  } else {
    currentRequest->close();
    KJ_REQUIRE(leases.releaseBudget(key, current, 100));
  }
  newCredit.release();
  KJ_REQUIRE(!leases.releaseBudget(key, current, 150) && !leases.find(key));
  newCredit.release();
  KJ_REQUIRE(credits.total() == 0);
}

void invocationLeaseSocketLogEvent() {
  using SocketMessage = InvocationLeases::SocketMessage;
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  InvocationLeases leases(timer);
  const std::string key = "node.invocation";
  auto open = [&](const char* tree) {
    auto generation = leases.add(key, InvocationLeaseState{tree, {4, 2}, 0, 100, nullptr, "ingress"});
    leases.holdSocket(key, generation, 100);
    return generation;
  };
  // The log event under the invocation key currently belongs to whichever
  // generation owns the key. A reset clears both the count and the warning.
  struct LogEvent { uint64_t bytes; bool warned; };
  constexpr LogEvent exhausted{256 * 1024, true};
  LogEvent log = exhausted;
  auto receive = [&](InvocationLeaseGeneration generation, uint64_t sequence, double deadline) {
    return leases.receiveSocketMessage(key, generation, sequence, deadline, [&] { log = {}; });
  };
  const auto preparing = leases.add(key, InvocationLeaseState{"http-tree", {4, 2}, 0, 100, nullptr, "ingress"});
  auto* http = leases.find(key);
  KJ_REQUIRE(http->budget.debit(true) == BudgetDebit::charged);
  KJ_REQUIRE(receive(preparing, 1, 150) == SocketMessage::STALE && log.bytes == exhausted.bytes &&
      log.warned && http->budget.remaining == 3 && http->expiresAtMonotonicMs == 100);
  leases.discard(key, preparing);
  KJ_REQUIRE(leases.expire(100) == 0);
  const auto old = open("old-tree");
  KJ_REQUIRE(receive(old, 1, 100) == SocketMessage::ACCEPTED && log.bytes == 0 && !log.warned,
      "a current message starts a log event without advancing the deadline");
  KJ_REQUIRE(leases.find(key)->expiresAtMonotonicMs == 100 && leases.expiryCount() == 0,
      "holding a socket retires the preparation deadline");

  KJ_REQUIRE(!leases.find(key)->requestLease, "a pure echo does not create a task lease");
  leases.releaseSocket(key, old, timer.now(), 100);
  KJ_REQUIRE(!leases.find(key) && leases.expire(100) == 0);
  const auto replacement = open("new-tree");
  auto* current = leases.find(key);
  KJ_REQUIRE(current && current->budget.debit(true) == BudgetDebit::charged);
  log = exhausted;
  const auto stale = receive(old, 2, 200);
  KJ_REQUIRE(log.bytes == exhausted.bytes && log.warned, "a stale message must not reset the replacement's log event");
  KJ_REQUIRE(stale == SocketMessage::STALE && current->expiresAtMonotonicMs == 100 &&
      current->budget.remaining == 3 && current->budget.d1Remaining == 1 && leases.expiryCount() == 0);
  KJ_REQUIRE(receive(replacement, 2, 200) == SocketMessage::STALE &&
      current->budget.remaining == 3 && log.warned, "a gap cannot skip a frame's policy update");
  KJ_REQUIRE(receive(replacement, 1, 120) == SocketMessage::RENEWED && log.bytes == 0 && !log.warned);
  KJ_REQUIRE(current->expiresAtMonotonicMs == 120 && current->budget.remaining == 4);
  KJ_REQUIRE(current->budget.debit(true) == BudgetDebit::charged);
  log = exhausted;
  KJ_REQUIRE(receive(replacement, 1, 300) == SocketMessage::STALE && current->expiresAtMonotonicMs == 120 &&
      current->budget.remaining == 3 && log.warned, "a duplicate must neither extend the lease nor refill the event");
  KJ_REQUIRE(receive(replacement, 2, 150) == SocketMessage::RENEWED && current->budget.remaining == 4 && !log.warned);

  leases.releaseSocket(key, replacement, timer.now(), 150);
  KJ_REQUIRE(!leases.find(key) && leases.expire(150) == 0);
  log = exhausted;
  KJ_REQUIRE(receive(old, 3, 250) == SocketMessage::STALE && log.bytes == exhausted.bytes && log.warned,
      "an ordinary callback cannot reset a retained log event after the lease is gone");
}

void write(const std::filesystem::path& path, const std::string& bytes) {
  std::ofstream file(path, std::ios::binary);
  KJ_REQUIRE(bool(file << bytes), path.c_str());
}

void ingressRoutingPublication() {
  using Kind = DeploymentState::Selection::Kind;
  TempDir directory;
  const auto manifestPath = directory / "manifest.json";
  const std::string source = "export default { fetch() { return new Response('fixture'); } };";
  const auto hash = deploymentSha256(source);
  for (const auto* relative : {"root/v1", "child/v1", "child/v2"}) {
    const auto code = std::filesystem::path(directory.path) / relative;
    std::filesystem::create_directories(code);
    write(code / "index.js", source);
  }
  auto writeManifest = [&](const char* childVersion, bool withRoute = true) {
    capnp::MallocMessageBuilder message;
    auto manifest = message.initRoot<v1::rpc::Manifest>();
    manifest.setCompatibilityDate("2025-01-01");
    auto workers = manifest.initWorkers(2);
    auto root = workers[0], child = workers[1];
    root.setWorkerId("root");
    root.setActiveVersion("v1");
    child.setWorkerId("child");
    child.setActiveVersion(childVersion);
    auto rootVersion = root.initVersions(1)[0];
    auto childVersions = child.initVersions(2);
    auto setVersion = [&](auto&& version, const char* name) {
      version.setVersionId(name);
      version.setMainModule("index.js");
      version.setContentHash(hash.c_str());
    };
    setVersion(rootVersion, "v1");
    setVersion(childVersions[0], "v1");
    setVersion(childVersions[1], "v2");
    auto binding = rootVersion.initBindings(1)[0];
    binding.setName("CHILD");
    binding.setWorkerId("child");
    auto routes = manifest.initRoutes(withRoute ? 1 : 0);
    if (withRoute) {
      routes[0].setHost("*");
      routes[0].setPathPrefix("/app");
      routes[0].setWorkerId("root");
    }
    write(manifestPath, capnp::JsonCodec().encode(manifest.asReader()).cStr());
  };
  writeManifest("v1");
  auto io = kj::setupAsyncIo();
  DesiredStateConfig config;
  config.backend = "file";
  auto deployment = newFileDesiredState(config, manifestPath);
  deployment->start().wait(io.waitScope);
  const auto child = workerFullId(DEFAULT_TENANT, "child");

  std::latch retained(1), published(1);
  DeploymentState::Selection oldSelection, newSelection;
  std::jthread reader([&] {
    auto oldReader = deployment->ingressRoutingReader();
    auto currentReader = deployment->ingressRoutingReader();
    const auto* old = oldReader.get();
    retained.count_down();
    // Exercise the normal revision check while the control thread reloads.
    while (!published.try_wait()) {
      const auto* current = currentReader.get();
      if (current && current != old) break;
      std::this_thread::yield();
    }
    published.wait();
    const auto* current = currentReader.get();
    if (old) oldSelection = old->select("Tenant.Example.", "/app/child");
    if (current) newSelection = current->select("Tenant.Example.", "/app/child");
  });
  retained.wait();
  {
    // Release the reader even if reload throws. It acquired the old view
    // before this write and retains it until after the next view is acquired.
    auto unblock = kj::defer([&] { published.count_down(); });
    uint32_t applied = 0;
    deployment->onApplied([&]() {
      ++applied;
      KJ_REQUIRE(deployment->state().worker(child)->version->versionId == "v2");
    });
    writeManifest("v2");
    deployment->reload();
    KJ_REQUIRE(applied == 1);
    deployment->onApplied({});
  }
  reader.join();
  KJ_REQUIRE(oldSelection.kind == Kind::SELECTED && oldSelection.pins->at(child).versionId == "v1",
      "the retained reader must still route with the old Binding pin");
  KJ_REQUIRE(newSelection.kind == Kind::SELECTED && newSelection.pins->at(child).versionId == "v2",
      "a new reader must route with the published Binding pin");
  KJ_REQUIRE(oldSelection.version->definitionHash == newSelection.version->definitionHash,
      "the root was not changed by the Binding flip");

  auto current = deployment->ingressRoutingReader();
  const auto* beforeReject = current.get();
  const auto revision = current.revision();
  writeManifest("v2", false);
  auto failure = kj::runCatchingExceptions([&] { deployment->reload(); });
  KJ_REQUIRE(std::string_view(KJ_ASSERT_NONNULL(failure).getDescription().cStr()).find("at least one route") !=
      std::string_view::npos, "the valid manifest must be rejected after construction");
  KJ_REQUIRE(current.get() == beforeReject && current.revision() == revision,
      "a rejected reload must not change the publication");
}

void checkIncrementalIngressReader(IngressRoutingPublication& publication, auto&& stage,
    const std::string& host) {
  using Kind = DeploymentState::Selection::Kind;
  constexpr uint64_t lastRevision = 33;
  constexpr uint64_t failed = lastRevision + 1;
  const auto routeKey = host + "/app";
  stage(1, "alpha");

  auto checkView = [&](const IngressRoutingView* view, uint64_t revision) {
    KJ_REQUIRE(view != nullptr, revision);
    const bool alpha = revision % 2 == 1;
    const auto* worker = alpha ? "alpha/fixture" : "beta/fixture";
    const auto selected = view->select(host, "/app");
    KJ_REQUIRE(selected.kind == Kind::SELECTED && selected.routeKey == routeKey &&
        selected.workerId == worker && selected.version && selected.version->versionId == "v1" &&
        selected.pins && selected.pins->at(worker).definitionHash == selected.version->definitionHash, revision);
    KJ_REQUIRE(view->select(host, "/probe").kind == (alpha ? Kind::SELECTED : Kind::NOT_FOUND), revision);
  };

  std::atomic<uint64_t> checked{0};
  std::exception_ptr readerError;
  std::jthread reader([&](std::stop_token stop) {
    try {
      IngressRoutingPublication::Reader anchor(publication);
      IngressRoutingPublication::Reader left(publication);
      IngressRoutingPublication::Reader right(publication);
      const auto* initial = anchor.get();
      const auto* previous = left.get();
      KJ_REQUIRE(anchor.revision() == 1 && left.revision() == 1);
      checkView(previous, 1);
      checked.store(1, std::memory_order_release);
      for (uint64_t revision = 2; revision <= lastRevision; ++revision) {
        auto& next = revision % 2 == 0 ? right : left;
        // The writer waits for validation before staging another change. The
        // reader keeps selecting while the next apply and publication run.
        while (!stop.stop_requested()) {
          checkView(initial, 1);
          checkView(previous, revision - 1);
          const auto* live = next.get();
          const auto seen = next.revision();
          KJ_REQUIRE(seen == revision - 1 || seen == revision, seen, revision);
          checkView(live, seen);
          if (seen == revision) {
            checkView(previous, revision - 1);
            previous = live;
            checked.store(revision, std::memory_order_release);
            break;
          }
          std::this_thread::yield();
        }
        if (stop.stop_requested()) return;
      }
    } catch (...) {
      readerError = std::current_exception();
      checked.store(failed, std::memory_order_release);
    }
  });
  auto awaitReader = [&](uint64_t revision) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    for (auto seen = checked.load(std::memory_order_acquire); seen != revision;
        seen = checked.load(std::memory_order_acquire)) {
      if (seen == failed) std::rethrow_exception(readerError);
      KJ_REQUIRE(std::chrono::steady_clock::now() < deadline, "reader did not select the applied revision", revision);
      std::this_thread::yield();
    }
  };

  awaitReader(1);
  for (uint64_t revision = 2; revision <= lastRevision; ++revision) {
    stage(revision, revision % 2 == 1 ? "alpha" : "beta");
    awaitReader(revision);
  }
}

// Drive the publication directly from immutable deployment inputs. Each
// revision changes only the ownership and routes that actually moved.
void storeIngressRoutingPublication(bool incrementalReader) {
  using Kind = DeploymentState::Selection::Kind;
  IngressRoutingPublication publication;
  IngressRoutingPublication::Reader observer(publication);
  DeploymentState deployment;
  TenantView tenants;
  TenantView::IngressView published;
  const std::string host = "owned.example";
  const auto bundle = deploymentSha256("export default { fetch() { return new Response('fixture'); } };");
  auto stage = [&](uint64_t rev, const std::string& owner) {
    std::vector<DeploymentState::Change> changes;
    std::map<std::string, std::optional<TenantRecord>> records;
    for (std::string tenant: {"alpha", "beta"}) {
      auto& record = records[tenant].emplace();
      record.name = tenant;
      if (tenant == owner) record.hostnames.push_back(host);
      const auto id = workerFullId(tenant, "fixture");
      if (!incrementalReader && rev == 3 && tenant == "beta") {
        changes.push_back({deploymentActiveKey(id), std::nullopt});
        changes.push_back({deploymentDefinitionKey(id, "v1"), std::nullopt});
      } else if (rev == 1 || (!incrementalReader && rev == 4 && tenant == "beta")) {
        VersionDefinition version;
        version.workerId = id;
        version.versionId = "v1";
        version.compatibilityDate = "2025-01-01";
        version.mainModule = "index.js";
        version.contentHash = bundle;
        version.definitionHash = deploymentSha256(definitionEncoding(version));
        changes.push_back({deploymentDefinitionKey(id, "v1"), definitionJson(version)});
        changes.push_back({deploymentActiveKey(id), activePointerJson("v1", version.definitionHash)});
      }
    }
    if (rev == 1) changes.push_back({deploymentRouteKey("*", "/probe"),
        routeValueJson({"*", "/probe", "alpha/fixture"})});
    changes.push_back({deploymentRouteKey(host, "/app"),
        routeValueJson({host, "/app", workerFullId(owner, "fixture")})});
    changes.push_back({"generation", std::to_string(rev)});
    auto applied = deployment.apply(changes, rev == 1, rev);
    KJ_REQUIRE(deployment.revision() == rev && applied.routes > 0);
    const auto* old = observer.get();
    KJ_REQUIRE(observer.revision() == rev - 1);
    tenants.update(records, rev, true);
    KJ_REQUIRE(observer.get() == old && observer.revision() == rev - 1);
    // A reader can hold an older ownership view while deletion is visible.
    if (incrementalReader || rev != 3) published = tenants.ingressView();
    publication.publish(IngressRoutingView(deployment.routingView(), published));
  };

  if (incrementalReader) {
    checkIncrementalIngressReader(publication, stage, host);
    return;
  }

  stage(1, "alpha");
  IngressRoutingPublication::Reader retained(publication);
  const auto* first = retained.get();
  KJ_REQUIRE(first && retained.revision() == 1);
  KJ_REQUIRE(first->select(host, "/app").workerId == "alpha/fixture");
  KJ_REQUIRE(first->select(host, "/probe").kind == Kind::SELECTED);

  stage(2, "beta");
  const auto* second = observer.get();
  KJ_REQUIRE(second && observer.revision() == 2);
  KJ_REQUIRE(second->select(host, "/app").workerId == "beta/fixture");
  KJ_REQUIRE(second->select(host, "/probe").kind == Kind::NOT_FOUND);
  KJ_REQUIRE(first->select(host, "/app").workerId == "alpha/fixture" &&
      first->select(host, "/probe").kind == Kind::SELECTED);

  stage(3, "alpha");
  KJ_REQUIRE(deployment.revision() == 3 && tenants.hostOwners()->at(host) == "alpha");
  KJ_REQUIRE(deployment.worker("beta/fixture") == nullptr);
  // Keep the old beta ownership, but no longer route to beta's deleted Worker.
  // Alpha's replacement routes are live on hosts that alpha may still serve.
  const auto* fallback = observer.get();
  KJ_REQUIRE(fallback && observer.revision() == 3);
  KJ_REQUIRE(fallback->select(host, "/app").kind == Kind::NOT_FOUND &&
      fallback->select(host, "/probe").kind == Kind::NOT_FOUND &&
      fallback->select("unowned.example", "/probe").workerId == "alpha/fixture");
  publication.publish(IngressRoutingView(deployment.routingView(), published));
  KJ_REQUIRE(observer.get() == fallback, "the same routing view is skipped");

  stage(4, "alpha");
  const auto* recovered = observer.get();
  KJ_REQUIRE(recovered && observer.revision() == 4);
  KJ_REQUIRE(recovered->select(host, "/app").workerId == "alpha/fixture" &&
      recovered->select(host, "/probe").kind == Kind::SELECTED);
}

void nodeCpuUse() {
  TempDir directory;
  const auto root = std::filesystem::path(directory.path);
  const auto group = root / "system.slice/worker.service";
  std::filesystem::create_directories(group);
  write(root / "cpu.max", "50000 100000\n");
  std::istringstream membership("9:cpu:/legacy\n0::/system.slice/worker.service\n");
  const auto ownGroup = cpuCgroupFromMembership(membership, root);
  KJ_REQUIRE(ownGroup == group);  // The service has a cpu.stat and inherits its parent quota.
  KJ_REQUIRE(cpusWithinQuota(8, ownGroup, root) == 1);
  std::istringstream legacyOnly("9:cpu:/legacy\n");
  KJ_REQUIRE(cpuCgroupFromMembership(legacyOnly, root).empty());

  const auto stat = ownGroup / "cpu.stat";
  NodeCpuUse cpu(stat, 0.5);
  auto sample = [&](double nowMs, uint64_t usec) {
    write(stat, "user_usec 10\nusage_usec " + std::to_string(usec) + "\nsystem_usec 0\n");
    cpu.sample(nowMs);
  };
  sample(0, 0);
  sample(1000, 500000);
  KJ_REQUIRE(!cpu.full(1000), "two seconds of history are required");
  sample(2000, 949999);
  KJ_REQUIRE(!cpu.full(2000), "one microsecond below the threshold");
  sample(3000, 1425000);
  KJ_REQUIRE(cpu.full(3000), "950 permille of half a CPU");
  KJ_REQUIRE(!cpu.full(5001), "stale samples do not refuse");
  sample(4000, 1425000);
  KJ_REQUIRE(!cpu.full(4000), "idle clears saturation as the window moves");
  sample(5000, 100000);
  KJ_REQUIRE(!cpu.full(5000), "a counter reset discards the old window");
  write(stat, "user_usec 10\n");
  cpu.sample(6000);
  KJ_REQUIRE(!cpu.full(6000), "missing usage clears the reading");
}

void nativeConfig() {
  TempDir directory;
  write(directory / "default.json", "{}");
  const auto direct = ServerConfig::load({});
  const auto decoded = ServerConfig::load(directory / "default.json");
  for (const auto* config : {&direct, &decoded}) {
    KJ_REQUIRE(config->processPool.ordinaryServer == "threaded");
    KJ_REQUIRE(config->ingressKeepalive.idleSeconds == 30 && config->ingressKeepalive.intervalSeconds == 10 &&
        config->ingressKeepalive.probes == 3);
    KJ_REQUIRE(config->processPool.cpuLimitMs == 30000 && config->processPool.processCpuLimitMs(true) == 30000);
  }
  write(directory / "limits.json", "{\"cpuLimitMs\":200,\"memoryLimitMiB\":64}");
  const auto overridden = ServerConfig::load(directory / "limits.json");
  KJ_REQUIRE(overridden.processPool.cpuLimitMs == 200 && overridden.processPool.processCpuLimitMs(true) == 200 &&
      overridden.processPool.memoryLimitMiB == 64);
  write(directory / "limits.json", R"({"cpuLimitMs":45000})");
  const auto capped = ServerConfig::load(directory / "limits.json").processPool;
  KJ_REQUIRE(capped.processCpuLimitMs(false) == 45000 && capped.processCpuLimitMs(true) == 30000);
  write(directory / "keepalive.json", R"({"ingress":{"tcpKeepalive":{"idleSeconds":2,"intervalSeconds":1,"probes":2}}})");
  const auto keepalive = ServerConfig::load(directory / "keepalive.json").ingressKeepalive;
  KJ_REQUIRE(keepalive.idleSeconds == 2 && keepalive.intervalSeconds == 1 && keepalive.probes == 2);
  write(directory / "keepalive-invalid.json", R"({"ingress":{"tcpKeepalive":{"probes":0}}})");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { ServerConfig::load(directory / "keepalive-invalid.json"); }) != kj::none);
  for (const auto [group, key] : {std::pair{"processPool", "tenantInFlightLimit"},
      {"processPool", "tenantAdmissionWaitMs"}, {"processPool", "threadedThreadIdleMs"},
      {"placement", "rootLimit"}, {"placement", "nestedLimit"}, {"placement", "tenantRootLimit"},
      {"placement", "tenantNestedLimit"}, {"placement", "tenantBorrowBelowPercent"},
      {"placement", "equalLimitsForTest"}}) {
    auto path = directory / "removed-setting.json";
    write(path, std::string("{\"") + group + "\":{\"" + key + "\":0}}");
    auto error = kj::runCatchingExceptions([&] { ServerConfig::load(path); });
    KJ_REQUIRE(KJ_ASSERT_NONNULL(error).getDescription().contains(
        kj::str(group, ".", key, " is not a setting any more")));
  }
  setenv("COWORKERD_TENANT_IN_FLIGHT_LIMIT", "0", 1);
  KJ_DEFER(unsetenv("COWORKERD_TENANT_IN_FLIGHT_LIMIT"));
  auto error = kj::runCatchingExceptions([] { ServerConfig::load({}); });
  KJ_REQUIRE(KJ_ASSERT_NONNULL(error).getDescription().contains("is not a setting any more"));
}

void cgroupMemory() {
  using Pressure = MemoryWatermark;
  // memory.current and memory.stat belong to the same capped group. File
  // cache on either reclaim list can be clean. Shared and dirty pages cannot
  // be discounted, nor can bytes missing from the reclaim lists.
  TempDir group;
  Pressure::Source measured{(group / "memory.current").string(), {}};
  write(group / "memory.current", "1000\n");
  KJ_REQUIRE(measured.read().value() == 0);
  auto sample = [&](const std::string& fields) {
    write(group / "memory.stat", "file 800\nunknown 123\nshmem 100\nanon 150\n" + fields);
    return measured.read().value();
  };
  KJ_REQUIRE(sample("inactive_file 100\nactive_file 600\nfile_dirty 0\nfile_writeback 0\n") == 300);
  KJ_REQUIRE(sample("active_file 700\ninactive_file 100\nfile_dirty 40\nfile_writeback 10\n") == 350);
  KJ_REQUIRE(sample("active_file 400\ninactive_file 100\nfile_dirty 40\nfile_writeback 10\n") == 550);
  KJ_REQUIRE(sample("active_file 400\ninactive_file 100\nfile_dirty 490\nfile_writeback 80\n") == 1000);
  KJ_REQUIRE(sample("kernel 200\nactive_file 600\ninactive_file 200\nfile_dirty 0\nfile_writeback 0\n") == 450);
  KJ_REQUIRE(sample("active_file 100\ninactive_file 600\nfile_dirty invalid\nfile_writeback 0\n") == 0);
  KJ_REQUIRE(sample("active_file 400\ninactive_file 100\n") == 0);
  // Both admission and growth use the same reading.
  Pressure memory(0, {});
  const auto bytes = sample("active_file 600\ninactive_file 100\nfile_dirty 0\nfile_writeback 0\n");
  memory.observe(bytes, memory.stamp());
  KJ_REQUIRE(memory.remaining() == memory.limit() - bytes);
}

void processRssWarning() {
  using Pressure = MemoryWatermark;
  Pressure::Policy policy(1000, {});
  KJ_REQUIRE(policy.update(799) == Pressure::NORMAL);
  KJ_REQUIRE(policy.update(800) == Pressure::NO_EXPANSION);
  KJ_REQUIRE(policy.update(900) == Pressure::NO_ORDINARY);
  KJ_REQUIRE(policy.update(950) == Pressure::NO_OBJECTS);
  KJ_REQUIRE(policy.update(899) == Pressure::NO_OBJECTS);
  KJ_REQUIRE(policy.update(949) == Pressure::NO_ORDINARY);
  KJ_REQUIRE(policy.update(899) == Pressure::NO_ORDINARY);
  KJ_REQUIRE(policy.update(899) == Pressure::NO_EXPANSION);
  KJ_REQUIRE(policy.update(700) == Pressure::NO_EXPANSION);
  KJ_REQUIRE(policy.update(700) == Pressure::NORMAL);
  Pressure::Policy large(64ull << 30, {93.75, 96.875, 98.4375});
  KJ_REQUIRE(large.expansion == (60ull << 30) && large.ordinary == (62ull << 30) &&
      large.objects == (63ull << 30));
  KJ_REQUIRE(large.update(63ull << 30) == Pressure::NO_OBJECTS);
  KJ_REQUIRE(large.update(0) == Pressure::NO_OBJECTS && large.update(0) == Pressure::NORMAL);
  // A missed PID read in RSS mode must not credit the same headroom twice.
  Pressure::ProcessSample child;
  auto covered = child.observe(700, false, 300, 0);
  KJ_REQUIRE(covered == 300);
  covered = child.observe(0, false, 380, covered);
  KJ_REQUIRE(child.resident == 700 && covered == 300);
  KJ_REQUIRE(child.observe(0, false, 380, covered) == 300);
  KJ_REQUIRE(child.observe(0, true, 380, covered) == 380);
  covered = child.observe(0, false, 250, covered);
  KJ_REQUIRE(covered == 250 && child.observe(0, false, 380, covered) == 250);
  KJ_REQUIRE(child.observe(780, false, 380, covered) == 380 && child.resident == 780);
  Pressure::ProcessSample replacement;
  KJ_REQUIRE(replacement.observe(0, false, 380, 0) == 0 && replacement.resident == 0);
  Pressure::Source fallback;
  KJ_REQUIRE(!fallback.read().has_value());
  Pressure::Source missing{"/dev/null", {}};
  KJ_REQUIRE(missing.read().value_or(1) == 0);

  ProcessRssWarning ordinary;
  for (int ms = 0; ms <= 5000; ms += 1000)
    KJ_REQUIRE(!ordinary.observe(ms, 101, 100, true), "an admission refusal is required");
  ordinary.memoryRefused();
  for (int ms = 6000; ms < 11000; ms += 1000)
    KJ_REQUIRE(!ordinary.observe(ms, 101, 100, true));
  KJ_REQUIRE(ordinary.observe(11000, 101, 100, true).value_or(0) == 5000);
  KJ_REQUIRE(!ordinary.observe(12000, 102, 100, true), "only one warning per episode");
  ordinary.admitted();
  for (int ms = 13000; ms <= 18000; ms += 1000)
    KJ_REQUIRE(!ordinary.observe(ms, 101, 100, true), "successful admission clears the refusal");
  ordinary.memoryRefused();
  KJ_REQUIRE(!ordinary.observe(19000, 101, 100, true));
  KJ_REQUIRE(!ordinary.observe(20000, 100, 100, true), "recovery clears the refusal at the admission line");
  for (int ms = 21000; ms <= 26000; ms += 1000)
    KJ_REQUIRE(!ordinary.observe(ms, 101, 100, true));
  ordinary.memoryRefused();
  for (int ms = 27000; ms < 32000; ms += 1000)
    KJ_REQUIRE(!ordinary.observe(ms, 101, 100, true));
  KJ_REQUIRE(ordinary.observe(32000, 101, 100, true).value_or(0) == 5000);

  ProcessRssWarning durable;
  KJ_REQUIRE(!durable.observe(0, 201, 200, false));
  KJ_REQUIRE(!durable.observe(5000, 201, 200, false), "missing samples cannot establish sustained RSS");
  KJ_REQUIRE(!durable.observe(6000, 0, 200, false), "an unavailable sample clears the observation");
  for (int ms = 7000; ms < 12000; ms += 1000)
    KJ_REQUIRE(!durable.observe(ms, 201, 200, false));
  KJ_REQUIRE(durable.observe(12000, 201, 200, false).value_or(0) == 5000,
      "durable RSS above the slot budget can warn without an admission refusal");
  KJ_REQUIRE(!durable.observe(13000, 201, 200, false));
}

void ordinaryResourceAdmission() {
  auto execution = std::make_shared<NativeExecutionByteBudget>(500);
  {
    NativeExecutionByteCredit registration(execution, NativeExecutionBytes::REGISTRATION, 100);
    NativeExecutionByteCredit session(execution, NativeExecutionBytes::SESSION, 250);
    KJ_REQUIRE(registration.isAcquired() && session.isAcquired());
    {
      NativeExecutionByteCredit waiter(execution, NativeExecutionBytes::WAITER, 150);
      NativeExecutionByteCredit refused(execution, NativeExecutionBytes::OPEN, 1);
      KJ_REQUIRE(waiter.isAcquired() && !refused.isAcquired());
      KJ_REQUIRE((execution->snapshot() == NativeExecutionByteBudget::Totals{100, 150, 250, 0}));
    }
    NativeExecutionByteCredit open(execution, NativeExecutionBytes::OPEN, 150);
    KJ_REQUIRE(open.isAcquired());
    KJ_REQUIRE((execution->snapshot() == NativeExecutionByteBudget::Totals{100, 0, 250, 150}));
  }
  KJ_REQUIRE((execution->snapshot() == NativeExecutionByteBudget::Totals{}));

  // A cancellation frame's lifetime uses the same real memory budget as
  // other retained execution data.
  auto sql = std::make_shared<NativeExecutionByteBudget>(96 * 1024);
  {
    NativeExecutionByteCredit first(sql, NativeExecutionBytes::SQL_CANCEL, 48 * 1024);
    NativeExecutionByteCredit second(sql, NativeExecutionBytes::SQL_CANCEL, 40 * 1024);
    NativeExecutionByteCredit excess(sql, NativeExecutionBytes::SQL_CANCEL, 9 * 1024);
    KJ_REQUIRE(first.isAcquired() && second.isAcquired() && !excess.isAcquired());
    KJ_REQUIRE(sql->snapshot()[static_cast<size_t>(NativeExecutionBytes::SQL_CANCEL)] == 88 * 1024);
  }
  KJ_REQUIRE((sql->snapshot() == NativeExecutionByteBudget::Totals{}));

  constexpr uint64_t MiB = 1ull << 20;
  auto measured = std::make_shared<NativeExecutionByteBudget>(200 * MiB);
  uint64_t live = 0;
  measured->grow = [&](uint64_t before, uint64_t after) {
    KJ_REQUIRE(before == live);
    if (after > MiB) return false;
    live = after;
    return true;
  };
  {
    NativeExecutionByteCredit first(measured, NativeExecutionBytes::INGRESS, MiB);
    NativeExecutionByteCredit second(measured, NativeExecutionBytes::EGRESS, 1);
    KJ_REQUIRE(first.isAcquired() && !second.isAcquired() && live == MiB);
  }
  KJ_REQUIRE(live == 0);

  KJ_REQUIRE(descriptorLimitError(KJ_EXCEPTION(OVERLOADED, "socket()", strerror(EMFILE))));
  KJ_REQUIRE(descriptorLimitError(KJ_EXCEPTION(OVERLOADED, "accept()", strerror(ENFILE))));
  KJ_REQUIRE(!descriptorLimitError(KJ_EXCEPTION(FAILED, "accept()", strerror(EMFILE))));
  KJ_REQUIRE(!descriptorLimitError(KJ_EXCEPTION(OVERLOADED, "socket()", strerror(EAGAIN))));

  constexpr auto fixed = poolDescriptors(4, 1) + OTHER_INGRESS_DESCRIPTORS;
  KJ_REQUIRE(invocationSocketLimit(65536, fixed) == 64382);
  InvocationSocketBudget sockets(3);
  KJ_REQUIRE(sockets.open(InvocationSocket::INGRESS));
  KJ_REQUIRE(sockets.open(InvocationSocket::BINDING));
  KJ_REQUIRE(sockets.open(InvocationSocket::NATIVE));
  KJ_REQUIRE(sockets.snapshot().remaining == 0 && !sockets.open(InvocationSocket::NATIVE));
  // The OS has already accepted the stream. Charge it even if a new native
  // connection would be refused before dispatch.
  KJ_REQUIRE(sockets.open(InvocationSocket::INGRESS));
  KJ_REQUIRE(sockets.snapshot().owned(InvocationSocket::INGRESS) == 2);
  sockets.close(InvocationSocket::INGRESS);
  sockets.close(InvocationSocket::BINDING);
  const auto afterClose = sockets.snapshot();
  KJ_REQUIRE(afterClose.remaining == 1 && afterClose.owned(InvocationSocket::NATIVE) == 1);
  sockets.close(InvocationSocket::INGRESS);
  sockets.close(InvocationSocket::NATIVE);
  KJ_REQUIRE(sockets.snapshot().remaining == 3);

  // One open relay, a declined response streaming as HTTP, and one native
  // connection still closing. The accepted streams also include observers
  // and the new upgrade. Returning a WebSocket place does not close them.
  InvocationSocketBudget serving(7, OTHER_ACCEPTED_STREAM_DESCRIPTORS);
  for (int i = 0; i < 3; ++i) KJ_REQUIRE(serving.open(InvocationSocket::NATIVE));
  for (int i = 0; i < 4; ++i) KJ_REQUIRE(serving.open(InvocationSocket::INGRESS));
  KJ_REQUIRE(serving.open(InvocationSocket::BINDING));
  const auto overlap = serving.snapshot();
  KJ_REQUIRE(overlap.owned(InvocationSocket::NATIVE) == 3 && overlap.acceptedFromReserve == 5);
  KJ_REQUIRE(overlap.remaining == 4);
  KJ_REQUIRE(serving.open(InvocationSocket::NATIVE));
  KJ_REQUIRE(serving.snapshot().remaining == 3);
  serving.close(InvocationSocket::INGRESS);
  serving.close(InvocationSocket::NATIVE);
  KJ_REQUIRE(serving.snapshot().acceptedFromReserve == 4 && serving.snapshot().remaining == 4);

  // Accepted sockets past their reserved share still compete with demand.
  // Unused accepted-stream credits do not become additional native credits.
  InvocationSocketBudget shared(2, 1);
  KJ_REQUIRE(shared.open(InvocationSocket::INGRESS));
  KJ_REQUIRE(shared.open(InvocationSocket::BINDING));
  KJ_REQUIRE(shared.open(InvocationSocket::NATIVE));
  KJ_REQUIRE(shared.snapshot().acceptedFromReserve == 1 && shared.snapshot().remaining == 0);
  KJ_REQUIRE(!shared.open(InvocationSocket::NATIVE));
  shared.close(InvocationSocket::BINDING);
  KJ_REQUIRE(shared.open(InvocationSocket::NATIVE));
  shared.close(InvocationSocket::INGRESS);
  KJ_REQUIRE(shared.snapshot().acceptedFromReserve == 0 && !shared.open(InvocationSocket::NATIVE));

  InvocationSocketBudget upstream(1, 1);
  KJ_REQUIRE(upstream.open(InvocationSocket::EGRESS_CLIENT));
  KJ_REQUIRE(upstream.open(InvocationSocket::EGRESS_UPSTREAM));
  KJ_REQUIRE(!upstream.open(InvocationSocket::EGRESS_UPSTREAM));
  KJ_REQUIRE(!upstream.acceptedOverBudget());
  // The accepted descriptor is already owned, even if its next request must
  // be refused. Release it before creating another native or upstream socket.
  KJ_REQUIRE(upstream.open(InvocationSocket::BINDING));
  KJ_REQUIRE(upstream.acceptedOverBudget());
  upstream.close(InvocationSocket::EGRESS_UPSTREAM);
  KJ_REQUIRE(!upstream.acceptedOverBudget() && !upstream.open(InvocationSocket::NATIVE));
  upstream.close(InvocationSocket::BINDING);
  KJ_REQUIRE(upstream.open(InvocationSocket::NATIVE));
}

void ingressDescriptorPlan() {
  // Default pool budget for one ordinary, two quarantine and one durable process plus a replacement.
  constexpr uint64_t pool = poolDescriptors(4, 1) + 3;
  struct Case {
    const char* name;
    uint64_t soft, hard;
    uint32_t configured, descriptorSockets, sockets;
    uint64_t effectiveSoft;
  };
  for (const auto& row : {
      Case{"low inherited soft", 1024, 524288, 0, 261565, 261565, 524287},
      Case{"service soft limit", 65536, 65536, 0, 32189, 32189, 65536},
      Case{"unlimited", UINT64_MAX, UINT64_MAX, 0, UINT32_MAX, UINT32_MAX, UINT64_MAX},
      Case{"default clamped by hard limit", 1024, 1160, 0, 1, 1, 1159},
      Case{"one configured slot", 1024, 1160, 5, 1, 1, 1159},
      Case{"zero configured slots", 1024, 1158, 5, 0, 0, 1024},
      Case{"above hard limit", 1024, 65536, 40000, 32189, 32189, 65535},
      Case{"large override", 1024, 65536, 20000, 32189, 20000, 41157},
      Case{"small override", 1024, 524288, 2, 261565, 2, 1161},
  }) {
    const auto plan = planIngressDescriptors(row.soft, row.hard, pool, row.configured);
    KJ_REQUIRE(plan.descriptorWebSockets == row.descriptorSockets && plan.webSockets == row.sockets &&
        plan.softLimit == row.effectiveSoft, row.name, plan.descriptorWebSockets, plan.webSockets, plan.softLimit);
  }
}

void cpuAffinityAndProcessHeat() {
  KJ_REQUIRE(quotaCpuCount(150000, 100000) == 2 && quotaCpuCount(200000, 100000) == 2);
  KJ_REQUIRE(quotaCpuCount(UINT64_MAX, 1) == UINT32_MAX && quotaCpuCount(1, 0) == 0);
  TempDir directory;
  const auto leaf = std::filesystem::path(directory.path) / "parent/leaf";
  std::filesystem::create_directories(leaf);
  write(leaf / "cpu.max", "max 100000\n");
  write(leaf.parent_path() / "cpu.max", "150000 100000\n");
  write(std::filesystem::path(directory.path) / "cpu.max", "400000 100000\n");
  KJ_REQUIRE(cpusWithinQuota(16, leaf, directory.path) == 2);
  KJ_REQUIRE(cpusWithinQuota(1, leaf, directory.path) == 1);
  write(leaf / "cpu.max", "100000 100000\n");
  KJ_REQUIRE(cpusWithinQuota(16, leaf, directory.path) == 1);
#ifdef __linux__
  const auto child = fork(); KJ_REQUIRE(child >= 0);
  if (!child) {
    cpu_set_t available, two;
    if (sched_getaffinity(0, sizeof(available), &available) != 0) _exit(1);
    CPU_ZERO(&two); unsigned count = 0;
    for (unsigned cpu = 0; cpu < CPU_SETSIZE && count < 2; ++cpu) if (CPU_ISSET(cpu, &available)) {
      CPU_SET(cpu, &two); ++count;
    }
    if (sched_setaffinity(0, sizeof(two), &two) != 0) _exit(1);
    const auto actual = availableProcessCpus();
    _exit(actual >= 1 && actual <= count ? 0 : 1);
  }
  int status = 0; KJ_REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0);
#endif
  ProcessHeat heat;
  heat.touch("a", 0); heat.touch("b", 1); heat.touch("c", 2); heat.touch("a", 3);
  heat.expire(4, 2);
  KJ_REQUIRE(heat.size() == 2 && heat.find("b") == heat.end() && heat.find("a")->second == 3);
  heat.touch("c", 4); heat.expire(6, 2);
  KJ_REQUIRE(heat.size() == 1 && heat.find("c") != heat.end());
  heat.expire(6.001, 2); KJ_REQUIRE(heat.size() == 0);
  for (unsigned i = 0; i < 1000; ++i) heat.touch("same", i);
  KJ_REQUIRE(heat.size() == 1); heat.expire(1000, 0); KJ_REQUIRE(heat.size() == 0);
}

void eventLoopProgress() {
  class Port final: public kj::EventPort {
  public:
    bool wait() override { KJ_FAIL_REQUIRE("runnable continuation chain must not sleep"); }
    bool poll() override {
      ++polls;
      largestBatch = kj::max(largestBatch, callbacks - atLastPoll);
      atLastPoll = callbacks;
      timer.advanceTo(timer.now() + 1 * kj::MILLISECONDS);
      return false;
    }
    kj::Promise<void> burst(unsigned remaining) {
      return kj::evalLater([this, remaining]() -> kj::Promise<void> {
        ++callbacks;
        if (remaining == 1) return kj::READY_NOW;
        return burst(remaining - 1);
      });
    }
    kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
    unsigned callbacks = 0, polls = 0, atLastPoll = 0, largestBatch = 0;
  } port;
  kj::EventLoop loop(port);
  kj::WaitScope scope(loop);
  configureNodeEventLoop(scope);
  port.burst(1000).wait(scope);
  // Ready I/O is checked during the burst, every NODE_BUSY_POLL_INTERVAL turns: not every other turn (each poll
  // is system calls on the node's main thread), and not never.
  KJ_REQUIRE(port.callbacks == 1000 && port.polls > 0 && port.largestBatch <= NODE_BUSY_POLL_INTERVAL + 1 &&
      port.largestBatch >= NODE_BUSY_POLL_INTERVAL / 4,
      "ready I/O must be checked during a continuation burst, every so many turns", port.polls, port.largestBatch);
  // The interval itself: 32 to 128 turns, not the old 1 (a poll every other turn).
  KJ_REQUIRE(NODE_BUSY_POLL_INTERVAL >= 32 && NODE_BUSY_POLL_INTERVAL <= 128, NODE_BUSY_POLL_INTERVAL);
  KJ_REQUIRE(port.largestBatch >= 8, "ready I/O polls must leave room for a batch of continuations", port.largestBatch);

  auto burst = port.burst(1000).eagerlyEvaluate(nullptr);
  yieldForIngress(port.timer).wait(scope);
  KJ_REQUIRE(port.callbacks > 1000 && port.callbacks < 2000,
      "new ingress must resume while established connections are still runnable", port.callbacks);
  burst.wait(scope);
}

// A line its server already cut (the threaded server forwards at most 4,096 bytes of a message, and its size) is
// marked truncated with its full size, as a line past the drainer's own limit is; a short line is not
// (log-quota-isolation: the threaded path lost the mark and the count).
void tenantLineTruncation() {
  auto parse = [](const std::string& text) { return parseTenantLine(std::string_view(text).substr(0, text.size() - 1)); };
  const auto earlier = tenantLineText("acme/noisy", "v1", "log", std::string(4096, 'x'), 5000);
  auto line = parse(earlier);
  KJ_REQUIRE(line.has_value() && line->messageBytes == 5000 && line->message.size() == 4096);
  auto keep = tenantLineKeep(*line, 4096);
  KJ_REQUIRE(keep.truncated && keep.bytes == 4096 && keep.messageBytes == 5000);
  const auto own = tenantLineText("acme/noisy", "v1", "log", std::string(5000, 'y'));
  line = parse(own);
  KJ_REQUIRE(line.has_value() && line->messageBytes == 0);
  keep = tenantLineKeep(*line, 4096);
  KJ_REQUIRE(keep.truncated && keep.bytes == 4096 && keep.messageBytes == 5000);
  // A message of 4,096 quotes its server cut from 5,000 raw bytes: escaped, the text kept is 8,192 bytes, more than the
  // raw size; under a drainer limit above it the line is still marked, with the raw size its server sent.
  std::string quotes;
  for (int at = 0; at < 4096; ++at) quotes += "\\\"";
  line = parse(tenantLineText("acme/noisy", "v1", "log", quotes, 5000));
  KJ_REQUIRE(line.has_value() && line->message.size() == 8192 && line->messageBytes == 5000);
  keep = tenantLineKeep(*line, 1 << 20);
  KJ_REQUIRE(keep.truncated && keep.bytes == 8192 && keep.messageBytes == 5000, keep.messageBytes);
  line = parse(tenantLineText("acme/quiet", "v1", "info", "hello"));
  KJ_REQUIRE(line.has_value() && !tenantLineKeep(*line, 4096).truncated && tenantLineKeep(*line, 4096).bytes == 5);
  KJ_REQUIRE(!parseTenantLine("{\"workerId\":\"acme/quiet\",\"versionId\":\"v1\",\"level\":\"info\",\"message\":\"x\",\"messageBytes\":}").has_value());
}

// A Durable Object call its node's secret dictionary could not take is SECRET_UNAVAILABLE, as at its admission,
// whether admission or the descriptor finds it; a durable process not ready stays DO_UNAVAILABLE.
void durableNotSent() {
  const auto completion = durablePreparationRefusal(true, false, {}, "ready-process");
  KJ_REQUIRE(completion.status == 503 && completion.code == "OVERLOADED" &&
      completion.reason == "node completion memory" && completion.notExecuted && completion.retryable,
      "a denied durable completion reservation must not report an unavailable process");
  const auto secret = durablePreparationRefusal(false, true, "secret capacity", "ready-process");
  KJ_REQUIRE(secret.code == "SECRET_UNAVAILABLE" && secret.reason == "secret capacity");
  const auto process = durablePreparationRefusal(false, false, {}, "unready-process");
  KJ_REQUIRE(process.code == "DO_UNAVAILABLE" && process.reason.find("unready-process") != std::string::npos);
  KJ_REQUIRE(std::string_view(durableNotSentCode(true)) == "SECRET_UNAVAILABLE");
  KJ_REQUIRE(std::string_view(durableNotSentCode(false)) == "DO_UNAVAILABLE");
  KJ_REQUIRE(acceptsForwardedAlarm(0));
  KJ_REQUIRE(!acceptsForwardedAlarm(1));
}

// The process pool refreshes once per turn: the first call of a turn does the work, the later ones of that turn
// do not, and the next turn does it again.
void oncePerTurn() {
  kj::EventLoop loop;
  kj::WaitScope scope(loop);
  struct Handler final: kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&& e) override { kj::throwFatalException(kj::mv(e)); } } handler;
  kj::TaskSet tasks(handler);
  OncePerTurn turn(tasks);
  unsigned done = 0;
  auto ask = [&]() { if (turn.first()) ++done; };
  ask(); ask(); ask();
  KJ_REQUIRE(done == 1, done);
  kj::evalLater([&]() { ask(); ask(); }).wait(scope);
  KJ_REQUIRE(done == 2, done);
  kj::evalLater([&]() {}).wait(scope);
  ask();
  KJ_REQUIRE(done == 3, done);
}

// memory.events stays open and is read from its start: a counter rewritten in place after the file's name is gone
// is still read.
void memoryEvents() {
  KJ_REQUIRE(oomKillsIn("low 0\nhigh 0\nmax 4\noom 2\noom_kill 3\noom_group_kill 0\n") == 3);
  KJ_REQUIRE(oomKillsIn("low 0\n") == 0);
  char path[] = "/tmp/coworkerd-memory-events-XXXXXX";
  const int fd = mkstemp(path);
  KJ_REQUIRE(fd >= 0);
  const std::string first = "low 0\noom_kill 3\n";
  KJ_REQUIRE(::write(fd, first.data(), first.size()) == ssize_t(first.size()));
  MemoryEventsReader reader(path);
  KJ_REQUIRE(reader.oomKills() == 3);
  KJ_REQUIRE(unlink(path) == 0);
  const std::string second = "low 0\noom_kill 12\n";
  KJ_REQUIRE(pwrite(fd, second.data(), second.size(), 0) == ssize_t(second.size()));
  KJ_REQUIRE(reader.oomKills() == 12, reader.oomKills());
  close(fd);
}

// Shutdown signals survive arrival before a wait and cancellation of a wait,
// and an empty receiver waits instead of inventing a notification.
void shutdownSignals() {
  ShutdownSignals signals;
  auto io = kj::setupAsyncIo();
  KJ_REQUIRE(raise(SIGTERM) == 0);
  KJ_REQUIRE(signals.next(io.unixEventPort).wait(io.waitScope) == SIGTERM);
  auto later = signals.next(io.unixEventPort);
  KJ_REQUIRE(!later.poll(io.waitScope), "no signal is pending yet");
  KJ_REQUIRE(kill(getpid(), SIGINT) == 0);
  KJ_REQUIRE(later.wait(io.waitScope) == SIGINT);
  KJ_REQUIRE(kill(getpid(), SIGTERM) == 0);
  KJ_REQUIRE(signals.next(io.unixEventPort).wait(io.waitScope) == SIGTERM);
  {
    auto cancelled = signals.next(io.unixEventPort);
    KJ_REQUIRE(!cancelled.poll(io.waitScope));
  }
  KJ_REQUIRE(kill(getpid(), SIGINT) == 0);
  KJ_REQUIRE(signals.next(io.unixEventPort).wait(io.waitScope) == SIGINT,
      "cancelling a waiter must not lose the next signal");
  KJ_REQUIRE(kill(getpid(), SIGTERM) == 0);
  KJ_REQUIRE(kill(getpid(), SIGINT) == 0);
  const int first = signals.next(io.unixEventPort).wait(io.waitScope);
  const int second = signals.next(io.unixEventPort).wait(io.waitScope);
  KJ_REQUIRE(first != second && (first == SIGTERM || first == SIGINT) &&
      (second == SIGTERM || second == SIGINT), "both signals queued before the wait must arrive");
}

void trialVerdicts() {
  KJ_REQUIRE(!nodeCompatibilityEnabled("2026-08-03", {}));
  KJ_REQUIRE(nodeCompatibilityEnabled("2026-08-04", {}));
  KJ_REQUIRE(nodeCompatibilityEnabled("2024-01-01", {"nodejs_compat"}));
  KJ_REQUIRE(nodeCompatibilityEnabled("2024-01-01", {"nodejs_compat_v2"}));
  KJ_REQUIRE(nodeCompatibilityEnabled("2026-08-04", {"no_nodejs_compat"}));
  KJ_REQUIRE(nodeCompatibilityEnabled("2026-08-04", {"no_nodejs_compat_v2"}));
  KJ_REQUIRE(!nodeCompatibilityEnabled("2026-08-04", {"no_nodejs_compat", "no_nodejs_compat_v2"}));
  // Both module registries report the missing module. Only a version without Node compatibility
  // should be told to enable it; an enabled version needs a different module or runtime support.
  for (const auto* missing : {"Error: No such module \"node:unprovided\".\n  imported from \"index.js\"",
      "Error: Module not found: node:unprovided\n  at index.js:1:1"}) {
    auto off = classifyTrialFailure("evaluation", "Error", missing, false, false, 30000, 128, false);
    auto on = classifyTrialFailure("evaluation", "Error", missing, false, false, 30000, 128, true);
    KJ_REQUIRE(off.category == "COMPATIBILITY_FLAG" && off.message.find("need the nodejs_compat") != std::string::npos);
    KJ_REQUIRE(on.category == "UNSUPPORTED_NODE_MODULE" && on.limit.empty());
    KJ_REQUIRE(on.message.find("node:unprovided") != std::string::npos && on.message.find("index.js") != std::string::npos);
    KJ_REQUIRE(on.message.find("Node compatibility is enabled") != std::string::npos &&
        on.message.find("need the nodejs_compat") == std::string::npos);
    KJ_REQUIRE(classifyLoadRejection("evaluation", "Error", missing, false, false, 30000, 128, true).category == on.category);
  }
  for (const auto* missing : {"Error: No such module \"missing.js\".", "Error: Module not found: file:///missing.js"})
    for (bool enabled : {false, true})
      KJ_REQUIRE(classifyTrialFailure("evaluation", "Error", missing, false, false, 30000, 128, enabled).category == "MISSING_MODULE");
  auto bridge = classifyTrialFailure("bridge", "Error", "Missing trusted ordinary worker plan", false, false, 30000, 128);
  KJ_REQUIRE(bridge.category == "LOAD_FAILED" && bridge.limit.empty() &&
      bridge.message == "the trial could not reach the runtime: remote exception: remote.jsg.Error: Missing trusted ordinary worker plan");
  auto decode = classifyTrialFailure("code", "SyntaxError", "invalid JSON", false, false, 30000, 128);
  KJ_REQUIRE(decode.category == "INVALID_MODULE");
  KJ_REQUIRE(classifyTrialFailure("code", "SyntaxError", "Uncaught SyntaxError: invalid JSON", false, false, 30000, 128).message == "a module cannot be decoded: SyntaxError: invalid JSON");
  auto unavailable = classifyTrialFailure("code", "Error", "Trusted source fetch failed: 503", false, false, 30000, 128);
  KJ_REQUIRE(unavailable.category == "UNAVAILABLE");
  auto cpu = classifyTrialFailure("evaluation", "Error", "CPU_LIMIT_EXCEEDED", true, false, 30000, 128);
  auto memory = classifyTrialFailure("evaluation", "Error", "MEMORY_LIMIT_EXCEEDED", false, true, 30000, 128);
  KJ_REQUIRE(cpu.category == "LIMIT_EXCEEDED" && cpu.limit == "cpu" && memory.limit == "memory");
  KJ_REQUIRE(classifyTrialFailure("evaluation", "Error", "Error: tenant top-level throw", false, false, 30000, 128).category == "TOP_LEVEL_THROW");
  auto native = classifyTrialFailure("evaluation", "Error", "Uncaught Error: top-level failure\nat index.js:1:7", false, false, 30000, 128);
  KJ_REQUIRE(native.message == "Error: top-level failure (at index.js:1:7)");
  KJ_REQUIRE(classifyTrialFailure("evaluation", "Error", "Error: failure\nat index.js:1:" + std::string(80, '9'), false, false, 30000, 128).category == "TOP_LEVEL_THROW");
  // The call path classifies other failures at the stage the native server
  // reported; a report without a stage keeps the general load classification.
  KJ_REQUIRE(classifyLoadRejection("", "Error", "Missing trusted ordinary worker plan", false, false, 30000, 128).category == "TOP_LEVEL_THROW");
  KJ_REQUIRE(classifyLoadRejection("evaluation", "Error", "Error: tenant top-level throw", false, false, 30000, 128).category == "TOP_LEVEL_THROW");
  KJ_REQUIRE(classifyLoadRejection("code", "SyntaxError", "invalid JSON", false, false, 30000, 128).category == "INVALID_MODULE");
  // Both call-path sites answer a bridge failure as the platform's: PROCESS_UNAVAILABLE, which placement
  // retries on the next node, never a LOAD_FAILED of the version, and no word about a trial.
  const auto platform = callPathPlatformFailure("bridge", "Missing trusted ordinary worker plan");
  const bool mapped = platform.has_value() && platform->code == "PROCESS_UNAVAILABLE" && platform->category == "bridge" &&
      platform->reason == "the native process could not get this call's plan from the node: Missing trusted ordinary worker plan" &&
      platform->reason.find("trial") == std::string::npos;
  KJ_REQUIRE(mapped);
  KJ_REQUIRE(placementRetryable(platform->code, platform->category) && !placementRetryable("LOAD_FAILED", "evaluation"));
  const bool tenantStages = !callPathPlatformFailure("evaluation", "Error: tenant top-level throw").has_value() &&
      !callPathPlatformFailure("code", "x").has_value() && !callPathPlatformFailure("", "Missing trusted ordinary worker plan").has_value();
  KJ_REQUIRE(tenantStages);
}

auto number(const std::string& bytes, const char* field) {
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::StringPtr(bytes.c_str()), root);
  auto value = json::field(root, field);
  KJ_REQUIRE(value.isNumber(), field);
  return value.getNumber();
}
std::string deadlineJson(double value) {
  std::ostringstream body;
  exactDeadlinePrecision(body) << "{\"expiresAtMonotonicMs\":" << value << '}';
  return body.str();
}
void deadlines() {
  // A fractional monotonic timestamp from a captured server log must survive JSON serialization.
  constexpr double historical = 116947232.28310399;
  KJ_REQUIRE(bool(deadlineJson(historical) == "{\"expiresAtMonotonicMs\":116947232.28310399}"));
  const double fractional = 123456789.12345678;
  for (const auto deadline : {0.0, 0.125, historical, fractional, std::nextafter(fractional, 0.0),
      std::nextafter(fractional, std::numeric_limits<double>::infinity()), 9007199254740991.0}) {
    const auto wire = deadlineJson(deadline);
    const auto parsed = number(wire, "expiresAtMonotonicMs");
    KJ_REQUIRE(std::bit_cast<uint64_t>(parsed) == std::bit_cast<uint64_t>(deadline), wire.c_str());
    KJ_REQUIRE(wire == deadlineJson(parsed), "forwarded deadline changed decimal text", wire.c_str());
  }
}
void leases() {
  const auto deadline = 1000.125;
  KJ_REQUIRE(presentsLease(deadline, deadline, 0));
  KJ_REQUIRE(!presentsLease(std::nextafter(deadline, 0.0), deadline, 0));
  KJ_REQUIRE(remainingLeaseMs(deadline, 999.875) == 0.25);
  KJ_REQUIRE(remainingLeaseMs(deadline, deadline) == 0);
  KJ_REQUIRE(remainingLeaseMs(deadline, 1000.375) == 0);
  // A held WebSocket lease retains the presented value when its real deadline changes.
  KJ_REQUIRE(presentsLease(deadline, 2000.125, deadline));
  KJ_REQUIRE(!presentsLease(2000.125, 2000.125, deadline));
}
void bindingParent() {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  for (unsigned mode: {0u, 1u, 2u, 3u, 4u}) {
    InvocationLeases leases(timer);
    auto connection = std::make_shared<RequestLease>(timer);
    InvocationLeaseState parent{"tree", {4, 2}, 1, 100,
        std::make_shared<const VersionPins>(), "ingress"};
    parent.requestLease = connection;
    const auto generation = leases.add("parent", std::move(parent));
    leases.holdBudget("parent", generation);
    auto gate = kj::newPromiseAndFulfiller<void>();
    // Pause the arrival before CONTROL's authoritative lookup. Closing the
    // request may leave its budget record alive until the child returns it.
    auto arrival = gate.promise.then([&] {
      return validBindingParent(leases.find("parent"), mode == 3 ? "other-tree" : "tree",
          mode == 4 ? 101 : 100, 0);
    });
    KJ_REQUIRE(!arrival.poll(waitScope));
    if (mode == 1) connection->close();
    if (mode == 2) leases.discard("parent", generation);
    gate.fulfiller->fulfill();
    KJ_REQUIRE(arrival.wait(waitScope) == (mode == 0),
        "ended or mismatched parent must not authorize a held Binding arrival", mode);
    if (mode == 1) {
      KJ_REQUIRE(leases.find("parent") != nullptr && leases.find("parent")->budgetHeld &&
          leases.find("parent")->budget.remaining == 4,
          "retained accounting must neither reopen authority nor debit a refused child");
      KJ_REQUIRE(leases.releaseBudget("parent", generation, 0) && !leases.find("parent"));
    }
  }
}

void treeLease() {
  struct Parent { double expiresAtMonotonicMs; std::string ingressServerId; };
  const Parent root{116947232.28310399, "first-ingress"};
  const auto child = inheritLease(root);
  const Parent forwarded{child.deadline, child.ingressServerId};
  const auto grandchild = inheritLease(forwarded);
  KJ_REQUIRE(std::bit_cast<uint64_t>(root.expiresAtMonotonicMs) == std::bit_cast<uint64_t>(grandchild.deadline));
  KJ_REQUIRE(grandchild.ingressServerId == "first-ingress");
}

void budget() {
  InvocationBudget root(DEFAULT_SUBREQUEST_LIMIT, DEFAULT_D1_QUERY_LIMIT);
  for (unsigned call = 0; call < 100; ++call) {
    KJ_REQUIRE(root.debit(false) == BudgetDebit::charged);
  }
  InvocationBudget child(2, DEFAULT_D1_QUERY_LIMIT);
  KJ_REQUIRE(child.debit(false) == BudgetDebit::charged);
  KJ_REQUIRE(child.debit(false) == BudgetDebit::charged);
  KJ_REQUIRE(child.debit(false) == BudgetDebit::subrequestsExhausted);
  KJ_REQUIRE(child.remaining == 0 && child.d1Remaining == 1'000);
  KJ_REQUIRE(root.remaining == 9'900 && root.d1Remaining == 1'000);

  InvocationBudget wide(MAX_SUBREQUEST_LIMIT, DEFAULT_D1_QUERY_LIMIT);
  KJ_REQUIRE(wide.subrequestLimit == 10'000'000);
  KJ_REQUIRE(wide.debit(false) == BudgetDebit::charged && wide.remaining == 9'999'999);

  InvocationBudget database(3, 1);
  KJ_REQUIRE(database.debit(true) == BudgetDebit::charged);
  KJ_REQUIRE(database.remaining == 2 && database.d1Remaining == 0);
  KJ_REQUIRE(database.debit(true) == BudgetDebit::d1Exhausted && database.remaining == 2);
  KJ_REQUIRE(child.debit(true) == BudgetDebit::subrequestsExhausted && child.d1Remaining == 1'000);

  InvocationBudget socket(2, 50);
  KJ_REQUIRE(socket.debit(true) == BudgetDebit::charged);
  KJ_REQUIRE(socket.debit(false) == BudgetDebit::charged);
  socket.refill();
  KJ_REQUIRE(socket.remaining == 2 && socket.d1Remaining == 50);
}
void identity() {
  KJ_REQUIRE(invocationName("n1", "epoch-9", "-tree-", 12) == "n1.epoch-9-tree-12");
  KJ_REQUIRE(invocationName("n1", "epoch-9", "-invocation-", 12) == "n1.epoch-9-invocation-12");
  KJ_REQUIRE(invocationName("n1", "epoch-9", "-tree-", 13) != invocationName("n1", "epoch-9", "-tree-", 12));
  KJ_REQUIRE(invocationName("n2", "epoch-9", "-tree-", 12) != invocationName("n1", "epoch-9", "-tree-", 12));
}
void cpuCulpritCurrentBehavior() {
  const auto matches = [](bool live, uint32_t pid, uint32_t limit, uint64_t used,
      const char* worker, const char* version, const char* event = "culprit") {
    return cpuCulpritMatches(event, pid, 11, limit, 100, used, live, worker, "tenant/worker", version, "v1");
  };
  KJ_REQUIRE(matches(true, 11, 100, 100000000, "tenant/worker", "v1"));
  KJ_REQUIRE(!matches(false, 11, 100, 100000000, "tenant/worker", "v1"), "completed call is not attributed by current CPU behavior");
  KJ_REQUIRE(!matches(true, 11, 100, 100000000, "tenant/other", "v1"));
  KJ_REQUIRE(!matches(true, 11, 100, 100000000, "tenant/worker", "v2"));
  KJ_REQUIRE(!matches(true, 12, 100, 100000000, "tenant/worker", "v1"));
  KJ_REQUIRE(!matches(true, 11, 101, 101000000, "tenant/worker", "v1"));
  KJ_REQUIRE(!matches(true, 11, 100, 99999999, "tenant/worker", "v1"));
  KJ_REQUIRE(!matches(true, 11, 100, 100000000, "tenant/worker", "v1", "memory-culprit"));
}
void memoryCulprit() {
  struct Call { std::string invocationId, workerId, versionId; bool dispatched; };
  Call active{"in-flight", "tenant/worker", "v1", true};
  Call queued{"queued", "tenant/worker", "v1", false};
  std::map<std::string, const Call*> live{{active.invocationId, &active}, {queued.invocationId, &queued}};
  std::vector<Call> recent{{"completed", "tenant/worker", "v1", true}};
  KJ_REQUIRE(crashCulpritDispatch(live, recent, "in-flight", "tenant/worker", "v1"));
  KJ_REQUIRE(crashCulpritDispatch(live, recent, "completed", "tenant/worker", "v1"));
  KJ_REQUIRE(!crashCulpritDispatch(live, recent, "completed", "tenant/worker", "v2"));
  KJ_REQUIRE(!crashCulpritDispatch(live, recent, "completed", "tenant/other", "v1"));
  KJ_REQUIRE(!crashCulpritDispatch(live, recent, "not-dispatched", "tenant/worker", "v1"));
  KJ_REQUIRE(!crashCulpritDispatch(live, recent, "queued", "tenant/worker", "v1"));
  // The production decoder reads the field the native server writes.
  capnp::MallocMessageBuilder message;
  auto report = message.initRoot<v1::rpc::CpuReport>();
  capnp::JsonCodec().decode(kj::StringPtr("{\"event\":\"memory-culprit\",\"pid\":7,\"workerId\":\"tenant/worker\","
      "\"versionId\":\"v1\",\"invocationId\":\"in-flight\",\"isolate\":\"i\",\"memoryLimitMiB\":128,"
      "\"oomIsolateHeapReported\":true,\"oomIsolateHeapBytes\":110592}"), report);
  KJ_REQUIRE(report.getOomIsolateHeapReported() && report.getOomIsolateHeapBytes() == 110592 &&
      !memoryCulpritOwnsOom(report.asReader(), false));
  const auto limitBytes = uint64_t(128) << 20;
  report.setOomIsolateHeapBytes(limitBytes);
  KJ_REQUIRE(!memoryCulpritOwnsOom(report.asReader(), false), "last allocator in a shared cage, even at its limit");
  report.setOomIsolateLocal(true);
  KJ_REQUIRE(memoryCulpritOwnsOom(report.asReader(), false));
  report.setOomIsolateHeapBytes(limitBytes - 1);
  KJ_REQUIRE(!memoryCulpritOwnsOom(report.asReader(), false));
  report.setOomIsolateHeapBytes(limitBytes);
  report.setOomIsolateHeapReported(false);
  KJ_REQUIRE(!memoryCulpritOwnsOom(report.asReader(), false));
  capnp::MallocMessageBuilder stock;
  auto old = stock.initRoot<v1::rpc::CpuReport>();
  capnp::JsonCodec().decode(kj::StringPtr("{\"event\":\"memory-culprit\",\"pid\":7,\"memoryLimitMiB\":128}"), old);
  KJ_REQUIRE(!old.getOomIsolateHeapReported() && !memoryCulpritOwnsOom(old.asReader(), false));
  KJ_REQUIRE(memoryCulpritOwnsOom(old.asReader(), true), "legacy durable OOM evidence");
  report.setOomIsolateLocal(false);
  report.setOomIsolateHeapReported(true);
  KJ_REQUIRE(memoryCulpritOwnsOom(report.asReader(), true), "threaded durable heap evidence");
  report.setOomIsolateHeapBytes(limitBytes - 1);
  KJ_REQUIRE(!memoryCulpritOwnsOom(report.asReader(), true));
}
void package() {
  TempDir path;
  const std::string bytes = "export default {}";
  const auto hash = objectSha256(bytes);
  const auto manifest = packageJson(CodePackage{{"main.js", "esm", hash, bytes.size()},
      {"second.js", "esm", hash, bytes.size()}});
  const auto manifestHash = objectSha256(manifest);
  write(path / "manifest.json", manifest);
  write(path / "main.js", bytes);
  write(path / "second.js", bytes);
  const auto objects = packageObjects(path / "manifest.json", manifestHash, "main.js");
  KJ_REQUIRE(objects.size() == 2 && objects.at("modules/" + hash) == bytes &&
      objects.at("packages/" + manifestHash) == manifest);
  // Same byte count, different digest, while the other filename still has the right bytes.
  write(path / "second.js", std::string(bytes.size(), '!'));
  bool rejected = false;
  try { packageObjects(path / "manifest.json", manifestHash, "main.js"); }
  catch (const kj::Exception& error) {
    KJ_REQUIRE(std::string_view(error.getDescription().cStr()).find("hash mismatch") != std::string_view::npos,
        error.getDescription());
    rejected = true;
  }
  KJ_REQUIRE(rejected, "bad bytes entered the package object map");
}
void moduleTypes() {
  CodePackage modules;
  for (auto type : {"esm", "cjs", "text", "data", "json", "wasm"})
    modules.push_back({type, type, objectSha256(""), 0});
  auto decoded = readCodePackage(packageJson(modules));
  KJ_REQUIRE(decoded.size() == modules.size());
  for (const auto& module : decoded) KJ_REQUIRE(module.name == module.type);
  modules[0].type = "unsupported";
  bool rejected = false;
  try { readCodePackage(packageJson(modules)); }
  catch (const kj::Exception&) { rejected = true; }
  KJ_REQUIRE(rejected);
}
void cache() {
  TempDir path;
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  ObjectStoreConfig settings;
  settings.backend = "directory";
  settings.directory = (path / "store").string();
  ObjectStore storage(settings, io.provider->getNetwork(), timer);
  BundleCacheConfig config;
  config.directory = path / "cache";
  BundleCacheStats stats;
  BundleCache cache(storage, config, timer, stats);
  const auto first = objectSha256("first"), second = objectSha256("second");
  storage.put(state::key(state::CodeKey{"app", state::CodeKey::MODULE, first}), "first").wait(io.waitScope);
  storage.put(state::key(state::CodeKey{"app", state::CodeKey::MODULE, second}), "second").wait(io.waitScope);
  auto a = cache.read({"app", first, 5}, false, 1000);
  auto again = cache.read({"app", first, 5}, false, 1000);
  auto b = cache.read({"app", second, 6}, false, 1000);
  KJ_REQUIRE(a.wait(io.waitScope).bytes == "first");
  KJ_REQUIRE(again.wait(io.waitScope).bytes == "first");
  KJ_REQUIRE(b.wait(io.waitScope).bytes == "second");
  KJ_REQUIRE(stats.fetchStarted == 2 && stats.singleFlightMerged == 1);
  KJ_REQUIRE(cache.read({"other", first, 5}, false, 1000).wait(io.waitScope).reason == "object not found",
      "a matching digest in another tenant cannot satisfy a cache miss");
  KJ_REQUIRE(cache.read({"app", first, 5}, false, 1000).wait(io.waitScope).bytes == "first" && stats.fetchStarted == 3,
      "a file on the disk was fetched again");
  // A file that was cut or lost on the disk costs a fetch, not the answer.
  const auto onDisk = [&](const std::string& hash) { return config.directory / ("app." + hash); };
  for (auto cut : {"fir", "first and more"}) {
    const auto before = stats.fetchStarted.load();
    write(onDisk(first), cut);
    KJ_REQUIRE(cache.read({"app", first, 5}, false, 1000).wait(io.waitScope).bytes == "first" && stats.fetchStarted == before + 1);
  }
  std::filesystem::remove(onDisk(first));
  KJ_REQUIRE(cache.read({"app", first, 5}, false, 1000).wait(io.waitScope).bytes == "first" && stats.fetchStarted == 6);
  // Code is checked at every read, a static file only when it arrives.
  write(onDisk(first), "firsT");
  KJ_REQUIRE(cache.read({"app", first, 5}, false, 1000).wait(io.waitScope).bytes == "firsT" && stats.fetchStarted == 6);
  KJ_REQUIRE(cache.read({"app", first, 5}, true, 1000).wait(io.waitScope).bytes == "first" && stats.fetchStarted == 7);

  // The next process finds the same files, and what is not its own stays.
  write(config.directory / "note.txt", "mine");
  std::filesystem::remove_all(settings.directory);
  BundleCacheStats restarted;
  BundleCache next(storage, config, timer, restarted);
  KJ_REQUIRE(next.read({"app", first, 5}, true, 1000).wait(io.waitScope).bytes == "first" &&
      next.ensure({"app", second, 6}, 1000).wait(io.waitScope).empty() && restarted.fetchStarted == 0);
  KJ_REQUIRE(!next.ensure({"app", objectSha256("third"), 5}, 1000).wait(io.waitScope).empty());
  KJ_REQUIRE(std::filesystem::exists(config.directory / "note.txt"));
}
class BundleStoreFault final: public kj::HttpService {
public:
  enum class Mode { MISSING, CORRUPT, CUT, SLOW, SLOW_FAILURE, GOOD };
  explicit BundleStoreFault(const kj::HttpHeaderTable& table): table(table) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    KJ_REQUIRE(method == kj::HttpMethod::GET);
    ++requests;
    kj::HttpHeaders headers(table);
    if (mode == Mode::MISSING) {
      response.send(404, "Not Found", headers, uint64_t(0));
      co_return;
    }
    if (mode == Mode::SLOW_FAILURE) {
      if (requests == 1) {
        waiting.fulfiller->fulfill();
        co_await kj::mv(release.promise);
      }
      response.send(503, "Service Unavailable", headers, uint64_t(0));
      co_return;
    }
    auto body = response.send(200, "OK", headers, uint64_t(4));
    if (mode == Mode::CUT) {
      co_await body->write(kj::arrayPtr("g", 1).asBytes());
      ++cuts;
      KJ_FAIL_REQUIRE("test store intentionally terminated a partial response");
    }
    if (mode == Mode::SLOW) {
      waiting.fulfiller->fulfill();
      co_await kj::mv(release.promise);
    }
    co_await body->write(kj::arrayPtr(mode == Mode::CORRUPT ? "evil" : "good", 4).asBytes());
  }
  kj::PromiseFulfillerPair<void> waiting = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> release = kj::newPromiseAndFulfiller<void>();
  Mode mode = Mode::MISSING;
  unsigned requests = 0;
  unsigned cuts = 0;
private:
  const kj::HttpHeaderTable& table;
};

void cacheFaults(bool slow) {
  TempDir path;
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto& network = io.provider->getNetwork();
  auto listener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  kj::HttpHeaderTable table;
  BundleStoreFault service(table);
  kj::HttpServer server(timer, table, service);
  auto http = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  ObjectStoreConfig config;
  config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
  config.accessKey = "test-only";
  config.secretKey = "test-only";
  ObjectStore storage(config, network, timer);
  BundleCacheConfig settings;
  settings.directory = path / "cache";
  kj::TimerImpl clock(timer.now());
  BundleCacheStats stats;
  BundleCache cache(storage, settings, slow ? static_cast<kj::Timer&>(clock) : timer, stats);
  const auto key = objectSha256("good");
  const auto expectEmpty = [&] {
    KJ_REQUIRE(!std::filesystem::exists(settings.directory), "unverified bytes reached disk cache");
  };
  using Mode = BundleStoreFault::Mode;
  if (slow) {
    service.mode = Mode::SLOW;
    auto request = cache.read({"app", key, 4}, false, 20).eagerlyEvaluate(nullptr);
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(service.waiting.promise)).wait(io.waitScope);
    clock.advanceTo(clock.now() + 19 * kj::MILLISECONDS);
    KJ_REQUIRE(!request.poll(io.waitScope), "the caller is still waiting before its deadline");
    clock.advanceTo(clock.now() + 1 * kj::MILLISECONDS);
    KJ_REQUIRE(request.poll(io.waitScope), "the caller must stop waiting at its deadline");
    auto timedOut = request.wait(io.waitScope);
    KJ_REQUIRE(timedOut.bytes.empty() && timedOut.reason == "fetch timed out (call deadline)");
    expectEmpty();
    auto joined = cache.read({"app", key, 4}, false, 100).eagerlyEvaluate(nullptr);
    service.release.fulfiller->fulfill();
    KJ_REQUIRE(timer.timeoutAfter(2 * kj::SECONDS, kj::mv(joined)).wait(io.waitScope).bytes == "good");
    KJ_REQUIRE(service.requests == 1 && stats.singleFlightMerged == 1);
  } else {
    auto unavailable = [&](Mode mode, const char* reason) {
      service.mode = mode;
      auto result = cache.read({"app", key, 4}, false, 2000).wait(io.waitScope);
      KJ_REQUIRE(result.bytes.empty() && result.reason == reason, result.reason.c_str());
      expectEmpty();
    };
    unavailable(Mode::MISSING, "object not found");
    // A bare 404 does not prove NoSuchKey. Keep its status for the trial diagnostic.
    auto missing = kj::runCatchingExceptions([&] {
      cache.metadata({"app", state::CodeKey::DEFINITION, key}, 2000).wait(io.waitScope);
    });
    KJ_IF_SOME(error, missing) {
      KJ_REQUIRE(isStorageFailure(error) && describeObjectCreateFailure(error).status == 404);
    } else {
      KJ_FAIL_REQUIRE("unclassified metadata 404 must fail the read");
    }
    unavailable(Mode::CORRUPT, "content hash mismatch");
    unavailable(Mode::CUT, "fetch failed");
    KJ_REQUIRE(service.cuts > 0, "the fake store must cut a response after writing part of its body");
    service.mode = Mode::GOOD;
    KJ_REQUIRE(cache.read({"app", key, 4}, false, 2000).wait(io.waitScope).bytes == "good");
  }
  KJ_REQUIRE(stats.fetchSucceeded == 1);
}

AssetIndex fixtureAssets(std::initializer_list<const char*> paths) {
  AssetIndex index;
  for (const auto* path : paths) index.byPath.emplace(path, CodeAsset{path, {}, "text/html", 0});
  return index;
}

void assetRouteTarget() {
  using Route = AssetRoute;
  const auto index = fixtureAssets({"/hello world.txt"});
  VersionDefinition version;
  auto route = routeAsset(version, index, "/missing", false);
  KJ_REQUIRE(route.target == Route::Target::ASSETS && route.reason == Route::Reason::NO_CODE);
  version.mainModule = "index.js";
  route = routeAsset(version, index, "/dot/../hello%20world.txt", false);
  KJ_REQUIRE(route.target == Route::Target::ASSETS && route.reason == Route::Reason::INTENT);
  route = routeAsset(version, index, "/missing", false);
  KJ_REQUIRE(route.target == Route::Target::WORKER && route.reason == Route::Reason::MISS);
}

void assetRouteWorkerFirst() {
  using Route = AssetRoute;
  const auto index = fixtureAssets({"/api/asset.txt", "/api/public/file.txt"});
  VersionDefinition version;
  version.mainModule = "index.js";
  version.assetsRunWorkerFirst = true;
  auto route = routeAsset(version, index, "/api/asset.txt", false);
  KJ_REQUIRE(route.target == Route::Target::WORKER && route.reason == Route::Reason::RUN_WORKER_FIRST);
  version.assetsRunWorkerFirst = false;
  version.assetsRunWorkerFirstRules = {"/api/*", "!/api/public/*", "/encoded%20path"};
  route = routeAsset(version, index, "/api/asset.txt", false);
  KJ_REQUIRE(route.target == Route::Target::WORKER && route.reason == Route::Reason::RULE);
  route = routeAsset(version, index, "/api/public/file.txt", false);
  KJ_REQUIRE(route.target == Route::Target::ASSETS && route.reason == Route::Reason::EXCLUDED);
  route = routeAsset(version, index, "/encoded%20path", false);
  KJ_REQUIRE(route.target == Route::Target::WORKER && route.reason == Route::Reason::RULE);
}

void assetRouteNavigation() {
  using Route = AssetRoute;
  const auto index = fixtureAssets({"/index.html"});
  VersionDefinition version;
  version.mainModule = "index.js";
  version.compatibilityDate = "2025-04-01";
  version.assetsNotFoundHandling = "single-page-application";
  auto route = routeAsset(version, index, "/missing", false);
  KJ_REQUIRE(route.target == Route::Target::WORKER && route.reason == Route::Reason::MISS);
  route = routeAsset(version, index, "/missing", true);
  KJ_REQUIRE(route.target == Route::Target::ASSETS && route.reason == Route::Reason::NAVIGATION);
  version.compatibilityFlags = {"assets_navigation_has_no_effect"};
  KJ_REQUIRE(routeAsset(version, index, "/missing", true).target == Route::Target::WORKER);
  version.compatibilityDate = "2025-03-31";
  version.compatibilityFlags = {};
  KJ_REQUIRE(routeAsset(version, index, "/missing", true).target == Route::Target::WORKER);
  version.compatibilityFlags = {"assets_navigation_prefers_asset_serving"};
  KJ_REQUIRE(routeAsset(version, index, "/missing", true).reason == Route::Reason::NAVIGATION);
  version.assetsRunWorkerFirstRules = {"/api/*"};
  route = routeAsset(version, index, "/missing", false);
  KJ_REQUIRE(route.target == Route::Target::ASSETS && route.reason == Route::Reason::INTENT);
}

void assetResolveHtml() {
  const auto index = fixtureAssets({"/index.html", "/guide/index.html", "/info.html", "/both", "/both.html"});
  const auto expect = [&](const std::string& request, const std::string& asset) {
    const auto intent = resolveAsset(index, request, "none");
    KJ_REQUIRE(intent.asset == index.find(asset) && intent.asset != nullptr && intent.status == 200 && !intent.fallback,
        request.c_str(), asset.c_str());
  };
  expect("/", "/index.html");
  expect("/guide", "/guide/index.html");
  expect("/guide/", "/guide/index.html");
  expect("/guide/index", "/guide/index.html");
  expect("/info", "/info.html");
  expect("/info/", "/info.html");
  expect("/both", "/both");
}

void assetResolveNotFound() {
  const auto index = fixtureAssets({"/index.html", "/404.html", "/guide/404.html"});
  const auto miss = resolveAsset(index, "/guide/missing", "none");
  KJ_REQUIRE(miss.asset == nullptr && !miss.fallback);
  const auto local = resolveAsset(index, "/guide/subdirectory/missing", "404-page");
  KJ_REQUIRE(local.asset == index.find("/guide/404.html") && local.status == 404 && local.fallback);
  const auto root = resolveAsset(index, "/other/missing", "404-page");
  KJ_REQUIRE(root.asset == index.find("/404.html") && root.status == 404 && root.fallback);
  const auto spa = resolveAsset(index, "/guide/missing", "single-page-application");
  KJ_REQUIRE(spa.asset == index.find("/index.html") && spa.status == 200 && spa.fallback);
}

void assetPackageOwner(bool invalidStartup = false) {
  auto io = kj::setupAsyncIo();
  const std::string bytes = "verified asset";
  auto file = state::module("default", bytes);
  const auto hash = file.key.hash;
  PackageContents contents{{}, {{"/asset.txt", hash, "text/plain", bytes.size()}}, bytes.size()};
  if (invalidStartup) {
    constexpr auto setting = "COWORKERD_ASSET_MAX_FILE_BYTES";
    const auto* current = getenv(setting);
    const auto saved = current == nullptr ? std::nullopt : std::optional<std::string>(current);
    KJ_REQUIRE(setenv(setting, "invalid", 1) == 0);
    KJ_DEFER(if (saved) setenv(setting, saved->c_str(), 1); else unsetenv(setting));
    auto failure = kj::runCatchingExceptions([&] { state::package("default", contents); });
    KJ_IF_SOME(error, failure) {
      KJ_REQUIRE(error.getDescription().contains(setting), error);
      return;
    }
    KJ_FAIL_REQUIRE("invalid package limits must refuse new packages");
  }
  const auto directory = state::package("default", contents);
  const auto package = directory.key.hash;
  TempDir path;
  DesiredStateConfig config;
  config.objectStore.backend = "directory";
  config.objectStore.directory = (path / "store").string();
  config.cache.directory = path / "cache";
  ObjectStore(config.objectStore, io.provider->getNetwork(), io.provider->getTimer())
      .put(state::key(file.key), file.bytes).wait(io.waitScope);
  catalog::FileCache files(config);
  AssetStats stats;
  BindingAssetHandoff handoff;
  VersionDefinition version;
  version.versionId = "v1";
  version.workerId = "default/assets";
  version.contentHash = package;
  auto desired = std::make_unique<catalog::PackageAssets>(catalog::decodeDirectory(directory), &files, version);
  const auto deadline = monotonicTimeMs() + 5000;
  using Read = std::pair<AssetIndexRead, AssetRead>;
  std::barrier start(3);
  std::array<std::future<Read>, 2> results;
  std::array<std::jthread, 2> readers;
  for (size_t i = 0; i < readers.size(); ++i) {
    std::promise<Read> completion;
    results[i] = completion.get_future();
    readers[i] = std::jthread([&, i, result = std::move(completion)]() mutable {
      start.arrive_and_wait();
      try {
        auto caller = kj::setupAsyncIo();
        auto selectedHash = package;
        if (i == 0) {
          // This caller uses the selection published by another thread. The
          // pinned definition remains owned after the handoff is consumed.
          std::optional<BindingAssetSelection> selected;
          while (!(selected = handoff.take())) {
            KJ_REQUIRE(monotonicTimeMs() < deadline, "asset Binding selection was not handed off");
            caller.provider->getTimer().afterDelay(1 * kj::MILLISECONDS).wait(caller.waitScope);
          }
          KJ_REQUIRE(selected->assetsOnly && selected->deadline == deadline && selected->version->versionId == "v1");
          selectedHash = selected->version->contentHash;
        }
        auto index = desired->readAssetIndex(std::move(selectedHash), deadline).wait(caller.waitScope);
        auto body = desired->readAssetBytes(hash, deadline).wait(caller.waitScope);
        auto& counters = stats.counters("default/assets", AssetStats::Source::INGRESS);
        ++counters.requests;
        counters.bytes += body.bytes.size();
        result.set_value({std::move(index), std::move(body)});
      } catch (...) {
        result.set_exception(std::current_exception());
      }
    });
  }
  start.arrive_and_wait();
  handoff.publish({std::make_shared<const VersionDefinition>(std::move(version)), deadline, true});
  const auto first = results[0].get();
  const auto second = results[1].get();
  KJ_REQUIRE(!handoff.take(), "the asset Binding selection is consumed once");
  KJ_REQUIRE(first.first.index != nullptr && first.first.index == second.first.index,
      "the node publishes one immutable asset index to concurrent readers");
  KJ_REQUIRE(first.first.index->find("/asset.txt") && first.second.bytes == bytes && second.second.bytes == bytes);
  auto& counters = stats.counters("default/assets", AssetStats::Source::INGRESS);
  KJ_REQUIRE(counters.requests == 2 && counters.bytes == 2 * bytes.size());
  const auto missing = desired->readAssetIndex(std::string(64, 'f'), monotonicTimeMs() + 5000).wait(io.waitScope);
  KJ_REQUIRE(!missing.index && missing.reason == "unselected package");
}

void assetPackageOwnerExit() {
  auto io = kj::setupAsyncIo();
  PackageIo<int> owner([](kj::AsyncIoProvider&) { return 0; });
  auto watch = owner.watch();
  owner.update([](int&) { KJ_FAIL_REQUIRE("fixture unexpected owner failure"); });
  auto failure = kj::runCatchingExceptions([&] {
    io.provider->getTimer().timeoutAfter(2 * kj::SECONDS, kj::mv(watch)).wait(io.waitScope);
  });
  KJ_IF_SOME(error, failure) {
    KJ_REQUIRE(error.getDescription().contains("fixture unexpected owner failure"), error);
    return;
  }
  KJ_FAIL_REQUIRE("an unexpected package owner failure must fail the node's watch");
}

void assetPackageCapacity() {
  auto io = kj::setupAsyncIo();
  std::latch release(1);
  PackageIo<int> owner([](kj::AsyncIoProvider&) { return 0; });
  auto& timer = io.provider->getTimer();
  auto code = [] { return reasons::detail(reasons::CODE_UNAVAILABLE, decltype(owner)::CAPACITY_REASON); };
  auto asset = [] {
    return AssetRead{{}, reasons::detail(reasons::ASSETS_UNAVAILABLE, decltype(owner)::CAPACITY_REASON)};
  };
  auto active = owner.request<std::string>(PackageRequest::CODE,
      [](int&) { return kj::Promise<std::string>(kj::NEVER_DONE); }, code);
  auto blocked = kj::newPromiseAndCrossThreadFulfiller<void>();
  owner.update([&release, ready = kj::mv(blocked.fulfiller)](int&) {
    ready->fulfill();
    release.wait();
  });
  bool released = false;
  KJ_DEFER(if (!released) release.count_down());
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(blocked.promise)).wait(io.waitScope);
  active = kj::NEVER_DONE;  // Owner already started it.
  for (size_t i = 0; i < decltype(owner)::MAX_PENDING_FOR_ASSETS; ++i) {
    auto queued = owner.request<AssetRead>(PackageRequest::ASSET, [](int&) { return AssetRead{}; }, asset);
    KJ_REQUIRE(!queued.poll(io.waitScope), "assets can fill all 48 independent asset slots", i);
    // Dropping the caller does not yet remove the entry from the stalled owner.
  }
  auto refusedAsset = owner.request<AssetRead>(PackageRequest::ASSET, [](int&) { return AssetRead{}; }, asset);
  KJ_REQUIRE(refusedAsset.poll(io.waitScope), "at 48 pending asset requests an asset must be refused");
  KJ_REQUIRE(refusedAsset.wait(io.waitScope).reason == asset().reason);
  auto queuedCode = owner.request<std::string>(PackageRequest::CODE, [](int&) { return std::string(); }, code);
  KJ_REQUIRE(!queuedCode.poll(io.waitScope), "full asset slots must not refuse code requests");

  auto flushed = kj::newPromiseAndCrossThreadFulfiller<void>();
  owner.update([done = kj::mv(flushed.fulfiller)](int&) { done->fulfill(); });
  released = true;
  release.count_down();
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(flushed.promise)).wait(io.waitScope);
  auto recoveredAsset = owner.request<AssetRead>(PackageRequest::ASSET, [](int&) { return AssetRead{"ok", {}}; }, asset);
  KJ_REQUIRE(timer.timeoutAfter(2 * kj::SECONDS, kj::mv(recoveredAsset)).wait(io.waitScope).bytes == "ok",
      "discarding canceled mailbox entries returns asset slots");
  auto recovered = owner.request<std::string>(PackageRequest::CODE, [](int&) { return std::string("recovered"); }, code);
  KJ_REQUIRE(timer.timeoutAfter(2 * kj::SECONDS, kj::mv(recovered)).wait(io.waitScope) == "recovered",
      "discarding canceled mailbox entries returns code slots");
}

void assetPackageCodeCapacity() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  {
    std::latch release(1);
    PackageIo<int> owner([](kj::AsyncIoProvider&) { return 0; });
    auto code = [] { return reasons::detail(reasons::CODE_UNAVAILABLE, decltype(owner)::CAPACITY_REASON); };
    auto asset = [] {
      return AssetRead{{}, reasons::detail(reasons::ASSETS_UNAVAILABLE, decltype(owner)::CAPACITY_REASON)};
    };
    auto blocked = kj::newPromiseAndCrossThreadFulfiller<void>();
    owner.update([&release, ready = kj::mv(blocked.fulfiller)](int&) {
      ready->fulfill();
      release.wait();
    });
    bool released = false;
    KJ_DEFER(if (!released) release.count_down());
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(blocked.promise)).wait(io.waitScope);

    // Admit well over 64 (and over 256) concurrent code requests while the owner is held.
    constexpr size_t CODE_BURST = 300;
    std::vector<kj::Promise<std::string>> pendingCode;
    pendingCode.reserve(CODE_BURST + 1);
    for (size_t i = 0; i < CODE_BURST; ++i) {
      auto queued = owner.request<std::string>(
          PackageRequest::CODE, [i](int&) { return "code-" + std::to_string(i); }, code);
      KJ_REQUIRE(!queued.poll(io.waitScope), "code burst must wait rather than refuse at 64", i);
      pendingCode.push_back(kj::mv(queued));
    }

    // Assets keep their own independent 48-entry bound even while 300 code requests wait.
    std::vector<kj::Promise<AssetRead>> pendingAssets;
    pendingAssets.reserve(decltype(owner)::MAX_PENDING_FOR_ASSETS);
    for (size_t i = 0; i < decltype(owner)::MAX_PENDING_FOR_ASSETS; ++i) {
      auto queued = owner.request<AssetRead>(
          PackageRequest::ASSET, [i](int&) { return AssetRead{"asset-" + std::to_string(i), {}}; }, asset);
      KJ_REQUIRE(!queued.poll(io.waitScope), "code burst must not consume asset slots", i);
      pendingAssets.push_back(kj::mv(queued));
    }
    auto refusedAsset = owner.request<AssetRead>(PackageRequest::ASSET, [](int&) { return AssetRead{}; }, asset);
    KJ_REQUIRE(refusedAsset.poll(io.waitScope), "assets must still stop at their own 48-entry bound");
    KJ_REQUIRE(refusedAsset.wait(io.waitScope).reason == asset().reason);

    // Code is still admitted while assets are at capacity.
    auto extraCode = owner.request<std::string>(
        PackageRequest::CODE, [](int&) { return "code-" + std::to_string(CODE_BURST); }, code);
    KJ_REQUIRE(!extraCode.poll(io.waitScope), "full asset slots must still admit code requests");
    pendingCode.push_back(kj::mv(extraCode));

    released = true;
    release.count_down();
    for (size_t i = 0; i < pendingCode.size(); ++i) {
      auto value = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(pendingCode[i])).wait(io.waitScope);
      KJ_REQUIRE(value == "code-" + std::to_string(i), "every admitted code request must complete", i, value.c_str());
    }
    for (size_t i = 0; i < pendingAssets.size(); ++i) {
      auto value = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(pendingAssets[i])).wait(io.waitScope);
      KJ_REQUIRE(value.bytes == "asset-" + std::to_string(i) && value.reason.empty(),
          "every admitted asset request must complete", i, value.bytes.c_str(), value.reason.c_str());
    }
  }

  // Verify the code fuse refuses once reached without affecting assets, and recovers all slots when drained.
  {
    constexpr size_t CODE_FUSE = 80;
    std::latch release(1);
    std::latch releaseRefill(1);
    PackageIo<int> owner([](kj::AsyncIoProvider&) { return 0; },
        PackageIo<int>::MAX_PENDING_FOR_ASSETS, CODE_FUSE);
    auto code = [] { return reasons::detail(reasons::CODE_UNAVAILABLE, decltype(owner)::CAPACITY_REASON); };
    auto asset = [] {
      return AssetRead{{}, reasons::detail(reasons::ASSETS_UNAVAILABLE, decltype(owner)::CAPACITY_REASON)};
    };
    auto blocked = kj::newPromiseAndCrossThreadFulfiller<void>();
    owner.update([&release, ready = kj::mv(blocked.fulfiller)](int&) {
      ready->fulfill();
      release.wait();
    });
    bool released = false;
    bool refillReleased = false;
    KJ_DEFER(if (!released) release.count_down());
    KJ_DEFER(if (!refillReleased) releaseRefill.count_down());
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(blocked.promise)).wait(io.waitScope);

    for (size_t i = 0; i < CODE_FUSE; ++i) {
      auto queued = owner.request<std::string>(PackageRequest::CODE, [](int&) { return std::string(); }, code);
      KJ_REQUIRE(!queued.poll(io.waitScope), "code requests fill up to the code fuse", i);
    }
    auto refusedCode = owner.request<std::string>(PackageRequest::CODE, [](int&) { return std::string(); }, code);
    KJ_REQUIRE(refusedCode.poll(io.waitScope), "at the code fuse further code requests are refused");
    KJ_REQUIRE(refusedCode.wait(io.waitScope) == code());

    auto admittedAsset = owner.request<AssetRead>(
        PackageRequest::ASSET, [](int&) { return AssetRead{"asset-ok", {}}; }, asset);
    KJ_REQUIRE(!admittedAsset.poll(io.waitScope), "reaching the code fuse must not refuse asset requests");

    auto flushed = kj::newPromiseAndCrossThreadFulfiller<void>();
    owner.update([done = kj::mv(flushed.fulfiller)](int&) { done->fulfill(); });
    released = true;
    release.count_down();
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(flushed.promise)).wait(io.waitScope);
    KJ_REQUIRE(timer.timeoutAfter(2 * kj::SECONDS, kj::mv(admittedAsset)).wait(io.waitScope).bytes == "asset-ok");

    // Hold the owner again and refill all 80 slots to prove every drained entry returned its count.
    auto blockedRefill = kj::newPromiseAndCrossThreadFulfiller<void>();
    owner.update([&releaseRefill, ready = kj::mv(blockedRefill.fulfiller)](int&) {
      ready->fulfill();
      releaseRefill.wait();
    });
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(blockedRefill.promise)).wait(io.waitScope);
    std::vector<kj::Promise<std::string>> refilled;
    refilled.reserve(CODE_FUSE);
    for (size_t i = 0; i < CODE_FUSE; ++i) {
      auto queued = owner.request<std::string>(
          PackageRequest::CODE, [i](int&) { return "refill-" + std::to_string(i); }, code);
      KJ_REQUIRE(!queued.poll(io.waitScope), "draining canceled code entries must return all 80 slots", i);
      refilled.push_back(kj::mv(queued));
    }
    auto refusedRefill = owner.request<std::string>(PackageRequest::CODE, [](int&) { return std::string(); }, code);
    KJ_REQUIRE(refusedRefill.poll(io.waitScope), "refilling all 80 slots reaches the code fuse again");
    KJ_REQUIRE(refusedRefill.wait(io.waitScope) == code());
    refillReleased = true;
    releaseRefill.count_down();
    for (size_t i = 0; i < refilled.size(); ++i) {
      auto value = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(refilled[i])).wait(io.waitScope);
      KJ_REQUIRE(value == "refill-" + std::to_string(i), "every refilled code request must complete", i, value.c_str());
    }
  }
}

void cacheSingleFlight() {
  using Mode = BundleStoreFault::Mode;
  for (const auto failure : {false, true}) {
    TempDir path;
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    auto& network = io.provider->getNetwork();
    auto listener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    kj::HttpHeaderTable table;
    BundleStoreFault service(table);
    service.mode = failure ? Mode::SLOW_FAILURE : Mode::SLOW;
    kj::HttpServer server(timer, table, service);
    auto http = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
    ObjectStoreConfig config;
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    ObjectStore storage(config, network, timer);
    BundleCacheConfig settings;
    settings.directory = path / "cache";
    BundleCacheStats stats;
    BundleCache cache(storage, settings, timer, stats);
    const auto key = objectSha256("good");
    std::vector<kj::Promise<BundleCache::Read>> reads;
    for (unsigned i = 0; i < 32; ++i) reads.push_back(cache.read({"app", key, 4}, false, 2000).eagerlyEvaluate(nullptr));
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(service.waiting.promise)).wait(io.waitScope);
    for (auto& read : reads) KJ_REQUIRE(!read.poll(io.waitScope), "all 32 callers must wait for the same GET");
    KJ_REQUIRE(service.requests == 1 && stats.singleFlightMerged == 31);
    KJ_REQUIRE(!std::filesystem::exists(settings.directory));
    service.release.fulfiller->fulfill();
    for (auto& read : reads) {
      auto result = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(read)).wait(io.waitScope);
      if (failure) KJ_REQUIRE(result.bytes.empty() && result.reason == "fetch failed HTTP 503");
      else KJ_REQUIRE(result.bytes == "good" && result.reason.empty());
    }
    const auto tries = 1 + (failure ? config.max503Retries : 0);
    KJ_REQUIRE(service.requests == tries, "all callers share the same GET retries");
    if (failure) KJ_REQUIRE(!std::filesystem::exists(settings.directory));
    service.mode = Mode::GOOD;
    KJ_REQUIRE(cache.read({"app", key, 4}, false, 2000).wait(io.waitScope).bytes == "good");
    KJ_REQUIRE(cache.read({"app", key, 4}, false, 2000).wait(io.waitScope).bytes == "good");
    KJ_REQUIRE(service.requests == tries + (failure ? 1 : 0));
    KJ_REQUIRE(stats.fetchSucceeded == 1);
  }
}

void cacheCapacity() {
  TempDir path;
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  ObjectStoreConfig config;
  config.backend = "directory";
  config.directory = (path / "store").string();
  ObjectStore storage(config, io.provider->getNetwork(), timer);
  BundleCacheConfig settings;
  settings.directory = path / "cache";
  // One bound for all tenants. Ten files fill it. The next one takes the
  // place of the least recently used, down to nine tenths. A later process
  // counts what it finds.
  constexpr uint64_t one = 4096 + 256;
  settings.maxBytes = 10 * one;
  auto name = [](int i) { return "file " + std::to_string(i); };
  auto path0 = [&](int i) { return settings.directory / ("app." + objectSha256(name(i))); };
  for (int i = 0; i < 13; ++i)
    storage.put(state::key(state::CodeKey{"app", state::CodeKey::MODULE, objectSha256(name(i))}), name(i)).wait(io.waitScope);
  auto read = [&](BundleCache& cache, int i) {
    KJ_REQUIRE(cache.read({"app", objectSha256(name(i)), name(i).size()}, false, 1000).wait(io.waitScope).bytes == name(i));
  };
  auto age = [&](int i, int hours) {
    std::filesystem::last_write_time(path0(i), std::filesystem::file_time_type::clock::now() - std::chrono::hours(hours));
  };
  {
    BundleCacheStats stats;
    BundleCache cache(storage, settings, timer, stats);
    for (int i = 0; i < 10; ++i) read(cache, i);
    KJ_REQUIRE(stats.bytes == settings.maxBytes && stats.evictions == 0);
    for (int i = 0; i < 10; ++i) age(i, 20 + i);
    read(cache, 9);  // the oldest, in use again
    read(cache, 10);
    KJ_REQUIRE(stats.evictions == 2 && stats.bytes == 9 * one);
    KJ_REQUIRE(std::filesystem::exists(path0(9)) && !std::filesystem::exists(path0(8)) &&
        !std::filesystem::exists(path0(7)) && std::filesystem::exists(path0(6)));
  }
  BundleCacheStats stats;
  BundleCache cache(storage, settings, timer, stats);
  read(cache, 11);
  KJ_REQUIRE(stats.bytes == 10 * one && stats.evictions == 0, "the files of an earlier process were not counted");
  read(cache, 12);
  KJ_REQUIRE(stats.bytes <= settings.maxBytes && stats.evictions > 0);
  const std::string large(11 * 4096, 'x');
  storage.put(state::key(state::CodeKey{"app", state::CodeKey::MODULE, objectSha256(large)}), large).wait(io.waitScope);
  KJ_REQUIRE(cache.read({"app", objectSha256(large), large.size()}, true, 1000).wait(io.waitScope).bytes == large &&
      stats.notKept == 1, "a file above the bound is served, not kept");
  // Without a usable directory every file still comes from the bucket.
  write(path / "file", "");
  settings.directory = path / "file" / "cache";
  BundleCacheStats unusable;
  BundleCache none(storage, settings, timer, unusable);
  for (int i = 0; i < 2; ++i) read(none, 0);
  KJ_REQUIRE(unusable.fetchSucceeded == 2 && unusable.notKept == 2);
}

void compactInvocationJson() {
  capnp::MallocMessageBuilder message;
  auto fields = message.initRoot<capnp::JsonValue>().initObject(5);
  fields[0].setName("lease");
  fields[0].initValue().setNumber(1234.56789012345);
  fields[1].setName("bindings");
  auto values = fields[1].initValue().initArray(4);
  values[0].setBoolean(false);
  values[1].setNull();
  values[2].initObject(0);
  values[3].initArray(0);
  constexpr auto label = "line\"\\\t\n\r\f\b\001";
  fields[2].setName(label);
  std::string text(label);
  text += "résumé";
  text.append(1, '\0');
  text += std::string(2048, 'x');
  fields[2].initValue().setString(kj::StringPtr(text.data(), text.size()));
  fields[3].setName("bool");
  fields[3].initValue().setBoolean(true);
  fields[4].setName("negative");
  fields[4].initValue().setNumber(-1e-24);
  const auto value = message.getRoot<capnp::JsonValue>().asReader();
  const auto expected = capnp::JsonCodec().encodeRaw(value);
  const auto actual = json::encodeCompact(value);
  KJ_REQUIRE(actual == std::string_view(expected.begin(), expected.size()));
  // Exercise the public descriptor, including optional/default/null fields,
  // numeric spelling, embedded NULs and non-ASCII text, against the old codec.
  for (uint mask = 0; mask < 64; ++mask) {
    capnp::MallocMessageBuilder storage;
    auto call = storage.initRoot<v1::rpc::InvocationDescriptor>();
    call.setOrderSequence(UINT64_MAX - mask);
    call.setProcessGeneration((uint64_t(1) << 53) + mask);
    call.setDepth(UINT16_MAX);
    call.setCpuLimitMs(UINT32_MAX);
    if (mask & 1) {
      call.setVersionId("");
      call.setWorkerId(label);
      auto lease = call.initLease();
      lease.setExpiresAtMonotonicMs(98765432.123456789 + mask);
      lease.setRemainingSubrequests(mask);
    }
    if (mask & 2) {
      auto target = call.initDurableObject();
      target.setActorName(kj::StringPtr(text.c_str(), text.size()));
      target.setNamespaceId(label);
      target.setObjectId("x");
      target.setDatabase("");
    }
    if (mask & 4) {
      auto policy = call.initOutboundPolicy();
      policy.setParamsJson("{\"ok\":true}");
      policy.initSource().setVersion(label);
    }
    if (mask & 8) {
      auto flags = call.initCompatibilityFlags(2);
      flags.set(0, label);
      flags.set(1, "nodejs_compat");
      call.initVariables(1)[0].setValue(kj::StringPtr(text.c_str(), text.size()));
      call.initSecrets(1)[0].setName("x");
    }
    if (mask & 16) {
      call.setTrial(true);
      call.setLoadCheck(true);
      call.initDurableObjectClasses(0);
      call.setSourceInvocationId("probe");
    }
    if (mask & 32) {
      call.setColdLoaded(true);
      call.setRequiresChildSequence(true);
      call.setFormat("v2");
      call.setEntrypoint("entry");
    }
    capnp::MallocMessageBuilder intermediate(128);
    auto old = intermediate.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().encode(call.asReader(), old);
    KJ_REQUIRE(encodeInvocation(call.asReader()) == json::encodeCompact(old.asReader()), mask);
  }
}

void runtimeRootFormat() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto& network = io.provider->getNetwork();
  kj::HttpHeaderTable::Builder builder;
  auto etag = builder.add("ETag");
  auto ifNoneMatch = builder.add("If-None-Match");
  auto table = builder.build();
  class MarkerService final: public kj::HttpService {
  public:
    MarkerService(const kj::HttpHeaderTable& table, kj::HttpHeaderId etag, kj::HttpHeaderId ifNoneMatch)
        : table(table), etag(etag), ifNoneMatch(ifNoneMatch) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr, const kj::HttpHeaders& headers,
        kj::AsyncInputStream&, Response& response) override {
      KJ_REQUIRE(method == kj::HttpMethod::GET);
      ++reads;
      kj::HttpHeaders out(table);
      if (!tag.empty()) out.set(etag, kj::str(tag.c_str()));
      auto body = nextBody.value_or(marker);
      nextBody.reset();
      auto code = nextStatus.value_or(status);
      nextStatus.reset();
      KJ_IF_SOME(value, headers.get(ifNoneMatch)) {
        ++conditional;
        if (code == 200 && value == tag.c_str()) code = 304;
      }
      if (pauseNext) {
        pauseNext = false;
        paused.fulfiller->fulfill();
        co_await kj::mv(release.promise);
      }
      if (code != 200) {
        response.send(code, "Result", out, uint64_t(0));
        co_return;
      }
      auto writer = response.send(200, "OK", out, body.size());
      co_await writer->write(kj::arrayPtr(body.data(), body.size()).asBytes());
    }
    const kj::HttpHeaderTable& table;
    kj::HttpHeaderId etag, ifNoneMatch;
    std::string tag = "\"one\"", marker = DO_ROOT_FORMAT_BYTES;
    uint status = 200, reads = 0, conditional = 0;
    std::optional<std::string> nextBody;
    std::optional<uint> nextStatus;
    bool pauseNext = false;
    kj::PromiseFulfillerPair<void> paused = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> release = kj::newPromiseAndFulfiller<void>();
  } service(*table, etag, ifNoneMatch);
  auto listener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  kj::HttpServer server(timer, *table, service);
  auto http = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  ObjectStoreConfig config;
  config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
  config.accessKey = config.secretKey = "fixture";
  config.max503Retries = 0;
  ObjectStore store(config, network, timer);
  DurableRootGuard guard(store, timer, store.get(DO_ROOT_FORMAT_KEY).wait(io.waitScope));
  uint fences = 0;
  guard.onFence = [&](std::string reason) { KJ_REQUIRE(reason == incompatibleDurableRoot()); ++fences; };
  auto refused = [&](kj::Promise<void> check) {
    try { check.wait(io.waitScope); } catch (const kj::Exception& e) { return isStorageFailure(e); }
    return false;
  };
  service.nextStatus = 503;
  auto startup = readStartupDurableRoot(store, timer, 1, 2000).wait(io.waitScope);
  KJ_REQUIRE(startup.bytes == DO_ROOT_FORMAT_BYTES && service.reads == 3);
  guard.check(true).wait(io.waitScope);
  KJ_REQUIRE(service.conditional == 1);
  service.status = 503;
  try {
    readStartupDurableRoot(store, timer, 100, 20).wait(io.waitScope);
    KJ_FAIL_REQUIRE("startup unexpectedly succeeded while the store was unavailable");
  } catch (const kj::Exception& error) {
    KJ_REQUIRE(isStorageFailure(error) && std::string_view(error.getDescription().cStr()).find("startup deadline") !=
        std::string_view::npos);
  }
  service.status = 200;
  service.nextStatus = 404;
  KJ_REQUIRE(refused(guard.check()) && fences == 0);
  for (const auto* invalid : {"", "<html>Maintenance</html>"}) {
    service.nextBody = invalid;
    KJ_REQUIRE(refused(guard.check()) && fences == 0);
  }
  service.nextBody = DO_ROOT_MULTIPART_BYTES;
  KJ_REQUIRE(refused(guard.check()) && fences == 0, "a second full read must confirm the same new format");
  guard.check().wait(io.waitScope);
  service.status = 503;
  KJ_REQUIRE(refused(guard.check()) && fences == 0);
  service.status = 200;
  service.tag = "W/\"weak\"";
  guard.check().wait(io.waitScope);
  guard.check(true).wait(io.waitScope);
  KJ_REQUIRE(service.conditional == 1, "weak validators require a full comparison");
  service.status = 304;
  KJ_REQUIRE(refused(guard.check()) && fences == 0, "an unconditional read cannot confirm with 304");

  service.status = 200;
  service.tag = "\"one\"";
  guard.check().wait(io.waitScope);
  service.pauseNext = true;
  auto older = guard.check().eagerlyEvaluate(nullptr);
  service.paused.promise.wait(io.waitScope);
  service.marker = DO_ROOT_MULTIPART_BYTES;
  service.tag = "\"two\"";
  const auto beforeConfirmation = service.reads;
  KJ_REQUIRE(refused(guard.check(true)) && fences == 1 && service.conditional == 2 &&
      service.reads == beforeConfirmation + 2, "the second read must be unconditional");
  service.release.fulfiller->fulfill();
  KJ_REQUIRE(refused(kj::mv(older)), "an earlier match must not undo the fence");
  service.marker = DO_ROOT_FORMAT_BYTES;
  const auto reads = service.reads;
  KJ_REQUIRE(refused(guard.check()) && fences == 1 && service.reads == reads);
  guard.fence();
  KJ_REQUIRE(fences == 1, "the change is reported once");

  // A second guard of the same marker compares with the same bytes. It need not find the change itself.
  DurableRootGuard second(store, timer, guard.accepted());
  uint secondFences = 0;
  second.onFence = [&](std::string) { ++secondFences; };
  second.check().wait(io.waitScope);
  second.fence();
  const auto settled = service.reads;
  KJ_REQUIRE(secondFences == 1 && fences == 1 && refused(second.check()) && service.reads == settled);
}

void requestCounters() {
  class LogBuffer: public std::stringbuf {
  public:
    int sync() override { ++flushes; return 0; }
    unsigned flushes = 0;
  } buffer;
  std::ostream log(&buffer);
  RequestCounters counters;
  const std::string key = "refusal|localIngress|OVERLOADED";
  counters.refuse(log, "node-1", "localIngress", "OVERLOADED", 1000, 7000, 1000000);
  KJ_REQUIRE(counters.totals().at(key) == 1000000 && counters.window(1000).at(key) == 1000000);
  KJ_REQUIRE(counters.eventCount() == 1 && buffer.flushes == 1,
      "a stalled-loop batch must retain one event and flush one row, not one per refusal");
  const auto line = buffer.str();
  KJ_REQUIRE(std::count(line.begin(), line.end(), '\n') == 1);
  KJ_REQUIRE(line.find("\"count\":1000000") != std::string::npos);
  counters.refuse(log, "node-1", "localIngress", "OVERLOADED", 2000, 8000);
  counters.observe("ingressAttempt", "node-2", "", 3000);
  counters.refuse(log, "node-1", "localIngress", "OVERLOADED", 4000, 9000, 0);
  KJ_REQUIRE(buffer.flushes == 2 && counters.eventCount() == 3);
  KJ_REQUIRE(counters.totals().at(key) == 1000001 && counters.window(60999).at(key) == 1000001);
  KJ_REQUIRE(counters.window(61000).at(key) == 1, "the complete batch expires at its collection-time boundary");
  counters.prune(61000);
  KJ_REQUIRE(counters.eventCount() == 2 && counters.window(62000).count(key) == 0);
  KJ_REQUIRE(counters.window(62000).at("ingressAttempt|node-2|") == 1);
  counters.prune(63000);
  KJ_REQUIRE(counters.eventCount() == 0 && counters.eventKeyBytes() == 0);
  KJ_REQUIRE(counters.totals().at(key) == 1000001 && counters.json(63000).find("\"window60s\":{}") != std::string::npos);
}

void outboundInvocationIdentity() {
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  InvocationLeases leases(timer);
  const auto pins = std::make_shared<const VersionPins>();
  const InvocationExecutionSource policySource{"platform/policy", "v1", "copy-1", 7};
  auto attachment = std::make_shared<const OutboundPolicyAttachment>(
      OutboundPolicyAttachment{TenantOutbound{"platform/policy", "", "{}"}, {OUTBOUND_SOURCE_BINDING}});
  auto role = std::make_shared<const OutboundPolicyInvocation>(
      OutboundPolicyInvocation{attachment, {"customer", "customer/api", "v2"}, {}});
  auto make = [&] {
    InvocationLeaseState lease{"tree", {4, 2}, 1, 100, pins, "ingress"};
    lease.executionSource = policySource;
    return lease;
  };
  auto policy = make();
  policy.outboundPolicy = role;
  const auto policyGeneration = leases.add("policy", std::move(policy));
  leases.add("ordinary", make());
  auto* current = leases.find("policy");
  KJ_REQUIRE(current->matchesExecution(policySource) && current->outboundPolicy == role);
  KJ_REQUIRE(leases.find("ordinary")->matchesExecution(policySource));
  KJ_REQUIRE(!leases.find("ordinary")->outboundPolicy,
      "another call of the same Worker and process has no outbound role");
  for (const auto& changed : {
      InvocationExecutionSource{"customer/api", "v1", "copy-1", 7},
      InvocationExecutionSource{"platform/policy", "v2", "copy-1", 7},
      InvocationExecutionSource{"platform/policy", "v1", "copy-2", 7},
      InvocationExecutionSource{"platform/policy", "v1", "copy-1", 8}}) {
    KJ_REQUIRE(!current->matchesExecution(changed));
  }
  leases.holdBudget("policy", policyGeneration);
  leases.expire(100);
  KJ_REQUIRE(leases.find("policy")->outboundPolicy == role,
      "waitUntil retains its own role while the native event holds the budget");
  KJ_REQUIRE(leases.find("ordinary") == nullptr);
  leases.releaseBudget("policy", policyGeneration, 100);
  KJ_REQUIRE(leases.find("policy") == nullptr);
  leases.add("policy", make());
  KJ_REQUIRE(!leases.find("policy")->outboundPolicy, "a new publication never recovers an old role");
}

// What the durable log is handed of the desired state: maps that stay as they are while the node goes on.
void publishedCatalog() {
  TenantView view;
  TenantRecord small, plain;
  small.name = "small";
  small.quotas.durableObjectBytes = 4096;
  plain.name = "plain";
  KJ_REQUIRE(view.storageQuotas()->empty());
  view.update({{"small", small}, {"plain", plain}, {"bare", std::nullopt}}, 1, true);
  const auto quotas = view.storageQuotas();
  KJ_REQUIRE(*quotas == TenantView::StorageQuotas({{"small", 4096}, {"plain", TenantQuotas{}.durableObjectBytes}}));
  small.status = "deleting";
  view.update({{"small", small}, {"plain", plain}}, 2, true);
  KJ_REQUIRE(view.storageQuotas() == quotas, "nothing of it changed");
  view.update({{"plain", plain}}, 3, true);
  KJ_REQUIRE(!view.storageQuotas()->contains("small") && quotas->at("small") == 4096);

  DeploymentState state;
  const std::string id(64, 'a');
  const auto namespaces = [&](const char* status) {
    state.apply({{deploymentNamespacesKey("customer/app"), namespacesStateJson({{"Room", {id, status, 8}}})}}, false,
        state.revision() + 1);
  };
  KJ_REQUIRE(state.namespaceOwners()->empty() && !state.namespaceOwner(id));
  namespaces("active");
  const auto owners = state.namespaceOwners();
  KJ_REQUIRE(owners == state.namespaceOwners() && owners->at(id).active() && owners->at(id).tenant == "customer" &&
      owners->at(id).shards == 8 && state.namespaceOwner(id)->className == "Room");
  namespaces("deleting");
  KJ_REQUIRE(!state.namespaceOwner(id)->active() && !state.namespaceOwners()->at(id).active() && owners->at(id).active());
}

void outboundAttachmentLifetime() {
  TenantView view;
  TenantRecord record;
  record.name = "customer";
  record.outbound = TenantOutbound{"platform/policy", "Policy", R"({"customer":"one"})"};
  view.update({{"customer", record}}, 1, true);
  auto first = view.outbound("customer");
  KJ_REQUIRE(first != nullptr);
  KJ_REQUIRE(first->environmentNames == std::set<std::string>({"customer", OUTBOUND_SOURCE_BINDING}));
  KJ_REQUIRE(view.outbound("another") == nullptr);
  record.quotas.workers += 1;
  view.update({{"customer", record}}, 2, true);
  KJ_REQUIRE(view.outbound("customer") == first, "unchanged parameters share one parsed snapshot");
  KJ_REQUIRE(first->revision == 1);
  record.outbound->params = R"({"replacement":"two"})";
  view.update({{"customer", record}}, 3, true);
  auto second = view.outbound("customer");
  KJ_REQUIRE(second != nullptr && second != first && second->revision == 3);
  KJ_REQUIRE(first->config.params == R"({"customer":"one"})", "in-flight calls retain their attachment");
  VersionDefinition activated;
  activated.variables.push_back({"replacement", "text", "new binding"});
  KJ_REQUIRE(!outboundBindingCollision(first->environmentNames, activated));
  KJ_REQUIRE(outboundBindingCollision(second->environmentNames, activated).value() == "replacement",
      "cached parameter names are compared with the selected active version");
  record.outbound.reset();
  view.update({{"customer", record}}, 4, true);
  KJ_REQUIRE(view.outbound("customer") == nullptr);
  KJ_REQUIRE(second->config.params == R"({"replacement":"two"})");
  record.outbound = first->config;
  record.status = "deleting";
  view.update({{"customer", record}}, 5, true);
  KJ_REQUIRE(view.outbound("customer") != nullptr, "retained work keeps its policy during deletion");
  record.status = "active";
  view.update({{"customer", record}}, 6, true);
  KJ_REQUIRE(view.outbound("customer") != nullptr);
  view.update({}, 7, true);
  KJ_REQUIRE(view.outbound("customer") == nullptr && view.outboundUnavailable("customer"),
      "removing a record cannot send retained work directly to the network");
  KJ_REQUIRE(view.removedFromCatalog("customer"));
  view.update({{"customer", std::nullopt}}, 8, true);
  KJ_REQUIRE(view.outboundUnavailable("customer"), "a missing record is not an explicit policy clear");
  record.outbound.reset();
  view.update({{"customer", record}}, 9, true);
  KJ_REQUIRE(!view.outboundUnavailable("customer"), "an explicit record clear is observable");
  record.outbound = first->config;
  view.update({{"customer", record}}, 10, false);
  KJ_REQUIRE(view.outbound("customer") == nullptr, "file backends never attach policies");
}

}  // namespace
}  // namespace coworkerd

int main(int argc, char* argv[]) {
  using namespace coworkerd;
  KJ_REQUIRE(argc == 2);
  const std::string_view name(argv[1]);
  if (name == "outbound-attachment-lifetime") outboundAttachmentLifetime();
  else if (name == "published-catalog") publishedCatalog();
  else if (name == "outbound-invocation-identity") outboundInvocationIdentity();
  else if (name == "request-counters") requestCounters();
  else if (name == "native-config") nativeConfig();
  else if (name == "durable-home-plan") durableHomePlan();
  else if (name == "durable-admission-budget") durableAdmissionBudget();
  else if (name == "alarm-answer-classification") alarmAnswerClassification();
  else if (name == "ingress-descriptor-plan") ingressDescriptorPlan();
  else if (name == "ordinary-resource-admission") ordinaryResourceAdmission();
  else if (name == "cgroup-memory") cgroupMemory();
  else if (name == "process-rss-warning") processRssWarning();
  else if (name == "ingress-routing-view") ingressRoutingView();
  else if (name == "ingress-routing-publication") ingressRoutingPublication();
  else if (name == "runtime-root-format") runtimeRootFormat();
  else if (name == "ingress-routing-store-publication") storeIngressRoutingPublication(false);
  else if (name == "ingress-routing-incremental-reader") storeIngressRoutingPublication(true);
  else if (name == "ingress-routing-differential") {
    for (uint32_t seed : {1, 2, 3, 7, 11, 42, 101, 2026}) ingressRoutingDifferential(seed);
  }
  else if (name == "admission-finish-order") admissionFinishOrder();
  else if (name == "execution-incarnation-publication") executionIncarnationPublication();
  else if (name == "execution-client-state") executionClientState();
  else if (name == "native-open-reports") nativeOpenReports();
  else if (name == "control-execution-cancellation") controlExecutionCancellation();
  else if (name == "control-execution-direct") controlExecutionEntrances(false);
  else if (name == "control-execution-mailbox") controlExecutionEntrances(true);
  else if (name == "native-start-reports") nativeStartReports();
  else if (name == "native-refusal-reports") nativeRefusalReports();
  else if (name == "response-end-reports") responseEndReports();
  else if (name == "native-session-idle-budget") nativeSessionIdleBudget();
  else if (name == "request-release-reports") requestReleaseReports();
  else if (name == "execution-http-reports") executionHttpReports();
  else if (name == "execution-progress-snapshots") executionProgressSnapshots();
  else if (name == "execution-completion-reservations") executionCompletionReservations();
  else if (name == "execution-budget-return-lifecycle") executionBudgetReturnLifecycle();
  else if (name == "execution-destination-retirement") executionDestinationRetirement();
  else if (name == "execution-grant-ownership") executionGrantOwnership();
  else if (name == "execution-grant-handoff") executionGrantHandoff();
  else if (name == "admission-credit-lifetime") admissionCreditLifetime();
  else if (name == "peer-half-close") { peerHalfClose(); httpReadBeforeFin(); }
  else if (name == "peer-session-liveness") peerSessionLiveness();
  else if (name == "caller-lease-transitions") callerLeaseTransitions();
  else if (name == "live-request-lease") liveRequestLease();
  else if (name == "invocation-lease-lifecycle") invocationLeaseLifecycle();
  else if (name == "invocation-lease-websocket-log-event") invocationLeaseSocketLogEvent();
  else if (name.starts_with("invocation-lease-generation-"))
    invocationLeaseGeneration(name.substr(std::string_view("invocation-lease-generation-").size()));
  else if (name == "cpu-affinity-and-process-heat") cpuAffinityAndProcessHeat();
  else if (name == "deadlines") deadlines();
  else if (name == "event-loop") eventLoopProgress();
  else if (name == "shutdown-signals") shutdownSignals();
  else if (name == "once-per-turn") oncePerTurn();
  else if (name == "durable-not-sent") durableNotSent();
  else if (name == "tenant-line-truncation") tenantLineTruncation();
  else if (name == "memory-events") memoryEvents();
  else if (name == "trial-verdicts") trialVerdicts();
  else if (name == "leases") leases();
  else if (name == "binding-parent") bindingParent();
  else if (name == "tree-lease") treeLease();
  else if (name == "budget") budget();
  else if (name == "identity") identity();
  else if (name == "placement") placementContracts();
  else if (name == "cpu-saturation") nodeCpuUse();
  else if (name == "cpu-culprit-current-behavior") cpuCulpritCurrentBehavior();
  else if (name == "memory-culprit") memoryCulprit();
  else if (name == "asset-route-target") assetRouteTarget();
  else if (name == "asset-route-worker-first") assetRouteWorkerFirst();
  else if (name == "asset-route-navigation") assetRouteNavigation();
  else if (name == "asset-resolve-html") assetResolveHtml();
  else if (name == "asset-resolve-not-found") assetResolveNotFound();
  else if (name == "asset-package-owner") assetPackageOwner();
  else if (name == "asset-package-startup") assetPackageOwner(true);
  else if (name == "asset-package-owner-exit") assetPackageOwnerExit();
  else if (name == "asset-package-capacity") assetPackageCapacity();
  else if (name == "asset-package-code-capacity") assetPackageCodeCapacity();
  else if (name == "package") package();
  else if (name == "module-types") moduleTypes();
  else if (name == "cache") cache();
  else if (name == "cache-unavailable") cacheFaults(false);
  else if (name == "cache-deadline") cacheFaults(true);
  else if (name == "cache-capacity") cacheCapacity();
  else if (name == "cache-single-flight") cacheSingleFlight();
  else if (name == "compact-invocation-json") compactInvocationJson();
  else KJ_FAIL_REQUIRE("unknown contract test", argv[1]);
}
