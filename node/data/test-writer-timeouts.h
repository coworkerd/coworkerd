#pragma once

#include "append-transfer.h"
#include "facet-registry-owner.h"
#include "ox-write-probe.h"
#include "partner-coverage.h"
#include "process-writers.h"
#include "../root-objects.h"

#include <capnp/message.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace coworkerd::data::probe {

// Run the actual framing and admission loops with controlled disk
// completion, deadlines and partner answers. There are no timer races.
inline void writerTimeouts(kj::AsyncIoContext& io, ObjectStore& objects, const state::Bucket& bucket) {
  struct Disk final: OwnerIO {
    kj::PromiseFulfillerPair<void> started = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> landed = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> expired = kj::newPromiseAndFulfiller<void>();
    ~Disk() noexcept override = default;
    uint64_t now = 1;
    bool peer = false, admitting = true, pending = false, continuing = false;
    bool mayConfirm() const override { return admitting; }
    void writesPending(bool value) override { pending = value; }
    kj::ForkedPromise<void> deadline = kj::mv(expired.promise).fork();
    uint64_t recordBytes(const CommitFrames& data) const override { return data.frames.size(); }
    uint64_t monotonicMs() const override { return now; }
    kj::Promise<void> waitUntil(uint64_t until) override {
      if (peer && until == 1001) return kj::NEVER_DONE;  // retry
      KJ_REQUIRE(until == 1000);
      return deadline.addBranch();
    }
    kj::Promise<void> flush(const Commit& row) override {
      if (peer) return kj::READY_NOW;
      KJ_REQUIRE(row.number == (continuing ? 2 : 1));
      started.fulfiller->fulfill();
      return kj::mv(landed.promise);
    }
    bool openAndLeased(const TermRecord&) const override { return true; }
    std::string oldPage(uint64_t, uint32_t) override {
      KJ_REQUIRE(continuing);
      return std::string(512, 0);
    }
    kj::Promise<void> ensureFacet(Database, Term) override { KJ_UNREACHABLE; }
    kj::Promise<void> send(std::string name, const Commit& row, bool) override {
      KJ_REQUIRE(peer && name == "p");
      if (row.number == 2) started.fulfiller->fulfill();
      return kj::READY_NOW;
    }
    void uploaded(std::string, const Database&, Term, uint64_t) override { KJ_UNREACHABLE; }
  };
  struct Root {
    Disk disk;
    std::shared_ptr<ObjectActivation> activation = std::make_shared<ObjectActivation>();
    WriterRoute route;
    std::shared_ptr<ShardOpenings> holder;
    std::unique_ptr<OwnerStream> stream;
    std::unique_ptr<GuardedWrite> guard;
    std::unique_ptr<FacetTree<ObjectStore>> tree;
    uint64_t id;
    TermRecord winner;
    std::function<void()> install;
  };
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  // Return the last claim from another thread during a drain. Closing the
  // writer cannot release either claim, and a late publish cannot reopen it.
  {
    auto gate = std::make_shared<ObjectActivation>();
    gate->publish("first");
    auto a = ObjectActivation::claim(gate, "first");
    auto b = ObjectActivation::claim(gate, "first");
    KJ_REQUIRE(bool(a) && bool(b) && gate->count() == 2);
    auto receipt = std::make_shared<const uint8_t>(0);
    std::weak_ptr<const uint8_t> drained = receipt;
    gate->retire(receipt);
    receipt.reset();
    gate->publish("second");
    a.finish();
    KJ_REQUIRE(gate->count() == 1 && !drained.expired() && !ObjectActivation::claim(gate, "first"));
    std::thread([last = std::move(b)]() mutable { last.finish(); }).join();
    KJ_REQUIRE(drained.expired());
    gate->publish("second");
    KJ_REQUIRE(!gate->count() && !ObjectActivation::claim(gate, "second"));
  }
  auto le = [](uint64_t v, unsigned bytes) {
    std::string out;
    for (unsigned i = 0; i < bytes; ++i) out.push_back(char(v >> (i * 8)));
    return out;
  };
  auto text = [&](const std::string& s) { return le(s.size(), 2) + s; };
  const Term term{1};
  const Database db{{std::string(64, 'a'), "0000000000000003" + std::string(48, 'f')}, 0};
  constexpr uint64_t bytes = 512 + 24;
  // Every exchange runs while the owner's lease is in doubt: it ran out and a heartbeat still decides.
  static double leaseNow;
  constexpr double IN_DOUBT = 60000, LOST = 65001;
  enum Order { LEASE_LOST, NO_RESERVATION, IDLE_CLOSE, FACET_IDLE, FACET_RELOAD, SLOW_COPY, EOF_COPY, WRITTEN_CLOSE, CHANGED_FILE, REFUSE_CONFIRM, EOF_CONFIRM, PARTNER_CLOSE, CANCEL_RETIRE, PARTNER_CONTINUE, FACET_CLEAR, LATE_CLEAR, NODE_TIMEOUT, CHILD_TIMEOUT, LATE_PARTNER, EXIT_TAIL, FAILED_SEND, BAD_TAIL, RECOVERY, EXIT_LOGGED, EXIT_CLEAR, EXIT_CLEAR_LOGGED };
  for (auto order: {LEASE_LOST, NO_RESERVATION, IDLE_CLOSE, FACET_IDLE, FACET_RELOAD, SLOW_COPY, EOF_COPY, WRITTEN_CLOSE, CHANGED_FILE, REFUSE_CONFIRM, EOF_CONFIRM, PARTNER_CLOSE, CANCEL_RETIRE, PARTNER_CONTINUE, FACET_CLEAR, LATE_CLEAR, NODE_TIMEOUT, CHILD_TIMEOUT, LATE_PARTNER, EXIT_TAIL, FAILED_SEND, BAD_TAIL, RECOVERY, EXIT_LOGGED, EXIT_CLEAR, EXIT_CLEAR_LOGGED}) {
    bool childFirst = order == CHILD_TIMEOUT;
    bool exiting = order == EXIT_TAIL || order == FAILED_SEND || order == BAD_TAIL || order == RECOVERY ||
        order == EXIT_LOGGED || order == EXIT_CLEAR || order == EXIT_CLEAR_LOGGED;
    bool peered = order == LATE_PARTNER || order == LATE_CLEAR;
    auto budget = makeNodeUploadBudget((order == EXIT_LOGGED ? 4 : peered ? 3 : 2) * bytes);
    leaseNow = 0;
    NodeLease lease(60000, 5000, [] { return leaseNow; });
    lease.begin(1);
    KJ_REQUIRE(lease.settled(lease.sent(1, false, 0, 0), true));
    leaseNow = IN_DOUBT;
    KJ_REQUIRE(lease.judge(1).verdict == LeaseTracker::Verdict::WAIT);
    Root a, b, leaf, fresh;
    ProcessWriters channel(123, 7);
    auto pipe = kj::newTwoWayPipe();
    int fd[2];
    if (exiting) {
      KJ_SYSCALL(::socketpair(AF_UNIX, SOCK_STREAM, 0, fd));
      for (auto n: {0, 1}) pipe.ends[n] = io.lowLevelProvider->wrapSocketFd(kj::OwnFd(fd[n]));
    }
    auto copy = kj::newPromiseAndFulfiller<void>();
    std::weak_ptr<const IdleClose> copying;
    auto limit = kj::newPromiseAndFulfiller<void>();
    bool delayed = false;
    auto running = channel.run(*pipe.ends[1], [] { return 1000; }, [&]() -> kj::Promise<void> {
      if (delayed) return kj::mv(limit.promise);
      return kj::NEVER_DONE;
    }).eagerlyEvaluate(nullptr);
    auto send = [&](std::string data) {
      auto body = le(data.size(), 4) + data;
      timer.timeoutAfter(kj::SECONDS, pipe.ends[0]->write(kj::arrayPtr(body.data(), body.size()).asBytes())).wait(wait);
    };
    auto read = [&](std::string expected, size_t extra = 0) {
      auto prefix = le(expected.size() + extra, 4) + expected;
      std::string data(prefix.size() + extra, 0);
      timer.timeoutAfter(kj::SECONDS, pipe.ends[0]->read(kj::arrayPtr(data.data(), data.size()).asBytes())).wait(wait);
      KJ_REQUIRE(data.starts_with(prefix));
    };
    send(le(1, 1) + le(123, 4) + le(11, 8) + le(5, 4) + le(7, 8));
    read(le(5, 1) + le(5, 4) + le(7, 8));
    uint64_t index = 0;
    auto action = [&](Root& root, uint8_t kind, std::string payload, uint8_t status = 0) {
      auto cmd = le(++index, 8) + le(root.id + 10, 8) + le(kind, 1);
      send(le(12, 1) + cmd + payload);
      if (kind != 6 && kind != 7 && kind != 13) read(le(9, 1) + cmd + le(status, 1), kind == 1 ? 176 : 0);
    };
    auto selection = kj::newPromiseAndFulfiller<void>();
    unsigned started = 0, cancelled = 0, cleared = 0, selected = 0;
    std::optional<kj::Promise<void>> late;
    uint64_t confirmations = 0, failures = 0, refusals = 0;
    auto sealing = kj::newPromiseAndFulfiller<void>();
    auto sealed = kj::newPromiseAndFulfiller<void>();
    std::vector<std::string> deleted;
    // A numbered database is the facet "page" of the object, which the child knows as 7.
    auto prepare = [&](Root& root, uint64_t id, Database base, std::string tenant) {
      root.id = id;
      auto& obj = base.object;
      auto ref = makeRootStorageRef(obj.namespaceId, obj.objectId, 1);
      auto& route = root.route;
      route = {durableHostName(obj.namespaceId, obj.objectId, 1), ref.uniqueKey, ref.storageId};
      std::optional<FacetName> facet;
      PublicationHooks publication;
      if (base.number) {
        facet = FacetName{0, "page"};
        route.facet = 7;
        route.name = facet->name;
        publication.latest = [](Term) -> kj::Promise<bool> { co_return true; };
      }
      FileKey cut{base, {File::CUT, 1, 1, term}};
      auto& winner = root.winner;
      winner = {{obj.namespaceId, 3}, 1, {"owner", 1}, "one", std::string(32, 'd'), {}, 0};
      if (peered) {
        root.disk.peer = true;
        winner.partners = {"p"};
        winner.confirmations = 1;
      }
      auto& holder = root.holder;
      holder = std::make_shared<ShardOpenings>(winner.shard, 1024, term);
      holder->answered(cut, term);
      std::vector<ListedObject> listing{{key(cut)}};
      auto history = std::get<VerifiedHistory>(VerifiedHistory::resolve(base, listing, {}));
      RecoveredImage empty{{0, 0, 512, 0}, {512, {}}};
      auto replay = std::make_shared<ReplayResult>(history, empty, ReplayFd{});
      NodeImage image{replay, holder, cut.file, winner, bucket, [&root] { return root.disk.admitting && root.tree->attached(root.tree->root()); },
          [&lease] { return lease.mine(1); }};
      image.facet = facet;
      auto policy = writerPolicy({obj.namespaceId, tenant, state::NamespaceRegistration::CLASS, 1024, 1});
      root.stream = std::make_unique<OwnerStream>(history, winner, facet, *holder, objects,
          bucket, root.disk, *budget, defaultPendingLimits(1000), policy, std::move(publication), empty, listing);
      auto bind = [other = root.disk.peer || facet, number = base.number ? 0u : 1u](ObjectSizeHooks hooks) {
        if (other) {
          hooks.local = [local = hooks.local, number](const Object& object) {
            auto result = local(object);
            result.push_back({{object, number}, result.at(0).term, 1, 0, 512, 0, 0});
            return result;
          };
        }
        return hooks;
      };
      root.guard = std::make_unique<GuardedWrite>(
          history, cut, *holder, *root.stream, policy, wait, tenant, false, bind);
      // The tree was opened under a held lease and does nothing in doubt. The writer's messages must not depend on that.
      root.tree = std::make_unique<FacetTree<ObjectStore>>(objects, obj, term, bucket, *holder, root.guard->sizes,
          FacetHooks{
            [&root, &lease] { return !root.tree || lease.judge(1).verdict == LeaseTracker::Verdict::HELD; },
            [](Term) -> kj::Promise<bool> { KJ_UNREACHABLE; },
            [](FacetRef) -> kj::Promise<void> { KJ_UNREACHABLE; },
            [](std::span<const Database>, FacetHooks::Detached) -> kj::Promise<void> { KJ_UNREACHABLE; },
            [](Database) -> kj::Promise<void> { KJ_UNREACHABLE; }
          });
      KJ_REQUIRE(!root.tree->current(root.tree->root()));
      image.ownsWriter = [&root](SizeHistory& h, OwnerLog& log) {
        return &root.stream->sizes() == &h && &root.stream->owner() == &log;
      };
      root.install = [&, image] { channel.registerWriter(root.route, image, root.guard->writes, root.guard->history,
          root.guard->sizes, root.stream->owner(), {}, {}, {
        .openFacet = [&](uint32_t slot, std::string name) {
          KJ_REQUIRE((slot == 7 && name == "page") || (slot == 8 && name == "late"));
          ++selected;
          return kj::mv(selection.promise);
        },
        .beginMaintenance = [&] { ++started; },
        .deleteFacet = [&](std::string name) -> kj::Promise<void> {
          KJ_REQUIRE(name != "busy");
          deleted.push_back(std::move(name));
          co_return;
        },
        .beginClear = [&]() -> kj::Promise<ProcessWriters::FinishClear> {
          co_return ProcessWriters::FinishClear([&, held = std::make_shared<int>()](bool confirmed) -> kj::Promise<void> {
            if (!confirmed) {
              ++cancelled;
              co_return;
            }
            ++cleared;
            if (order == LATE_CLEAR) {
              std::weak_ptr<int> captured = held;
              co_await kj::evalLater([] {});
              KJ_REQUIRE(!captured.expired(), "the callback went before its promise settled");
              co_return;
            }
            KJ_REQUIRE(a.guard->history.current().through == 1 && !a.guard->history.writesPending());
            sealing.fulfiller->fulfill();
            co_await kj::mv(sealed.promise);
          });
        },
        .lateClear = [&](kj::Promise<void> finishing) {
          KJ_REQUIRE(!late, "a second late clear");
          late = finishing.eagerlyEvaluate(nullptr);
        },
        .confirmed = [&](uint64_t count, double elapsed) {
          KJ_REQUIRE(count && elapsed >= 0);
          confirmations += count;
        },
        .confirmationFailed = [&] { ++failures; },
        .recordLimitRefused = [&] { ++refusals; },
        .reopen = [image, &delayed, &copy, &copying](std::weak_ptr<const IdleClose> idle)
            -> kj::Promise<std::optional<NodeImage>> {
          auto receipt = idle.lock();
          KJ_REQUIRE(bool(receipt) && receipt->image == image.image);
          if (delayed) {
            copying = idle;
            return kj::mv(copy.promise).then([] { return std::optional<NodeImage>{}; });
          }
          auto next = image;
          next.writerBound = std::make_shared<bool>(false);
          next.delivered = std::make_shared<WalDelivery>();
          return std::optional<NodeImage>(std::move(next));
        },
        .activation = root.activation
      }); };
    };
    auto open = [&](Root& root) {
      auto& route = root.route;
      const auto id = root.id;
      auto name = text(route.objectName);
      auto storage = text(route.storageId) + le(route.facet, 4) + le(route.parent, 4) + text(route.name);
      auto before = started;
      action(root, 1, name + text(route.uniqueKey) + storage);
      action(root, 3, {});
      send(le(3, 1) + le(id, 8) + text(route.objectName + "/" + std::to_string(route.facet)) + name + storage +
          std::string(44, 0));
      read(le(7, 1) + le(id, 8) + le(0, 1));
      KJ_REQUIRE(started == before, "timer before verified attachment");
      action(root, 4, le(id, 8) + le(0, 4));
      KJ_REQUIRE(started == before + 1, "missing stream maintenance");
    };
    auto attach = [&](Root& root, uint64_t id, Database base, std::string tenant) {
      prepare(root, id, std::move(base), std::move(tenant));
      root.install();
      if (order == CANCEL_RETIRE && &root == &a) return;  // Installed, never selected.
      open(root);
    };
    attach(a, 21, db, "blue");
    auto publish = [&](Root& root) {
      KJ_REQUIRE(channel.stableRoot(root.route));
      root.activation->publish("installed");
      KJ_REQUIRE(!ObjectActivation::claim(root.activation, "superseded"));
      auto live = ObjectActivation::claim(root.activation, "installed");
      KJ_REQUIRE(bool(live) && root.activation->count() == 1);
      return live;
    };
    auto sealedRoot = [&](Root& root) {
      KJ_REQUIRE(!channel.stableRoot(root.route) &&
          !ObjectActivation::claim(root.activation, "installed") && root.activation->count() == 1);
    };
    if (order == NO_RESERVATION) {
      // Only a header. Reject the oversized delivery before reading its body.
      auto header = le(4096, 4) + le(2, 1) + le(a.id, 8);
      pipe.ends[0]->write(kj::arrayPtr(header.data(), header.size()).asBytes()).wait(wait);
      auto failure = kj::runCatchingExceptions([&] { timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait); });
      KJ_REQUIRE(KJ_ASSERT_NONNULL(failure).getDescription().contains("unreserved writer frames") &&
          refusals == 1 && !failures && !confirmations);
      continue;
    }
    if (order == CANCEL_RETIRE) {
      KJ_REQUIRE(channel.available(a.route));
      a.disk.admitting = false;
      bool released = false;
      {
        // WriterHost::drain awaits this timeout before resetting its
        // child. Cancel after discardUnused erased the slot but before
        // the caller runs that continuation.
        auto drain = timer.timeoutAfter(kj::SECONDS, channel.retire(a.route))
            .then([&] { released = true; });
        KJ_REQUIRE(!channel.available(a.route) && !released);
      }
      channel.retire(a.route).wait(wait);
      KJ_REQUIRE(!released && channel.ready() && !running.poll(wait));
      attach(b, 22, db, "blue");
      // A late retry must never remove the new live writer.
      KJ_REQUIRE(kj::runCatchingExceptions([&] { channel.retire(a.route).wait(wait); }) != kj::none);
      KJ_REQUIRE(channel.attached(b.route, b.id) && !running.poll(wait));
      continue;
    }
    if (order == PARTNER_CLOSE) {
      auto previous = publish(a);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { channel.retire(a.route).wait(wait); }) != kj::none);
      a.disk.admitting = false;
      KJ_REQUIRE(!channel.stableRoot(a.route), "an attached but fenced writer is not publishable");
      KJ_REQUIRE(std::holds_alternative<Refusal>(a.stream->owner().reserve(bytes)));
      auto retiring = channel.retire(a.route).eagerlyEvaluate(nullptr);
      read(le(6, 1) + le(a.id, 8));
      sealedRoot(a);
      auto moved = std::move(previous);
      previous.finish();
      KJ_REQUIRE(a.activation->count() == 1);
      moved.finish();
      moved.finish();
      KJ_REQUIRE(!a.activation->count());
      KJ_REQUIRE(!retiring.poll(wait) && !channel.detachClosed(a.route));
      send(le(7, 1) + le(a.id, 8) + text(a.route.objectName + "/0") + std::string(16, 0));
      kj::mv(retiring).wait(wait);
      KJ_REQUIRE(!channel.active() && !channel.available(a.route) && !running.poll(wait));
      continue;
    }
    if (order == IDLE_CLOSE) {
      auto previous = publish(a);
      auto cmd = le(++index, 8) + le(73, 8) + le(1, 1);
      send(le(12, 1) + cmd + text(a.route.objectName) + text(a.route.uniqueKey) +
          text(a.route.storageId) + le(7, 4) + le(0, 4) + text("page"));
      attach(b, 22, {{std::string(64, 'b'), db.object.objectId}, 0}, "red");
      KJ_REQUIRE(!running.poll(wait) && channel.attached(b.route, b.id) && selection.fulfiller->isWaiting());
      sealedRoot(a);
      KJ_REQUIRE(channel.pendingClose(a.route, b.id) == kj::none);
      auto parked = KJ_ASSERT_NONNULL(channel.pendingClose(a.route, a.id));
      // The object goes on. The process asks again for the facet.
      selection.fulfiller->reject(KJ_EXCEPTION(FAILED, "no verified image"));
      read(le(9, 1) + cmd + le(1, 1));
      KJ_REQUIRE(channel.active() == 2 && started == 2 && !channel.detachClosed(a.route));
      KJ_REQUIRE(!parked.poll(wait) && channel.attached(b.route, b.id));
      send(le(7, 1) + le(a.id, 8) + text(a.route.objectName + "/0") + std::string(16, 0));
      kj::mv(parked).wait(wait);
      // A park is an explicit retirement. Its late SELECT gets no
      // image or binding and the other home keeps its channel.
      auto stale = le(++index, 8) + le(74, 8) + le(1, 1);
      send(le(12, 1) + stale + text(a.route.objectName) + text(a.route.uniqueKey) +
          text(a.route.storageId) + le(0, 8) + text(""));
      read(le(9, 1) + stale + le(1, 1));
      KJ_REQUIRE(!running.poll(wait) && !channel.available(a.route) && channel.attached(b.route, b.id));
      auto wrong = a.route;
      wrong.storageId = b.route.storageId;
      KJ_REQUIRE(!channel.idleSinceMs(wrong) && channel.idleSinceMs(a.route).value_or(0) == a.disk.now &&
          !channel.idleSinceMs(b.route) && channel.attached(b.route, b.id));
      KJ_REQUIRE(!channel.detachClosed(wrong) && channel.detachClosed(a.route) &&
          !channel.detachClosed(a.route) && channel.attached(b.route, b.id));

      // B closed while its next request was on the way. With no
      // proposal on that open, verify the same image on a new binding.
      auto& r = b.route;
      auto prior = b.id;
      send(le(7, 1) + le(prior, 8) + text(r.objectName + "/0") + std::string(16, 0));
      b.id = 23;
      auto body = text(r.objectName) + text(r.storageId) + le(0, 8) + text("");
      action(b, 1, text(r.objectName) + text(r.uniqueKey) + text(r.storageId) + le(0, 8) + text(""));
      KJ_REQUIRE(!channel.idleSinceMs(r) && !channel.attached(r, prior) && !channel.attached(r, b.id));
      action(b, 3, {});
      send(le(3, 1) + le(b.id, 8) + text(r.objectName + "/0") + body + std::string(44, 0));
      read(le(7, 1) + le(b.id, 8) + le(0, 1));
      action(b, 4, le(b.id, 8) + le(0, 4));
      KJ_REQUIRE(channel.attached(r, b.id) && started == 3 && !running.poll(wait));
      continue;
    }
    if (!peered && order != PARTNER_CONTINUE) attach(b, 22, {{std::string(64, 'b'), db.object.objectId}, 0}, "red");
    auto attempt = [&](Root& r, uint64_t n) { return le(r.id, 8) + le(n, 8); };
    auto offer = le(512, 4) + le(0, 4) + le(1, 4) + le(1, 4) + le(1, 4);
    if (order == LEASE_LOST) {
      action(b, 5, attempt(b, 1) + offer + le(0, 1));
      leaseNow = LOST;
      send(le(12, 1) + le(++index, 8) + le(a.id + 10, 8) + le(5, 1) + attempt(a, 1) + offer + le(0, 1));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait); }) !=
          kj::none, "went on without the lease");
      continue;
    }
    if (exiting && order < EXIT_LOGGED) {
      // B has received a grant but never settles it. A's command is
      // captured at exit or encounters an actual socket write failure.
      action(b, 5, attempt(b, 1) + offer + le(0, 1));
      if (order == RECOVERY) {
        // Its process can even close the open without a word about the grant.
        send(le(7, 1) + le(b.id, 8) + text(b.route.objectName + "/0") + std::string(16, 0));
      }
      auto command = le(12, 1) + le(++index, 8) + le(a.id + 10, 8) + le(5, 1) +
          attempt(a, 1) + offer + le(1, 1) + le(1234, 8);
      auto frame = le(command.size(), 4) + command;
      if (order == BAD_TAIL) frame += le(8, 4) + std::string(9, 0);
      if (order == RECOVERY) {
        auto outcome = le(12, 1) + le(++index, 8) + le(a.id + 10, 8) + le(8, 1) + attempt(a, 1);
        frame += le(outcome.size(), 4) + outcome;
      }
      if (order == FAILED_SEND) { KJ_SYSCALL(::shutdown(fd[0], SHUT_RD)); }
      KJ_REQUIRE(::write(fd[0], frame.data(), frame.size()) == ssize_t(frame.size()));
      if (order == FAILED_SEND) {
        pipe.ends[0]->shutdownWrite();
        timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
        KJ_REQUIRE(kj::runCatchingExceptions([&] { channel.settleExit(); }) != kj::none,
            "EOF established process exit");
        channel.reaped();
      } else {
        channel.reaped();
        KJ_REQUIRE(kj::runCatchingExceptions([&] { channel.settleExit(); }) != kj::none,
            "settled before consuming the captured tail");
        auto result = kj::runCatchingExceptions([&] {
          timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
        });
        if (order == BAD_TAIL) {
          KJ_REQUIRE(KJ_ASSERT_NONNULL(result).getDescription().contains("short writer command"));
        } else {
          KJ_REQUIRE(result == kj::none);
        }
      }
      // Whether the grant was sent, answered or doubted by SQLite, and
      // whether the reader reached the end: it is not in the log.
      auto& writes = a.guard->writes;
      KJ_REQUIRE(writes.fenced() && !writes.empty() && !b.guard->writes.empty() && !budget->reserve(db, term, 1),
          "released a grant before the process was gone");
      channel.settleExit();
      KJ_REQUIRE(writes.fenced() && writes.empty() && b.guard->writes.empty() &&
          !a.guard->history.current().through && bool(budget->reserve(db, term, 2 * bytes)),
          "a grant without a record outlived its process");
      channel.settleExit();
      KJ_REQUIRE(!budget->reserve(db, term, 2 * bytes + 1), "a second settlement returned the grant again");
      continue;
    }
    // SQLite big-endian checksum vectors for zero-filled pages.
    auto be = [&](uint32_t n) {
      auto value = le(n, 4);
      return std::string(value.rbegin(), value.rend());
    };
    auto frame = [&](uint32_t page, uint32_t count, uint32_t x, uint32_t y) {
      return be(page) + be(count) + std::string(8, 0) + be(x) + be(y) + std::string(512, 0);
    };
    auto ship = [&](Root& r, uint64_t request, uint32_t commits, std::string frames) {
      auto header = be(0x377f0683) + be(3007000) + be(512) + std::string(12, 0) + be(0x1604cad7) + be(0xbcdda490);
      send(le(2, 1) + le(r.id, 8) + le(request, 8) + text(r.route.objectName + "/0") +
          text(r.route.objectName) + text(r.route.storageId) + le(0, 8) + text("") +
          le(1, 8) + le(0, 8) + le(512, 4) + le(1, 4) + le(frames.size() / bytes, 4) + le(commits, 4) +
          std::string(24, 0) + le(1, 1) + header + frames);
      timer.timeoutAfter(kj::SECONDS, kj::mv(r.disk.started.promise)).wait(wait);
    };
    auto commit = [&](Root& r, uint64_t request) {
      auto alarm = &r == &a ? le(1, 1) + le(childFirst ? 0 : 1234, 8) : le(0, 1);
      action(r, 5, attempt(r, 1) + offer + alarm);
      action(r, 6, attempt(r, 1));
      ship(r, request, 1, frame(1, 1, 0xee24d765, 0xf2c5e6da));
    };
    auto lost = [&](uint64_t id, uint64_t request, const WriterRoute& route) {
      send(le(8, 1) + le(id, 8) + le(request, 8) + text(route.objectName + "/0") + le(42, 8));
    };
    auto ack = [&](uint64_t request, uint8_t status) { read(le(1, 1) + le(request, 8) + le(status, 1)); };
    // One write without its confirmation closes the whole object.
    auto closing = [&](Root& r) { read(le(11, 1) + le(r.id, 8)); };
    if (order == REFUSE_CONFIRM) {
      // The runtime can gate the second HTTP call behind a pending
      // confirmation. Put SELECT directly on the same writer channel
      // to force the overlap, without letting that commit land first.
      commit(a, 31);
      delayed = true;
      auto cmd = le(++index, 8) + le(73, 8) + le(1, 1);
      send(le(12, 1) + cmd + text(a.route.objectName) + text(a.route.uniqueKey) +
          text(a.route.storageId) + le(7, 4) + le(0, 4) + text("page"));
      action(b, 10, text("other"));
      KJ_REQUIRE(selection.fulfiller->isWaiting() && a.guard->history.writesPending());
      limit.fulfiller->fulfill();
      read(le(11, 1) + le(a.id, 8));
      read(le(9, 1) + cmd + le(1, 1));
      KJ_REQUIRE(!selection.fulfiller->isWaiting() && a.guard->history.writesPending());
      // The selection itself has gone away. A stale parking marker
      // must not admit a new request before this open's CLOSE.
      auto pendingClose = KJ_ASSERT_NONNULL(channel.pendingClose(a.route, a.id + 1));
      KJ_REQUIRE(!pendingClose.poll(wait));
      a.disk.landed.fulfiller->fulfill();
      ack(31, 0);
      KJ_REQUIRE(a.stream->owner().confirmedThrough(db, term) == 1 && confirmations == 1 &&
          a.guard->history.current().through == 1 && !a.guard->history.writesPending());
      KJ_REQUIRE(!pendingClose.poll(wait));
      auto reload = channel.closed(a.route);
      KJ_REQUIRE(!reload.poll(wait));
      a.disk.admitting = false;
      send(le(7, 1) + le(a.id, 8) + text(a.route.objectName + "/0") + std::string(16, 0));
      timer.timeoutAfter(kj::SECONDS, kj::mv(pendingClose)).wait(wait);
      KJ_REQUIRE(kj::mv(reload).wait(wait) && !channel.available(a.route));
      action(b, 10, text("other"));
      KJ_REQUIRE(channel.attached(b.route, b.id) && !channel.failed());
      continue;
    }
    if (order == EOF_CONFIRM) {
      auto previous = publish(a);
      commit(a, 31);
      pipe.ends[0]->shutdownWrite();
      auto until = timer.now() + kj::SECONDS;
      while (!channel.failed()) {
        KJ_REQUIRE(timer.now() < until);
        timer.afterDelay(kj::MILLISECONDS).wait(wait);
      }
      KJ_REQUIRE(!running.poll(wait) && a.guard->history.writesPending());
      sealedRoot(a);
      a.disk.landed.fulfiller->fulfill();
      timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
      KJ_REQUIRE(a.stream->owner().confirmedThrough(db, term) == 1 &&
          a.guard->history.current().through == 1 && !a.guard->history.writesPending());
      continue;
    }
    auto close = [&](Root& r) {
      send(le(7, 1) + le(r.id, 8) + text(r.route.objectName + "/" + std::to_string(r.route.facet)) + std::string(16, 0));
    };
    if (order == FACET_IDLE) {
      // The child closes the object and its facet, the object first. Each
      // opens again when it is used, without a look at the names.
      attach(leaf, 24, {db.object, 1}, "blue");
      close(a);
      action(b, 10, text("other"));
      auto closing = KJ_ASSERT_NONNULL(channel.pendingClose(a.route, 0));
      KJ_REQUIRE(!closing.poll(wait) && !channel.canReopen(a.route), "went on before the facet had closed");
      close(leaf);
      kj::mv(closing).wait(wait);
      KJ_REQUIRE(channel.canReopen(a.route) && channel.pendingClose(a.route, 0) == kj::none);
      a.id = 25;
      open(a);
      leaf.id = 26;
      open(leaf);
      KJ_REQUIRE(!selected && channel.attached(a.route, a.id) && channel.attached(leaf.route, leaf.id));
      // A facet that cannot open its file closes the object at once. The
      // next request then reads all of it from the store.
      close(leaf);
      leaf.id = 27;
      auto& r = leaf.route;
      auto body = text(r.objectName) + text(r.uniqueKey) + text(r.storageId) + le(7, 4) + le(0, 4) + text("page");
      action(leaf, 1, body);
      send(le(13, 1) + le(leaf.id + 10, 8));
      read(le(11, 1) + le(a.id, 8));
      auto cmd = le(++index, 8) + le(73, 8) + le(1, 1);
      send(le(12, 1) + cmd + body);
      read(le(9, 1) + cmd + le(1, 1));
      close(a);
      action(b, 10, text("other"));
      KJ_REQUIRE(!channel.canReopen(a.route) && channel.detachClosed(a.route) && channel.detachClosed(r));
      KJ_REQUIRE(channel.attached(b.route, b.id) && !running.poll(wait));
      continue;
    }
    if (order == FACET_RELOAD) {
      // A second facet takes too long to open. The child closes the whole
      // tree. The next request opens the object and its first facet again.
      attach(leaf, 24, {db.object, 1}, "blue");
      delayed = true;
      auto cmd = le(++index, 8) + le(73, 8) + le(1, 1);
      auto& r = a.route;
      send(le(12, 1) + cmd + text(r.objectName) + text(r.uniqueKey) + text(r.storageId) + le(8, 4) + le(0, 4) + text("late"));
      action(b, 10, text("other"));
      KJ_REQUIRE(selected == 1);
      limit.fulfiller->fulfill();
      read(le(11, 1) + le(a.id, 8));
      read(le(9, 1) + cmd + le(1, 1));
      delayed = false;
      auto reload = channel.closed(r);
      KJ_REQUIRE(!reload.poll(wait));
      close(leaf);
      close(a);
      KJ_REQUIRE(timer.timeoutAfter(kj::SECONDS, kj::mv(reload)).wait(wait), "the object was not asked to close");
      KJ_REQUIRE(channel.canReopen(r) && !channel.available(leaf.route) && !running.poll(wait));
      continue;
    }
    if (order == SLOW_COPY || order == EOF_COPY) {
      auto& r = a.route;
      send(le(7, 1) + le(a.id, 8) + text(r.objectName + "/0") + std::string(16, 0));
      delayed = true;
      auto cmd = le(++index, 8) + le(73, 8) + le(1, 1);
      send(le(12, 1) + cmd + text(r.objectName) + text(r.uniqueKey) + text(r.storageId) + le(0, 8) + text(""));
      action(b, 10, text("other"));
      KJ_REQUIRE(!copying.expired());
      if (order == EOF_COPY) {
        pipe.ends[0]->shutdownWrite();
        timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
        KJ_REQUIRE(channel.failed() && !channel.available(r) && !limit.fulfiller->isWaiting() && copying.expired());
        continue;
      }
      limit.fulfiller->fulfill();
      read(le(9, 1) + cmd + le(1, 1));
      KJ_REQUIRE(!running.poll(wait) && channel.active() == 1 && channel.attached(b.route, b.id));
      auto pending = KJ_ASSERT_NONNULL(channel.pendingClose(r, 0));
      KJ_REQUIRE(copying.expired(), "waiting for the copy retained its commit receipt");
      KJ_REQUIRE(!pending.poll(wait), "new installation raced the cancelled copy");
      copy.fulfiller->fulfill();
      timer.timeoutAfter(kj::SECONDS, kj::mv(pending)).wait(wait);
      KJ_REQUIRE(channel.detachClosed(r));
      continue;
    }
    if (order == WRITTEN_CLOSE || order == CHANGED_FILE || order == PARTNER_CONTINUE) {
      // Finish a real commit, then put SELECT directly behind CLOSE.
      // The empty image used at the first ATTACH is now obsolete.
      commit(a, 31);
      a.disk.landed.fulfiller->fulfill();
      ack(31, 0);
      auto& r = a.route;
      auto& guard = *a.guard;
      KJ_REQUIRE(guard.history.current().through == 1);
      if (order == WRITTEN_CLOSE || order == CHANGED_FILE) {
        // The same file goes on: one commit of one page in frame one of its
        // WAL. The new open counts its attempts from one again.
        close(a);
        action(b, 10, text("other"));
        KJ_REQUIRE(!channel.available(r) && channel.canReopen(r));
        auto prior = a.id;
        a.id = 23;
        auto cmd = le(++index, 8) + le(a.id + 10, 8) + le(1, 1);
        auto storage = text(r.storageId) + le(0, 8) + text("");
        send(le(12, 1) + cmd + text(r.objectName) + text(r.uniqueKey) + storage);
        read(le(9, 1) + cmd + le(0, 1) + db.object.namespaceId + db.object.objectId + le(0, 4) + le(prior, 8) +
            le(1, 8) + le(512, 4) + le(1, 4) + le(1, 4) + std::string(8, 0) + be(0xee24d765) + be(0xf2c5e6da));
        if (order == CHANGED_FILE) {
          // Only this object goes back to the store. The channel stays.
          action(a, 2, le(1, 4) + std::string(512, 1), 1);
          KJ_REQUIRE(!channel.detachClosed(r));
          send(le(13, 1) + le(a.id + 10, 8));
          action(b, 10, text("other"));
          KJ_REQUIRE(!channel.available(r) && !channel.canReopen(r) && channel.detachClosed(r) && !running.poll(wait));
          continue;
        }
        action(a, 2, le(1, 4) + std::string(512, 0));
        action(a, 3, {});
        send(le(3, 1) + le(a.id, 8) + text(r.objectName + "/0") + text(r.objectName) + storage +
            std::string(8, 0) + le(1, 4) + std::string(32, 0));
        read(le(7, 1) + le(a.id, 8) + le(0, 1));
        action(a, 4, le(a.id, 8) + le(1, 4) + be(0x377f0683) + be(3007000) + be(512) + std::string(12, 0) +
            be(0x1604cad7) + be(0xbcdda490));
        KJ_REQUIRE(channel.attached(r, a.id) && !channel.canReopen(r) && !running.poll(wait));
        action(a, 5, attempt(a, 1) + le(512, 4) + le(1, 4) + le(1, 4) + le(2, 4) + le(1, 4) + le(0, 1));
        action(a, 6, attempt(a, 1));
        a.disk.landed = kj::newPromiseAndFulfiller<void>();
        a.disk.started = kj::newPromiseAndFulfiller<void>();
        a.disk.continuing = true;
        send(le(2, 1) + le(a.id, 8) + le(32, 8) + text(r.objectName + "/0") +
            text(r.objectName) + text(r.storageId) + le(0, 8) + text("") +
            le(1, 8) + le(0, 8) + le(512, 4) + le(2, 4) + le(1, 4) + le(1, 4) +
            std::string(24, 0) + le(0, 1) + frame(1, 1, 0x9b0a0907, 0x2cdcf716));
        timer.timeoutAfter(kj::SECONDS, kj::mv(a.disk.started.promise)).wait(wait);
        a.disk.landed.fulfiller->fulfill();
        ack(32, 0);
        KJ_REQUIRE(guard.history.current().through == 2 && confirmations == 2 && !guard.history.writesPending());
        continue;
      }
      FileKey cut{db, {File::CUT, 1, 1, term}};
      std::vector<ListedObject> listing{{key(cut)},
          {key(FileKey{db, {File::SMALL_LOG, 1, 1, term}}), 1, "\"v\"", 512}};
      std::ranges::sort(listing, {}, &ListedObject::key);
      auto page = ltx::pageChecksum(1, std::string(512, 0));
      auto sum = ltx::databaseChecksum(512, std::vector<uint64_t>{page});
      auto history = std::get<VerifiedHistory>(VerifiedHistory::resolve(db, listing, [&](auto&, auto&) {
        return AppliedFile{{true, 0, sum, sum}, 512, 1, 1};
      }));
      RecoveredImage recovered{{1, sum, 512, 1}, {512, {page}}};
      NodeImage image{std::make_shared<ReplayResult>(history, recovered, ReplayFd{}),
          a.holder, cut.file, a.winner, bucket, [] { return true; }, [] { return true; }};
      image.ownsWriter = [&](SizeHistory& h, OwnerLog& log) {
        return &h == &a.stream->sizes() && &log == &a.stream->owner();
      };
      if (order == PARTNER_CONTINUE) {
        // Keep the very same child, binding, SQLite open and WAL. Its
        // next frame has no header and depends on frame one's checksum.
        kj::evalLast([] {}).wait(wait);
        KJ_REQUIRE(!channel.canContinue(r));
        a.disk.admitting = false;
        KJ_REQUIRE(channel.canContinue(r));
        channel.preserve(r, {std::make_shared<int>(1), sum, "definition-1"});
        auto kept = channel.preserved(r, false);
        KJ_REQUIRE(kept && kept->definition == "definition-1" &&
            !channel.attached(r, a.id));
        unsigned parked = 0;
        auto inspect = [&](const TermRecord& held) {
          KJ_REQUIRE(held == a.winner);
          ++parked;
          return false;
        };
        KJ_REQUIRE(channel.closePreserved(inspect) && parked == 1);
        Term next{2};
        b.disk.continuing = true;
        b.winner = a.winner;
        b.winner.number = 2;
        b.winner.nonce = std::string(32, 'e');
        b.holder = std::make_shared<ShardOpenings>(b.winner.shard, 1024, term);
        b.holder->answered(cut, term);
        b.holder->partnersChanged(term, next);
        auto policy = writerPolicy({db.object.namespaceId, "blue", state::NamespaceRegistration::CLASS, 1024, 1});
        b.stream = std::make_unique<OwnerStream>(history, b.winner, std::nullopt, *b.holder, objects,
            bucket, b.disk, *budget, defaultPendingLimits(1000), policy, PublicationHooks{}, recovered, listing);
        auto ledger = cut;
        ledger.file.term = next;
        b.guard = std::make_unique<GuardedWrite>(history, ledger, *b.holder, *b.stream, policy, wait, "blue", false);
        image.winner = b.winner;
        image.holder = b.holder;
        image.ownsWriter = [&](SizeHistory& h, OwnerLog& log) {
          return &h == &b.stream->sizes() && &log == &b.stream->owner();
        };
        auto install = [&] {
          channel.registerWriter(r, image, b.guard->writes, b.guard->history, b.guard->sizes, b.stream->owner());
        };
        ++image.winner.owner.nodeEpoch;
        KJ_REQUIRE(kj::runCatchingExceptions(install) != kj::none);
        image.winner = b.winner;
        install();
        KJ_REQUIRE(channel.active() == 1 && channel.attached(r, a.id));
        KJ_REQUIRE(channel.closePreserved(inspect) && parked == 1);
        auto second = le(512, 4) + le(1, 4) + le(1, 4) + le(2, 4) + le(1, 4);
        action(a, 5, attempt(a, 2) + second + le(0, 1));
        action(a, 6, attempt(a, 2));
        send(le(2, 1) + le(a.id, 8) + le(32, 8) + text(r.objectName + "/0") +
            text(r.objectName) + text(r.storageId) + le(0, 8) + text("") +
            le(1, 8) + le(0, 8) + le(512, 4) + le(2, 4) + le(1, 4) + le(1, 4) +
            std::string(24, 0) + le(0, 1) + frame(1, 1, 0x9b0a0907, 0x2cdcf716));
        timer.timeoutAfter(kj::SECONDS, kj::mv(b.disk.started.promise)).wait(wait);
        b.disk.landed.fulfiller->fulfill();
        ack(32, 0);
        KJ_REQUIRE(b.guard->history.current().through == 2 && guard.history.current().through == 1);
        continue;
      }
    }
    if (order == FACET_CLEAR) {
      action(a, 10, text("busy"), 1);
      action(a, 10, text("Cold/leaf"));
      KJ_REQUIRE(deleted == std::vector<std::string>{"Cold/leaf"});
      auto begin = [&] {
        auto ticket = le(++index, 8);
        action(a, 11, ticket);
        return ticket;
      };
      action(a, 13, begin());
      auto first = begin();
      action(a, 12, attempt(a, 1) + offer + le(0, 1) + first);
      action(a, 7, attempt(a, 1));
      auto second = begin();
      KJ_REQUIRE(cancelled == 2 && a.guard->history.current().through == 0);
      action(a, 12, attempt(a, 2) + offer + le(0, 1) + second);
      action(a, 6, attempt(a, 2));
      ship(a, 31, 1, frame(1, 1, 0xee24d765, 0xf2c5e6da));
      a.disk.landed.fulfiller->fulfill();
      timer.timeoutAfter(kj::SECONDS, kj::mv(sealing.promise)).wait(wait);
      // Another binding can answer before the clear's permanent marks.
      action(b, 10, text("other"));
      KJ_REQUIRE(deleted.back() == "other" && !running.poll(wait));
      sealed.fulfiller->fulfill();
      ack(31, 0);
      KJ_REQUIRE(confirmations == 1 && !failures && !refusals);
      pipe.ends[0]->shutdownWrite();
      kj::mv(running).wait(wait);
      continue;
    }
    if (order == LATE_CLEAR) {
      // Commit 1 is ordinary, commit 2 clears the root. The batch reply
      // times out. The clear finishes only when the confirmed position
      // reaches commit 2, with no new request and no change to the reply.
      action(a, 5, attempt(a, 1) + le(512, 4) + le(0, 4) + le(2, 4) + le(1, 4) + le(2, 4) + le(0, 1));
      action(a, 6, attempt(a, 1));
      auto ticket = le(++index, 8);
      action(a, 11, ticket);
      action(a, 12, attempt(a, 2) + le(512, 4) + le(2, 4) + le(1, 4) + le(3, 4) + le(1, 4) + le(0, 1) + ticket);
      action(a, 6, attempt(a, 2));
      ship(a, 31, 2, frame(1, 0, 0x3f45aca0, 0xa81a1bf8) + frame(2, 2, 0x492b2756, 0x7c99352a) +
          frame(1, 1, 0x2b966bf9, 0x1b17ab1d));
      a.disk.now = 1000;
      a.disk.expired.fulfiller->fulfill();
      closing(a);
      ack(31, 255);
      KJ_REQUIRE(late.has_value() && !cleared && !cancelled && failures == 1 && channel.unconfirmed(a.route),
          "an unconfirmed clear was dropped, cancelled or finished early");
      auto& log = a.stream->owner();
      auto answer = [&](uint64_t through) {
        capnp::MallocMessageBuilder message;
        auto p = message.initRoot<rpc::Position>();
        writeDataPosition(p, db, 3, term, through);
        log.confirm("p", p.asReader());
      };
      answer(1);
      KJ_REQUIRE(!late->poll(wait) && !cleared, "a clear finished before its own commit was confirmed");
      answer(2);
      kj::mv(*late).wait(wait);
      KJ_REQUIRE(cleared == 1 && !cancelled && !confirmations && failures == 1 && channel.unconfirmed(a.route),
          "the late confirmation did not finish the clear exactly once");
      pipe.ends[0]->shutdownWrite();
      kj::mv(running).wait(wait);
      continue;
    }
    if (order == EXIT_LOGGED) {
      // The first commit is in the log, its flush still under way. The
      // process reported a second one without its frames and has the grant
      // for a third. It ends there.
      auto settle = [&](uint32_t n, uint32_t before, uint32_t after, uint32_t first, uint32_t count) {
        action(a, 5, attempt(a, n) + le(512, 4) + le(before, 4) + le(after, 4) +
            le(first, 4) + le(count, 4) + le(0, 1));
        if (n != 3) action(a, 6, attempt(a, n));
      };
      settle(1, 0, 2, 1, 2);
      ship(a, 31, 1, frame(1, 0, 0x3f45aca0, 0xa81a1bf8) + frame(2, 2, 0x492b2756, 0x7c99352a));
      settle(2, 2, 1, 3, 1);
      settle(3, 1, 1, 4, 1);
      channel.reaped();
      KJ_REQUIRE(!running.poll(wait) && kj::runCatchingExceptions([&] { channel.settleExit(); }) != kj::none,
          "settled the exit with a delivery outstanding");
      a.disk.landed.fulfiller->fulfill();
      timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
      auto& history = a.guard->history;
      auto& writes = a.guard->writes;
      KJ_REQUIRE(!writes.empty() && history.current().through == 2 && !budget->reserve(db, term, 1));
      channel.settleExit();
      KJ_REQUIRE(writes.empty() && a.stream->owner().confirmedThrough(db, term) == 1 &&
          history.current().through == 1 && history.current().pageCount == 2 && !history.writesPending() &&
          a.guard->growth.databaseBytes(db) == 1024, "the size did not return to the end of the log");
      KJ_REQUIRE(a.stream->owner().unuploaded(0, 3).size() == 1 && bool(budget->reserve(db, term, 2 * bytes)) &&
          !budget->reserve(db, term, 2 * bytes + 1), "lost a logged commit or kept another's reservation");
      continue;
    }
    if (order == EXIT_CLEAR || order == EXIT_CLEAR_LOGGED) {
      // The process ends in deleteAll(), once with nothing but the ticket
      // and once with the commit in the log, its confirmation still open.
      auto ticket = le(++index, 8);
      action(a, 11, ticket);
      if (order == EXIT_CLEAR_LOGGED) {
        action(a, 12, attempt(a, 1) + offer + le(0, 1) + ticket);
        action(a, 6, attempt(a, 1));
        ship(a, 31, 1, frame(1, 1, 0xee24d765, 0xf2c5e6da));
        // A failed reader leaves the delivery behind. The commit is logged.
        auto broken = le(8, 4) + std::string(9, 0);
        pipe.ends[0]->write(kj::arrayPtr(broken.data(), broken.size()).asBytes()).wait(wait);
        KJ_REQUIRE(kj::runCatchingExceptions([&] {
          timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
        }) != kj::none);
        channel.reaped();
      } else {
        channel.reaped();
        timer.timeoutAfter(kj::SECONDS, kj::mv(running)).wait(wait);
      }
      KJ_REQUIRE(!late && !cleared && !cancelled);
      channel.settleExit();
      KJ_REQUIRE(late.has_value(), "nobody ends the clear");
      if (order == EXIT_CLEAR_LOGGED) {
        KJ_REQUIRE(!late->poll(wait) && !cleared && !cancelled, "ended a clear before its commit was confirmed");
        a.disk.landed.fulfiller->fulfill();
        timer.timeoutAfter(kj::SECONDS, kj::mv(sealing.promise)).wait(wait);
        sealed.fulfiller->fulfill();
      }
      kj::mv(*late).wait(wait);
      KJ_REQUIRE(cleared == (order == EXIT_CLEAR_LOGGED) && cancelled == (order == EXIT_CLEAR),
          "ended the clear the other way");
      continue;
    }
    if (order == LATE_PARTNER) {
      // Two settled commits, one timed-out reply. The first position
      // needs two pages. The shrink can release one only at position 2.
      auto settle = [&](uint32_t n, uint32_t before, uint32_t after, uint32_t first, uint32_t count) {
        action(a, 5, attempt(a, n) + le(512, 4) + le(before, 4) + le(after, 4) +
            le(first, 4) + le(count, 4) + le(0, 1));
        action(a, 6, attempt(a, n));
      };
      settle(1, 0, 2, 1, 2);
      settle(2, 2, 1, 3, 1);
      ship(a, 31, 2, frame(1, 0, 0x3f45aca0, 0xa81a1bf8) + frame(2, 2, 0x492b2756, 0x7c99352a) +
          frame(1, 1, 0x2b966bf9, 0x1b17ab1d));
      a.disk.now = 1000;
      a.disk.expired.fulfiller->fulfill();
      closing(a);
      ack(31, 255);
      auto& log = a.stream->owner();
      auto answer = [&](uint64_t through) {
        capnp::MallocMessageBuilder message;
        auto p = message.initRoot<rpc::Position>();
        writeDataPosition(p, db, 3, term, through);
        log.confirm("p", p.asReader());
      };
      // Closed, it waits for its log alone and then opens the same file.
      // Neither needs the store or another process.
      close(a);
      KJ_REQUIRE(!running.poll(wait) && !channel.available(a.route));
      KJ_REQUIRE(channel.settling(a.route) && !channel.canReopen(a.route) && !channel.unconfirmed(a.route));
      Database sibling{db.object, 1};
      auto& history = a.guard->history;
      auto reserve = [&] { return a.guard->sizes.siblingReserve(sibling); };
      KJ_REQUIRE(a.disk.pending && history.writesPending() && reserve() == 512 && log.pending().count == 2);
      answer(1);
      KJ_REQUIRE(a.disk.pending && history.writesPending() && reserve() == 512 && log.confirmedThrough(db, term) == 1);
      answer(2);
      answer(1);  // A delayed prefix must not restore the reserve.
      KJ_REQUIRE(!confirmations && failures == 1 && !refusals, "the process received one timeout");
      KJ_REQUIRE(!a.disk.pending && log.confirmedThrough(db, term) == 2 && !history.writesPending() && reserve() == 0,
          "late partner confirmation left a pending shrink");
      KJ_REQUIRE(!budget->reserve(db, term, 1) && log.unuploaded(0, 2).size() == 2,
          "late confirmation retired the upload");
      KJ_REQUIRE(!channel.settling(a.route) && !channel.unconfirmed(a.route),
          "the next request is still refused after the write has its confirmation");
      KJ_REQUIRE(channel.canReopen(a.route) && channel.detachClosed(a.route) &&
          channel.ready() && !channel.failed(), "a closed object still holds the shared process");
      PartnerView lostPeer{{a.winner.owner, {"p", 2}}, {{"p", false, false, 101}}, true, 100};
      PartnerRefresh<PartnerView> partners{a.winner, 1024, [&]() -> PartnerView& { return lostPeer; },
          [&](auto& visit) { visit(history); }};
      auto view = partners.refreshPartners(a.winner, lostPeer);
      KJ_REQUIRE(planPartners(a.winner, lostPeer).change == PartnerChange::REPLACE &&
          !view.writesPending && planPartners(a.winner, view).change == PartnerChange::KEEP,
          "silent partner replaced with no pending writes");
      pipe.ends[0]->shutdownWrite();
      kj::mv(running).wait(wait);
      continue;
    }
    auto pinned = publish(a);
    auto unaffected = publish(b);
    commit(a, 31);
    lost(a.id, 31, b.route);
    lost(a.id, 32, a.route);
    lost(99, 31, a.route);
    lost(b.id, 31, b.route);
    KJ_REQUIRE(!running.poll(wait) && channel.attached(a.route, a.id) && channel.attached(b.route, b.id));
    if (childFirst) {
      lost(a.id, 31, a.route);
      closing(a);
    } else {
      a.disk.now = 1000;
      a.disk.expired.fulfiller->fulfill();
      closing(a);
      ack(31, 255);
    }
    sealedRoot(a);
    KJ_REQUIRE(bool(ObjectActivation::claim(b.activation, "installed")));
    commit(b, 32);
    KJ_REQUIRE(channel.unconfirmed(a.route) && !channel.attached(a.route, a.id) &&
        channel.attached(b.route, b.id) && !channel.unconfirmed(b.route));
    b.disk.landed.fulfiller->fulfill();
    ack(32, 0);
    KJ_REQUIRE(a.stream->owner().pending().count == 1 && a.guard->history.writesPending() &&
        !b.stream->owner().pending().count && !b.guard->history.writesPending() && !budget->reserve(db, term, 1));
    a.disk.landed.fulfiller->fulfill();
    if (childFirst) ack(31, 255);
    lost(a.id, 31, a.route);
    action(a, 9, le(a.id, 8) + le(1, 8) + le(512, 4) + le(1, 4) + std::string(16, 0), 1);
    KJ_REQUIRE(!running.poll(wait) && channel.ready() && channel.attached(b.route, b.id));
    auto rows = a.stream->owner().unuploaded(0, 2);
    KJ_REQUIRE(rows.size() == 1 && rows.front().number == 1 &&
        rows.front().payload.frames.size() == bytes && !budget->reserve(db, term, 1) &&
        rows.front().payload.alarmDueUnixMs == (childFirst ? 0 : 1234));
    KJ_REQUIRE(!a.guard->history.writesPending() && channel.unconfirmed(a.route),
        "a late local flush must settle the history without reviving the request");
    auto other = b.stream->owner().unuploaded(0, 1);
    KJ_REQUIRE(other.size() == 1 && !other.front().payload.alarmDueUnixMs);
    a.stream->owner().uploaded({db, {File::SMALL_LOG, 1, 1, term}});
    KJ_REQUIRE(!budget->reserve(db, term, bytes + 1) && bool(budget->reserve(db, term, bytes)));
    // New capacity cannot make the failed opening eligible again.
    action(a, 5, attempt(a, 2) + le(512, 4) + le(1, 4) + le(1, 4) + le(2, 4) + le(1, 4) + le(0, 1), 1);
    // The ACK on the socket need not have reached the child's session
    // before its deadline. Only the matching delivery can report a loss.
    lost(b.id, 31, b.route);
    KJ_REQUIRE(!running.poll(wait) && channel.attached(b.route, b.id));
    lost(b.id, 32, b.route);
    closing(b);
    KJ_REQUIRE(!running.poll(wait) && channel.unconfirmed(b.route));
    pipe.ends[0]->shutdownWrite();
    kj::mv(running).wait(wait);
  }
}
}  // namespace coworkerd::data::probe
