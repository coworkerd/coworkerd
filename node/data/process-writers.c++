#include "process-writers.h"
#include <bit>
#include <set>
#include <sys/ioctl.h>
#include <sys/socket.h>

namespace coworkerd::data {
namespace {
constexpr uint32_t REVISION = 7;
constexpr uint8_t SNAPSHOT = 10, SNAPSHOT_REPLY = 14;
constexpr uint32_t SNAPSHOT_BATCH_BYTES = 128u << 10;
// ThreadedWalLog distinguishes this from a precommit refusal. A timed
// out request can still be published by the original owner.
constexpr uint8_t ACK_TIMEOUT = 255;
enum class Action: uint8_t {
  SELECT = 1, PAGES, VERIFIED, ATTACH, PROPOSE, COMMITTED, ROLLED_BACK,
  RECOVERY_REQUIRED, RECORD, DELETE_FACET, BEGIN_CLEAR, PROPOSE_CLEAR, CANCEL_CLEAR
};

bool proposalAction(Action op) {
  return op == Action::PROPOSE || op == Action::PROPOSE_CLEAR;
}

struct Input {
  std::string_view rest;
  std::string_view take(size_t size) {
    KJ_REQUIRE(size <= rest.size(), "short writer message");
    auto result = rest.substr(0, size);
    rest.remove_prefix(size);
    return result;
  }
  uint64_t read(size_t width) {
    uint64_t value = 0;
    auto bytes = take(width);
    for (auto i = width; i; --i) value = value * 256 + uint8_t(bytes[i - 1]);
    return value;
  }
  uint8_t byte() { return read(1); }
  uint32_t word() { return read(4); }
  uint64_t id() { return read(8); }
  std::string text() { return std::string(take(read(2))); }
  void end() const { KJ_REQUIRE(rest.empty(), "long writer message"); }
};
struct Output {
  std::string bytes;
  void put(uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i) bytes.push_back(char(value >> (8 * i)));
  }
  void byte(uint8_t value) { put(value, 1); }
  void word(uint32_t value) { put(value, 4); }
  void id(uint64_t value) { put(value, 8); }
};

uint8_t status(admission::Answer result) {
  switch (result) {
    case admission::Answer::ACCEPT: return 0;
    case admission::Answer::OBJECT_SIZE: return 3;
    case admission::Answer::QUOTA: return 4;
    default: return 1;
  }
}
}  // namespace

struct ProcessWriters::Slot {
  // Destroy after the receiver and all references into its ledger.
  std::optional<Continuation> preserved;
  bool rebound = false;
  // A socket send can outlive the mapping, even on cancellation.
  std::shared_ptr<const uint8_t> activity = std::make_shared<const uint8_t>();
  WriterRoute route;
  NodeImage image;
  OwnerWrites& writes;
  SizeHistory& history;
  ObjectSize& sizes;
  OwnerLog& owner;
  WriterAdmission gate;
  std::function<void()> beforeProposal;
  kj::Own<kj::PromiseFulfiller<void>> attached;
  Reports reports;
  std::optional<uint64_t> proposedAlarm;
  uint64_t binding = 0, open = 0, last = 0;
  uint32_t next = 1, frames = 0;
  std::optional<uint64_t> closedAt;
  bool verified = false, closed = false, unconfirmed = false;
  bool openingFacet = false, reopening = false, abandoned = false;
  struct Retirement {
    kj::PromiseFulfillerPair<void> done = kj::newPromiseAndFulfiller<void>();
    kj::ForkedPromise<void> closed = kj::mv(done.promise).fork();
  };
  std::optional<Retirement> retirement, reload;
  std::optional<kj::ForkedPromise<void>> copying;
  struct Clear {
    uint64_t ticket;
    FinishClear finish;
    std::optional<WriteAttempt> attempt;
    uint64_t through = 0;
  };
  std::optional<Clear> clear;
  // Nobody waits for the clear any more. Once its commit is in the log it
  // is never withdrawn (4.3), and the subtree stays closed until the
  // confirmed position reaches it. A commit that is not there did not happen.
  void leaveClear(bool logged) {
    auto late = std::move(*clear);
    clear.reset();
    auto& db = history.current();
    reports.lateClear(finishLate(logged ? owner.reached(db.database, db.term, late.through) :
        kj::Promise<void>(kj::READY_NOW), std::move(late.finish), logged));
  }
  // The coroutine keeps the callback until its promise has settled.
  static kj::Promise<void> finishLate(kj::Promise<void> settled, FinishClear finish, bool confirmed) {
    co_await settled;
    co_await finish(confirmed);
  }
  kj::Own<WriterFrames> receiver;

  Slot(WriterRoute route, NodeImage image, OwnerWrites& writes, SizeHistory& history,
      ObjectSize& sizes, OwnerLog& owner, std::function<void()> beforeProposal,
      kj::Own<kj::PromiseFulfiller<void>> attached, Reports reports)
      : route(std::move(route)), image(std::move(image)), writes(writes), history(history),
        sizes(sizes), owner(owner), gate(writes), beforeProposal(std::move(beforeProposal)),
        attached(kj::mv(attached)), reports(std::move(reports)) {}

  void seal() const { if (reports.activation) reports.activation->seal(); }
  const Database& database() const { return image.image->history.database(); }

  void select(Output& out) {
    auto& db = database();
    auto at = start();
    KJ_REQUIRE(image.writerCurrent() && !*image.writerBound && !closed &&
        (!at.wal || at.wal->storageId == route.storageId));
    out.bytes += db.object.namespaceId;
    out.bytes += db.object.objectId;
    out.word(db.number);
    out.id(at.wal ? at.wal->openId : 0);
    out.id(at.through);
    out.word(at.pageSize);
    out.word(at.pageCount);
    frames = at.wal ? at.wal->frames : 0;
    out.word(frames);
    auto end = at.wal ? at.wal->end : decltype(at.wal->end){};
    out.bytes.append(reinterpret_cast<const char*>(end.data()), end.size());
  }

  // Where this open starts: at the image that was installed for it, or
  // where the open before it left the same file.
  NodeImage::LocalEnd start() const {
    if (image.local) return *image.local;
    auto& base = image.image->recovered.database;
    return {base.through, base.pageSize, base.pageCount, {}};
  }

  // The file ends where the log does, if the last frame that the kernel
  // shipped is the last commit. Without a commit it is as it was opened.
  std::optional<NodeImage::LocalEnd> end() const {
    auto& size = history.current();
    auto& wal = image.delivered->last();
    if (size.through != (wal ? wal->through : start().through)) return {};
    return NodeImage::LocalEnd{size.through, size.pageSize, size.pageCount, wal};
  }

  // False if the file that the object left here is not as it left it.
  bool verifyPages(Input& in) {
    auto meta = start();
    auto& sums = owner.pageChecksums();
    auto width = meta.pageSize;
    KJ_REQUIRE(!verified && in.word() == next && width &&
        !in.rest.empty() && in.rest.size() <= (256u << 10) && in.rest.size() % width == 0);
    auto lock = 0x40000000u / width + 1;
    while (!in.rest.empty()) {
      KJ_REQUIRE(next <= meta.pageCount && next != lock);
      if (ltx::pageChecksum(next, in.take(width)) != sums.at(next - 1)) {
        KJ_REQUIRE(image.local.has_value(), "kernel reopened a different page");
        return false;
      }
      if (++next == lock) ++next;
    }
    return true;
  }

  void attach(Input& in) {
    KJ_REQUIRE(verified && open && receiver.get() == nullptr && in.id() == open && in.word() == frames);
    ShipperOpen input{open, database(), route.objectName, route.storageId, image.facet};
    input.local = ShipperOpen::Local{route.facet, route.parent};
    if (frames) {
      auto& tip = *image.local->wal;
      input.prepared.emplace(ShipperOpen::Prepared{tip.pageSize, frames, std::string(in.take(32)),
          std::string(reinterpret_cast<const char*>(tip.end.data()), tip.end.size())});
    }
    in.end();
    receiver = WriterFrames::bind(image, std::move(input), writes, history, sizes, owner);
    if (reports.observedAlarm) reports.observedAlarm->attach(history.current().through);
    if (reports.beginMaintenance) reports.beginMaintenance();
  }

  void checkDeliveryBytes(uint64_t queued, uint64_t bytes) const {
    auto pending = receiver->pendingBytes();
    if (queued <= pending && bytes <= pending - queued) return;
    if (reports.recordLimitRefused) reports.recordLimitRefused();
    KJ_FAIL_REQUIRE("unreserved writer frames");
  }

  uint8_t admit(Action action, Input& in) {
    using Result = admission::Action;
    KJ_REQUIRE(receiver.get() && !closed);
    WriteAttempt attempt{in.id(), in.id()};
    if (proposalAction(action)) {
      KernelWrite offer{database(), attempt, in.word(), in.word(), in.word(), in.word(), in.word()};
      auto alarm = in.byte();
      KJ_REQUIRE(alarm <= 1, "invalid proposal alarm flag");
      if (alarm) offer.alarmDueUnixMs = in.id();
      if (action == Action::PROPOSE_CLEAR) {
        KJ_REQUIRE(clear.has_value() && !clear->attempt && in.id() == clear->ticket, "foreign clear proposal");
      } else {
        KJ_REQUIRE(!clear || clear->attempt, "clear proposal missing its ticket");
      }
      in.end();
      if (unconfirmed) return status(admission::Answer::REFUSED);
      if (beforeProposal) beforeProposal();
      proposedAlarm = offer.alarmDueUnixMs;
      auto result = gate.propose(std::move(offer), image.writerCurrent());
      if (result == admission::Answer::QUOTA && reports.quotaRefused) reports.quotaRefused();
      if (gate.refused() == Refusal::NODE_UNUPLOADED_BYTES && reports.uploadsBehind) reports.uploadsBehind();
      if (result != admission::Answer::ACCEPT) return status(result);
      // SQLite is at the final publication check. Reserve and check in
      // the same log-loop turn, before emitting the only grant.
      result = gate.answer(Result::LIVE, attempt, image.writerCurrent());
      if (result != admission::Answer::ACCEPT) gate.answer(Result::ROLLED_BACK, attempt, false);
      else if (action == Action::PROPOSE_CLEAR) clear->attempt = attempt;
      return status(result);
    }
    in.end();
    switch (action) {
      case Action::COMMITTED: {
        auto result = gate.answer(Result::COMMITTED, attempt, false);
        // Settlement advances the size history in this turn. Keep the
        // exact position even if later proposals share the frames batch.
        if (reports.observedAlarm) reports.observedAlarm->committed(history.current().through, proposedAlarm);
        if (clear && clear->attempt == attempt) clear->through = history.current().through;
        return status(result);
      }
      case Action::ROLLED_BACK: return status(gate.answer(Result::ROLLED_BACK, attempt, false));
      case Action::RECOVERY_REQUIRED: return status(gate.answer(Result::RECOVERY_REQUIRED, attempt, false));
      default: KJ_FAIL_REQUIRE("unknown WAL action");
    }
  }
};

// Only the socket reader decodes admissions. A flush can take longer
// than a second object needs to obtain a grant, even on the same Home.
// Chain deliveries per open and serialize just the writes to the socket.
struct ProcessWriters::Channel final: kj::TaskSet::ErrorHandler {
  struct Lane {
    kj::ForkedPromise<void> tail = kj::Promise<void>(kj::READY_NOW).fork();
    uint64_t queued = 0;
    bool closing = false, recording = false, closed = false;
  };
  ProcessWriters& process;
  kj::AsyncIoStream& socket;
  std::function<uint64_t()> deadline;
  std::function<kj::Promise<void>()> selectLimit;
  std::function<void()> channelLost;
  kj::PromiseFulfillerPair<void> lost = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> disconnected = kj::mv(lost.promise).fork();
  kj::PromiseFulfillerPair<void> failure = kj::newPromiseAndFulfiller<void>();
  std::map<uint64_t, Lane> deliveries;
  struct PendingRead {
    uint64_t pin;
    uint32_t first, length;
    kj::Own<kj::PromiseFulfiller<std::string>> reply;
  };
  std::map<uint64_t, PendingRead> reads;

  void snapshotRequest(uint64_t open, uint64_t pin, uint32_t first, uint32_t length) {
    Output req;
    req.byte(SNAPSHOT);
    req.id(open);
    req.id(pin);
    req.word(first);
    req.word(length);
    tasks.add(send(nullptr, std::move(req.bytes)));
  }

  void snapshotReply(uint64_t open, std::string_view payload) {
    Input in{payload};
    const auto pin = in.id();
    auto it = reads.find(open);
    if (it == reads.end() || it->second.pin != pin) return;  // Cancelled.
    auto request = std::move(it->second);
    reads.erase(it);
    if (!request.reply->isWaiting()) return;
    if (in.word() != request.first || in.word() != request.length || in.byte()) {
      request.reply->reject(KJ_EXCEPTION(FAILED, "kernel snapshot read failed", open, pin));
      return;
    }
    request.reply->fulfill(std::string(in.rest));
  }
  kj::ForkedPromise<void> output = kj::Promise<void>(kj::READY_NOW).fork();
  std::function<void()> closed;
  std::set<uint64_t> asked;
  // Opens whose close was sent as a reset. A caller that asks again in every turn sends it once.
  std::set<uint64_t> resets;
  bool draining = false, ended = false, broken = false;
  std::string tail;
  size_t at = 0;
  kj::Canceler io;
  kj::TaskSet tasks{*this};

  Channel(ProcessWriters& process, kj::AsyncIoStream& socket, std::function<uint64_t()> deadline,
      std::function<kj::Promise<void>()> selectLimit, std::function<void()> channelLost)
      : process(process), socket(socket), deadline(std::move(deadline)), selectLimit(std::move(selectLimit)),
        channelLost(std::move(channelLost)) {}

  // Stop admission immediately. The read loop still owns the complete
  // deliveries and their grants until they settle or the child is reaped.
  void failed(const char* reason) {
    if (broken) return;
    for (auto& [_, slot]: process.routes) slot->seal();
    broken = true;
    if (!ended && !draining)
      KJ_LOG(WARNING, "durable writer channel ended", process.pid, process.generation, reason);
    // A failed channel cannot supply the remaining CLOSE receipts.
    // Settle only reload waiters here. Retirements still require proof.
    for (auto& [_, slot]: process.routes) {
      if (slot->reload) {
        auto& signal = slot->reload->done.fulfiller;
        if (signal->isWaiting()) signal->reject(KJ_EXCEPTION(DISCONNECTED, "channel ended during home close"));
        slot->reload.reset();
      }
    }
    if (!ended && channelLost) channelLost();
    lost.fulfiller->fulfill();
  }

  // A tryRead with minimum one never holds an invisible partial
  // header. Let ready continuations run before taking this snapshot.
  // Another holder of the child end cannot delay exit or add a suffix.
  void reaped() {
    KJ_REQUIRE(!ended);
    int fd = KJ_ASSERT_NONNULL(socket.getFd());
    int bytes = 0;
    KJ_SYSCALL(::ioctl(fd, FIONREAD, &bytes));
    KJ_REQUIRE(bytes >= 0);
    tail.resize(size_t(bytes));
    size_t used = 0;
    while (used < tail.size()) {
      auto n = ::recv(fd, tail.data() + used, tail.size() - used, MSG_DONTWAIT);
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) break;
      used += size_t(n);
    }
    tail.resize(used);
    ended = true;
    failed("reaped");
    io.cancel("durable process reaped");
  }

  kj::Promise<size_t> fill(char* dst, size_t size) {
    size_t used = 0;
    while (used < size) {
      if (ended) {
        auto n = tail.copy(dst + used, size - used, at);
        at += n;
        co_return used + n;
      }
      try {
        auto n = co_await io.wrap(socket.tryRead(dst + used, 1, size - used));
        if (!n) {
          failed("EOF");
          break;
        }
        used += n;
      } catch (kj::Exception& error) {
        if (!ended) {
          if (error.getType() != kj::Exception::Type::DISCONNECTED) throw;
          failed("read disconnected");
          break;
        }
      }
    }
    co_return used;
  }

  void checkDrained() {
    if (!draining || ended || broken || !process.ready() || !closed) return;
    if (process.bindings.empty()) {
      auto signal = std::exchange(closed, {});
      signal();
      return;
    }
    for (auto& [id, slot]: process.opens) askClose(*slot);
  }

  // MSG_CLOSE_ASKED lets the object's requests and background work end
  // first. The other two do not wait.
  enum Close: uint8_t { ASKED = 6, FOR_CODE_UPDATE = 8, BROKEN = 11 };
  void askClose(Slot& slot, Close why = ASKED) {
    if (slot.route.facet || !slot.receiver.get()) return;
    slot.seal();
    if (!asked.insert(slot.open).second && why == ASKED) return;
    if (why != ASKED && !resets.insert(slot.open).second) return;
    Output request;
    request.byte(why);
    request.id(slot.open);
    tasks.add(send(nullptr, std::move(request.bytes)));
  }

  void taskFailed(kj::Exception&& error) override {
    if (failure.fulfiller->isWaiting()) failure.fulfiller->reject(kj::mv(error));
  }
  kj::Promise<void> write(kj::Promise<void> previous, Slot* authority, std::string reply) {
    Output frame;
    frame.word(reply.size());
    frame.bytes += reply;
    co_await kj::mv(previous);
    if (ended || broken) co_return;
    KJ_REQUIRE(process.ready());
    if (authority && reply[0] == 1) {
      // Permission can expire behind a different open's socket write.
      // Never upgrade a timeout to success or fail the shared channel.
      if (authority->closed) authority->unconfirmed = true;
      else if (!authority->image.answers()) process.lose(*authority);
      if (authority->unconfirmed) frame.bytes.back() = char(ACK_TIMEOUT);
    } else {
      // A grant never leaves for a writer that was fenced behind another
      // open's socket write. The steps of an opening need no standing.
      const bool grant = reply[0] == 9 && proposalAction(static_cast<Action>(reply[17]));
      KJ_REQUIRE(!authority || (!authority->closed && (!grant || authority->image.writerCurrent())),
          "writer fenced before answer");
    }
    try {
      co_await io.wrap(socket.write(kj::arrayPtr(frame.bytes.data(), frame.bytes.size()).asBytes()));
    } catch (kj::Exception& error) {
      if (ended) co_return;
      if (error.getType() != kj::Exception::Type::DISCONNECTED) throw;
      // Failure to return an ACK must not discard later complete
      // messages already sent by the child.
      failed("write disconnected");
    }
  }
  kj::Promise<void> send(Slot* authority, std::string reply) {
    if (reply.empty()) return kj::READY_NOW;
    output = write(output.addBranch(), authority, std::move(reply)).fork();
    return output.addBranch();
  }

  kj::Promise<void> deliver(kj::Promise<void> previous, Lane& lane, Slot& slot,
      uint64_t bytes, std::string body, uint64_t until) {
    auto active = slot.activity;
    co_await kj::mv(previous);
    lane.queued -= bytes;
    auto reply = co_await process.receive(std::move(body), until);
    if (!bytes) lane.recording = false;
    if (lane.closing && slot.closed) {
      // MSG_CLOSED has no reply. All earlier deliveries, including
      // their socket writes, completed before this command.
      KJ_REQUIRE(reply.empty());
      lane.closed = true;
      asked.erase(slot.open);
      resets.erase(slot.open);
      if (slot.retirement) slot.retirement->done.fulfiller->fulfill();
      if (slot.reload) slot.reload->done.fulfiller->fulfill();
      checkDrained();
      co_return;
    }
    co_await send(&slot, std::move(reply));
  }

  // A first facet selection may have to replay a database. Keep reading
  // the channel so unrelated WAL settlements are never queued behind it.
  kj::Promise<void> select(uint64_t binding, std::string body) {
    auto reply = co_await process.receive(std::move(body), deadline());
    auto slot = reply.at(18) == 0 ? process.bindings.at(binding) : nullptr;
    co_await send(slot, std::move(reply));
  }

  kj::Promise<void> read() {
    for (;;) {
      // Read the type and open id before allocating the body. The
      // envelope for FRAMES is fixed by the registered route. All
      // payload, including deliveries queued behind earlier flushes,
      // must fit this one open's settled reservations.
      char header[13];
      auto n = co_await fill(header, sizeof(header));
      if (!n) break;
      if (n < sizeof(header)) {
        if (!tasks.isEmpty()) co_await tasks.onEmpty();
        KJ_REQUIRE(ended, "truncated writer header");
        break;
      }
      Input head{{header, sizeof(header)}};
      auto length = head.word();
      auto type = head.byte();
      auto id = head.id();
      KJ_REQUIRE(length >= 9, "short writer command");
      size_t offset = 0;
      Slot* authority = nullptr;
      if (type == 2) {
        KJ_REQUIRE(process.opens.contains(id), "unregistered writer frames");
        authority = process.opens.at(id);
        KJ_REQUIRE(authority->receiver.get());
        auto& lane = deliveries[id];
        auto& route = authority->route;
        auto keySize = route.objectName.size() + 1 + std::to_string(route.facet).size();
        offset = 1 + 6 * 8 + 8 * 4 + 4 * 2 + keySize +
            route.objectName.size() + route.storageId.size() + route.name.size();
        KJ_REQUIRE(!lane.closing && !lane.recording && length > offset);
        // Allow for an optional WAL header until the flag is available.
        size_t payload = length - offset - 1;
        authority->checkDeliveryBytes(lane.queued, payload > 32 ? payload - 32 : 0);
      } else {
        // A page batch carries up to 256 KiB. SELECT and OPEN carry
        // at most four u16 strings plus fixed metadata.
        KJ_REQUIRE(length <= 4 * (2 + UINT16_MAX) + 128, "oversized writer command");
      }
      std::string body(header + 4, 9);
      body.resize(length);
      if (co_await fill(body.data() + 9, length - 9) != length - 9) {
        if (!tasks.isEmpty()) co_await tasks.onEmpty();
        KJ_REQUIRE(ended, "truncated writer body");
        break;
      }
      if (type == SNAPSHOT_REPLY && process.canPin) {
        // Never queue page data behind FRAMES confirmation or a RECORD
        // on this open. There is at most one outstanding batch per pin.
        snapshotReply(id, std::string_view(body).substr(9));
        continue;
      }
      if (type == 2 || type == 7) {
        if (type == 7) reads.erase(id);
        auto& lane = deliveries[id];
        auto& slot = *process.opens.at(id);
        KJ_REQUIRE(!lane.closing);
        uint64_t bytes = 0;
        if (type == 2) {
          auto overhead = offset + 1 + (body[offset] ? 32 : 0);
          KJ_REQUIRE(length > overhead);
          bytes = length - overhead;
          KJ_REQUIRE(bytes >= 512 + 24);
          slot.checkDeliveryBytes(lane.queued, bytes);
          lane.queued += bytes;
        } else {
          slot.seal();
          lane.closing = true;
        }
        lane.tail = deliver(lane.tail.addBranch(), lane, slot, bytes, std::move(body), deadline()).fork();
        tasks.add(lane.tail.addBranch());
      } else {
        uint64_t binding = 0;
        if (type == 12) {
          Input action{std::string_view(body).substr(9)};
          binding = action.id();
          auto op = static_cast<Action>(action.byte());
          if (op == Action::SELECT) {
            if (ended || broken) continue;
            KJ_REQUIRE(!draining, "writer channel is closing");
            tasks.add(select(binding, std::move(body)));
            continue;
          } else {
            auto& slot = *process.bindings.at(binding);
            if (slot.open) {
              auto& lane = deliveries[slot.open];
              KJ_REQUIRE(!lane.closing && !lane.recording, "outstanding writer barrier");
              // A descendant may be finishing its own CLOSE on this
              // connection. Only serialize the requesting parent's lane.
              if (op == Action::RECORD || op == Action::DELETE_FACET || op == Action::BEGIN_CLEAR) {
                lane.recording = true;
                lane.tail = deliver(lane.tail.addBranch(), lane, slot, 0, std::move(body), deadline()).fork();
                tasks.add(lane.tail.addBranch());
                continue;
              }
            }
          }
        }
        auto active = type == 12 ? process.bindings.at(binding)->activity : nullptr;
        auto reply = co_await process.receive(std::move(body), deadline());
        if (type == 12 && !reply.empty() && reply[18] == 0) authority = process.bindings.at(binding);
        if (type == 3) authority = process.opens.at(id);
        bool attached = type == 12 && authority && reply[17] == char(Action::ATTACH);
        co_await send(authority, std::move(reply));
        // The bucket selection is not the child's first successful
        // open. Report only a fully verified and answered ATTACH.
        if (attached && !ended && !broken && authority->attached.get()) {
          KJ_REQUIRE(authority->receiver.get());
          authority->attached->fulfill();
          authority->attached = nullptr;
        }
        if (attached || type == 1 || type == 13) checkDrained();
      }
    }
    if (!tasks.isEmpty()) co_await tasks.onEmpty();
    KJ_REQUIRE(process.ready(), "writer closed before negotiation");
  }
};

kj::Promise<void> ProcessWriters::run(kj::AsyncIoStream& socket, std::function<uint64_t()> deadline,
    std::function<kj::Promise<void>()> selectLimit, std::function<void()> channelLost) {
  KJ_REQUIRE(!negotiated && !stopped);
  KJ_DEFER(disconnect());
  Channel channel(*this, socket, std::move(deadline), std::move(selectLimit), std::move(channelLost));
  running = &channel;
  KJ_DEFER(running = nullptr);
  try {
    co_await channel.read().exclusiveJoin(kj::mv(channel.failure.promise));
  } catch (const kj::Exception&) {
    // A protocol error can end the reader without an EOF.
    channel.failed("reader failed");
    throw;
  }
}

struct ProcessWriters::Reader {
  std::weak_ptr<ProcessWriters> process;
  std::weak_ptr<const uint8_t> registration;
  WriterRoute route;
  uint64_t open, pin;
  kj::Timer& timer;
  kj::Duration timeout;
  kj::TimePoint nextRefresh = timer.now() + timeout / 3;
  std::optional<kj::ForkedPromise<void>> refreshing = {};
  kj::Promise<void> heartbeat{nullptr};

  ~Reader() noexcept {
    // The visitor is destroyed on LOG, including on timeout or cancellation.
    // Never wait for a page worker from this thread.
    auto owner = process.lock();
    if (!owner || !owner->running) return;
    auto& channel = *owner->running;
    auto it = channel.reads.find(open);
    if (it != channel.reads.end() && it->second.pin == pin) channel.reads.erase(it);
    if (!channel.ended && !channel.broken && owner->ready()) {
      KJ_IF_SOME(error, kj::runCatchingExceptions([&] { channel.snapshotRequest(open, pin, 1, 0); })) {
        KJ_LOG(ERROR, "snapshot release failed", error);
      }
    }
  }

  // Confirmation, hint writes and multipart replies can each outlast
  // the child's idle limit. Only a live visitor renews the pin. This
  // task runs on LOG and is cancelled with the reader, even mid-request.
  kj::Promise<void> keepAlive() {
    for (;;) {
      co_await timer.atTime(nextRefresh);
      if (timer.now() < nextRefresh) continue;  // A real batch renewed it.
      auto owner = process.lock();
      if (!owner || !owner->running || registration.expired()) co_return;
      if (owner->running->reads.contains(open)) {
        nextRefresh = timer.now() + timeout / 3;
        continue;
      }
      owner.reset();
      refreshing.emplace(request(1, 1).ignoreResult().fork());
      co_await refreshing->addBranch();
      refreshing.reset();
    }
  }

  kj::Promise<std::string> request(uint32_t first, uint32_t length) {
    auto owner = process.lock();
    KJ_REQUIRE(bool(owner) && !registration.expired() && owner->attached(route, open) &&
        owner->opens.at(open)->activity == registration.lock(), "retired snapshot reader");
    auto& channel = *owner->running;
    auto pair = kj::newPromiseAndFulfiller<std::string>();
    KJ_REQUIRE(channel.reads.emplace(open, Channel::PendingRead{
        pin, first, length, kj::mv(pair.fulfiller)}).second, "concurrent snapshot read");
    nextRefresh = timer.now() + timeout / 3;
    channel.snapshotRequest(open, pin, first, length);
    return timer.timeoutAfter(timeout, kj::mv(pair.promise));
  }
};

kj::Promise<UploadSource::Snapshot> ProcessWriters::pin(
    const WriterRoute& route, OwnerLog& owner, kj::Timer& timer, kj::Duration timeout) {
  if (!canPin) co_return UploadSource::Snapshot{};
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  if (it == routes.end() || &it->second->owner != &owner || !attached(route, it->second->open))
    co_return UploadSource::Snapshot{};
  auto& slot = *it->second;
  KJ_REQUIRE(nextPin != UINT64_MAX);
  auto reader = std::shared_ptr<Reader>(new Reader{
      weak_from_this(), slot.activity, route, slot.open, ++nextPin, timer, timeout});
  auto bytes = co_await reader->request(0, 0);
  Input in{bytes};
  ltx::Header header{};
  header.first = 1;
  header.last = in.id();
  header.pageSize = in.word();
  header.pageCount = in.word();
  in.end();
  KJ_REQUIRE(header.pageSize >= 512 && header.pageSize <= 65536 &&
      std::has_single_bit(header.pageSize), "bad snapshot dimensions");
  if (reader->registration.expired() || !attached(reader->route, reader->open))
    co_return UploadSource::Snapshot{};

  if (header.pageCount) reader->heartbeat = reader->keepAlive().eagerlyEvaluate(nullptr);
  auto executor = std::make_shared<kj::Own<const kj::Executor>>(kj::getCurrentThreadExecutor().addRef());
  ltx::Pages pages = [weak = std::weak_ptr(reader), executor, header](const ltx::Page& visit) {
    const uint32_t width = header.pageSize;
    const uint32_t lock = 0x40000000u / width + 1;
    for (uint64_t start = 1; start <= header.pageCount;) {
      auto length = std::min<uint32_t>(SNAPSHOT_BATCH_BYTES / width, header.pageCount - start + 1);
      // Only the staging worker waits. LOG continues processing receipts
      // and can cancel by dropping the visitor while a read is in flight.
      auto chunk = (*executor)->executeSync([weak, first = uint32_t(start), length] {
        auto active = weak.lock();
        KJ_REQUIRE(bool(active), "cancelled snapshot");
        if (!active->refreshing) return active->request(first, length);
        // The wire permits one outstanding batch per open. Wait only
        // for an overlapping refresh and do not prolong a cancelled pin.
        return active->refreshing->addBranch().then([weak, first, length] {
          auto live = weak.lock();
          KJ_REQUIRE(bool(live), "cancelled snapshot");
          return live->request(first, length);
        });
      });
      std::string_view rest(chunk);
      for (auto end = start + length; start < end; ++start) {
        if (start == lock) continue;
        KJ_REQUIRE(rest.size() >= width, "short snapshot batch");
        visit(start, rest.substr(0, width));
        rest.remove_prefix(width);
      }
      KJ_REQUIRE(rest.empty(), "trailing snapshot batch");
    }
  };
  co_return [reader = std::move(reader), header, pages = std::move(pages)](const UploadSource::Visit& visit) {
    visit(header, pages);
  };
}

bool ProcessWriters::stableRoot(const WriterRoute& route) const {
  if (route.facet) return false;
  auto it = routes.find(route.objectName + "/0");
  if (it == routes.end()) return false;
  auto& slot = *it->second;
  // A child database can invalidate the root independently. Keep the
  // whole tree on LOG once a facet has been selected.
  auto next = std::next(it);
  if (next != routes.end() && next->second->route.objectName == route.objectName) return false;
  // A verified ATTACH may finish after revocation. Use the same live
  // authority check as socket opens, including writerCurrent().
  if (!slot.open || !attached(route, slot.open) || slot.attached.get() ||
      slot.openingFacet || slot.reopening || slot.abandoned || slot.clear || slot.retirement ||
      slot.reload || slot.copying || slot.preserved || slot.gate.pending() ||
      !slot.writes.empty() || slot.writes.fenced()) return false;
  auto lane = running->deliveries.find(slot.open);
  return lane != running->deliveries.end() && !lane->second.closing &&
      !lane->second.recording && !lane->second.queued;
}

bool ProcessWriters::available(const WriterRoute& route) const {
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  return it != routes.end() && it->second->route == route && !it->second->closed;
}

kj::Maybe<kj::Promise<void>> ProcessWriters::pendingClose(const WriterRoute& route, uint64_t parkedOpen) {
  if (!ready() || !running || running->ended || running->draining) return kj::none;
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  if (it == routes.end()) return kj::none;
  auto& slot = *it->second;
  if (slot.route != route || !slot.open || slot.unconfirmed) return kj::none;
  // A refused idle SELECT released its receipt. The file worker may
  // still own this database until it sees that cancellation.
  if (slot.copying)
    return slot.copying->addBranch().exclusiveJoin(running->disconnected.addBranch());
  // The install can finish just before the refusal requests CLOSE.
  // Even if a parked socket names an earlier open, fence this one
  // until the ordered receipt or channel loss.
  if (slot.reload && !slot.closed)
    return slot.reload->closed.addBranch().exclusiveJoin(running->disconnected.addBranch());
  auto lane = running->deliveries.find(slot.open);
  if (lane != running->deliveries.end() && lane->second.closing) {
    if (!lane->second.closed) return lane->second.tail.addBranch();
    // The object is closed when its last facet is.
    for (++it; !route.facet && it != routes.end() && it->second->route.objectName == route.objectName; ++it) {
      auto& facet = *it->second;
      if (!facet.open || facet.closed || facet.unconfirmed) continue;
      if (!facet.reload) facet.reload.emplace(Slot::Retirement{});
      return facet.reload->closed.addBranch().exclusiveJoin(running->disconnected.addBranch());
    }
  } else if (!slot.closed && (slot.retirement || slot.open == parkedOpen)) {
    slot.seal();
    if (!slot.retirement) slot.retirement.emplace(Slot::Retirement{});
    return slot.retirement->closed.addBranch();
  }
  return kj::none;
}

std::optional<uint64_t> ProcessWriters::idleSinceMs(const WriterRoute& route) const {
  if (!ready() || failed() || !running || running->ended || running->draining) return {};
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  if (it == routes.end()) return {};
  auto& slot = *it->second;
  if (slot.route != route || !slot.closedAt || slot.unconfirmed || slot.reopening || slot.preserved ||
      slot.openingFacet || slot.clear || !slot.writes.empty() || running->asked.contains(slot.open)) return {};
  auto lane = running->deliveries.find(slot.open);
  if (lane == running->deliveries.end() || !lane->second.closed) return {};
  return slot.closedAt;
}

bool ProcessWriters::detachClosed(const WriterRoute& route) {
  if (!ready() || failed() || !running || running->ended || running->draining) return false;
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  if (it == routes.end()) return false;
  auto& slot = *it->second;
  // The process refused the file before SQLite opened it. Nothing hangs on
  // this selection, and the database can be read from the store again.
  if (slot.route == route && slot.abandoned && !slot.open && slot.writes.empty()) {
    routes.erase(it);
    return true;
  }
  if (slot.route != route || !slot.closed || slot.openingFacet || !slot.receiver.get() ||
      running->asked.contains(slot.open)) return false;
  auto lane = running->deliveries.find(slot.open);
  if (lane == running->deliveries.end() || !lane->second.closed) return false;
  // Its last message was read, as at the end of a process. A write that is
  // in the log is the log's to settle, confirmed or not.
  settle(slot);
  if (slot.clear) return false;
  // A root can retire before all preserved facets have rebound. Those
  // slots have no current pin to detach them. Leave live pins to their
  // own ordered drain, and release the rest before reusing the root.
  if (!route.facet) {
    for (auto child = std::next(it); child != routes.end() &&
        child->second->route.objectName == route.objectName;) {
      auto& facet = *child++->second;
      if (facet.preserved && !detachClosed(facet.route)) return false;
    }
  }
  running->deliveries.erase(lane);
  routes.erase(it);
  return true;
}

kj::Promise<void> ProcessWriters::retire(WriterRoute route) {
  KJ_REQUIRE(ready() && !failed() && running && !running->ended && !running->draining);
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  // A cancelled drain can retry after slot removal but before the
  // caller dropped its child reference. Still check any live replacement.
  if (it == routes.end()) co_return;
  auto& slot = *it->second;
  KJ_REQUIRE(slot.route == route && !slot.image.writerCurrent(), "writer still accepting");
  if (!slot.binding) {
    discardUnused(route);
    co_return;
  }
  if (!slot.closed) {
    KJ_REQUIRE(!route.facet && slot.receiver.get() && !slot.openingFacet && !slot.clear,
        "incomplete writer attachment or facet operation");
    if (!slot.retirement) slot.retirement.emplace(Slot::Retirement{});
    running->askClose(slot);
    co_await slot.retirement->closed.addBranch();
  }
  KJ_REQUIRE(detachClosed(route), "writer still bound after close");
}

kj::Promise<void> ProcessWriters::detachFacet(WriterRoute route) {
  KJ_REQUIRE(route.facet && running && ready());
  auto& slot = *routes.at(route.objectName + "/" + std::to_string(route.facet));
  KJ_REQUIRE(slot.route == route && !slot.clear);
  if (slot.closed && detachClosed(route)) co_return;
  // A deferred selection can finish before any request uses its binding.
  // DELETE or CLEAR may be the first operation after the join.
  if (!slot.binding) {
    discardUnused(route);
    co_return;
  }
  KJ_REQUIRE(slot.open);
  auto& lane = running->deliveries.at(slot.open);
  KJ_REQUIRE(lane.closing, "facet is still in use");
  co_await lane.tail.addBranch();
  KJ_REQUIRE(detachClosed(route), "facet has outstanding work");
}

bool ProcessWriters::unconfirmed(const WriterRoute& route) const {
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  return it != routes.end() && it->second->route == route && it->second->unconfirmed && !it->second->closed;
}

bool ProcessWriters::settling(const WriterRoute& route) const {
  for (auto it = routes.find(route.objectName + "/0");
      it != routes.end() && it->second->route.objectName == route.objectName; ++it) {
    if (it->second->unconfirmed && it->second->owner.unconfirmed().count) return true;
  }
  return false;
}

bool ProcessWriters::attached(const WriterRoute& route, uint64_t openId) const {
  if (!ready() || failed() || !running || running->ended || running->draining ||
      running->asked.contains(openId)) return false;
  auto it = opens.find(openId);
  if (it == opens.end()) return false;
  auto& slot = *it->second;
  return slot.route == route && !slot.closed && !slot.unconfirmed && slot.receiver.get() &&
      slot.image.writerCurrent();
}

bool ProcessWriters::close(const WriterRoute& route, bool codeUpdated) {
  if (!ready() || failed() || !running || running->ended) return false;
  auto& slot = *routes.at(route.objectName + "/" + std::to_string(route.facet));
  KJ_REQUIRE(slot.route == route);
  if (slot.closed || !slot.binding) return true;
  running->askClose(slot, codeUpdated ? Channel::FOR_CODE_UPDATE : Channel::ASKED);
  return false;
}

std::optional<uint32_t> ProcessWriters::cutForTest() {
  if (!running || !ready() || running->ended || running->broken) return std::nullopt;
  // Give the live child EOF on the reply channel. Keep reading already
  // sent commands and let the normal process exit settle their grants.
  running->socket.shutdownWrite();
  running->failed("test cut");
  return pid;
}

bool ProcessWriters::failed() const {
  return stopped || (running && running->broken);
}

void ProcessWriters::reaped() {
  if (running) running->reaped();
  exited = true;
}

void ProcessWriters::settleExit() {
  KJ_REQUIRE(exited && stopped && !running, "writer exit tail not settled");
  // The reader is gone, whether it reached the end or failed. A batch
  // enters the log in one turn, so each commit is there or still here.
  // Include an open that its process closed without settling a grant.
  for (auto& [_, slot]: routes) settle(*slot);
}

void ProcessWriters::settle(Slot& slot) {
  slot.writes.dropUnlogged();
  if (slot.clear && slot.reports.lateClear)
    slot.leaveClear(slot.clear->through && slot.clear->through <= slot.history.current().through);
}

void ProcessWriters::drain(std::function<void()> closed) {
  if (!running) return;
  KJ_REQUIRE(!running->draining);
  for (auto& [_, slot]: routes) slot->seal();
  running->draining = true;
  running->closed = std::move(closed);
  running->checkDrained();
}

ProcessWriters::ProcessWriters(uint32_t pid, uint64_t generation): pid(pid), generation(generation) {
  KJ_REQUIRE(pid && generation);
}
ProcessWriters::~ProcessWriters() noexcept { disconnect(); }

bool ProcessWriters::canContinue(const WriterRoute& route) const {
  if (!ready() || failed() || !running || running->ended || running->draining) return false;
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  if (it == routes.end()) return false;
  auto& slot = *it->second;
  if (slot.route != route || !slot.open || !slot.receiver.get() ||
      slot.image.writerCurrent() || slot.unconfirmed || slot.activity.use_count() != 1 ||
      slot.clear || slot.openingFacet || slot.reopening || slot.retirement ||
      slot.gate.pending() || !slot.writes.empty() || running->asked.contains(slot.open)) return false;
  if (slot.closed) return reusable(slot);
  if (slot.attached.get()) return false;
  auto lane = running->deliveries.find(slot.open);
  return lane != running->deliveries.end() && !lane->second.closing && !lane->second.recording &&
      !lane->second.queued;
}

void ProcessWriters::preserve(const WriterRoute& route, Continuation state) {
  KJ_REQUIRE(canContinue(route) && state.ledger, "writer changed during continuation");
  auto& slot = *routes.at(route.objectName + "/" + std::to_string(route.facet));
  slot.seal();
  slot.preserved = std::move(state);
  slot.rebound = false;
}

bool ProcessWriters::closePreserved(const std::function<bool(const TermRecord&)>& matches) {
  std::vector<WriterRoute> kept;
  for (auto& [_, slot]: routes) {
    if (slot->preserved && matches(slot->image.winner)) kept.push_back(slot->route);
  }
  bool closed = true;
  for (auto& route: kept) {
    auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
    if (it == routes.end()) continue;  // It went with its object.
    auto& slot = *it->second;
    if (!slot.retirement) slot.retirement.emplace(Slot::Retirement{});
    if (slot.closed) detachClosed(route);
    else if (!close(route)) closed = false;
  }
  return closed;
}

void ProcessWriters::cancelInstall(const WriterRoute& route, Continuation state) {
  auto& slot = *routes.at(route.objectName + "/" + std::to_string(route.facet));
  if (!slot.rebound) return discardUnused(route);
  // CONTROL may lose its selection after LOG has rebound the child,
  // before it serves even one event. Pin this fenced ledger too. Only
  // this unserved selection may be retried at the very same term.
  KJ_REQUIRE(slot.route == route && !slot.image.writerCurrent() && state.ledger);
  slot.seal();
  slot.preserved = std::move(state);
}

std::shared_ptr<void> ProcessWriters::keptLedger(const std::string& objectName, const Database& db) const {
  const auto prefix = objectName + "/";
  for (auto it = routes.lower_bound(prefix); it != routes.end() && it->first.starts_with(prefix); ++it) {
    auto& slot = *it->second;
    if (slot.preserved && slot.database() == db && canContinue(slot.route)) return slot.preserved->ledger;
  }
  return nullptr;
}

const ProcessWriters::Continuation* ProcessWriters::preserved(const WriterRoute& route, bool file) {
  auto it = routes.find(route.objectName + "/" + std::to_string(route.facet));
  if (it == routes.end() || !it->second->preserved) return nullptr;
  if (it->second->closed) {
    if (!file) KJ_REQUIRE(detachClosed(route), "continued writer still in use");
    return nullptr;
  }
  KJ_REQUIRE(canContinue(route), "previous attachment is still in use");
  return &*it->second->preserved;
}

void ProcessWriters::registerWriter(WriterRoute route, NodeImage image, OwnerWrites& writes,
    SizeHistory& history, ObjectSize& sizes, OwnerLog& owner, std::function<void()> beforeProposal,
    kj::Own<kj::PromiseFulfiller<void>> attached, Reports reports) {
  auto& db = image.image->history.database();
  KJ_REQUIRE(!stopped && !route.objectName.empty() && !route.uniqueKey.empty() &&
      db.object.namespaceId.size() == 64 && db.object.objectId.size() == 64 &&
      route.storageId.size() == 64 && bool(route.facet) == bool(db.number) &&
      (image.facet ? image.facet->name == route.name : route.name.empty() && !route.parent) &&
      image.writerCurrent() && image.ownsWriter(history, owner) &&
      writes.boundTo(history, sizes, owner) && !*image.writerBound);
  auto key = route.objectName + "/" + std::to_string(route.facet);
  auto next = std::make_unique<Slot>(std::move(route), std::move(image),
      writes, history, sizes, owner, std::move(beforeProposal), kj::mv(attached), std::move(reports));
  auto it = routes.find(key);
  if (it == routes.end()) {
    routes.emplace(std::move(key), std::move(next));
    return;
  }
  auto& old = *it->second;
  auto& a = old.image.winner;
  auto& b = next->image.winner;
  KJ_REQUIRE(bool(old.preserved) && canContinue(next->route) && old.database() == db &&
      a.shard == b.shard && a.owner == b.owner && a.instance == b.instance &&
      (b.number > a.number || (old.rebound && b == a)) &&
      old.image.expected == next->image.expected && old.image.cut == next->image.cut &&
      old.preserved->checksum == next->image.image->history.checksum() &&
      (old.closed || (bindings.at(old.binding) == &old && opens.at(old.open) == &old)),
      "unrelated partner continuation");
  next->binding = old.binding;
  next->open = old.open;
  next->last = old.last;
  next->verified = true;
  next->rebound = true;
  next->receiver = WriterFrames::continueOpen(*old.receiver, next->image, writes, history, sizes, owner);
  if (old.closed) {
    // The next SELECT opens the file again, as in one term.
    next->closed = true;
    next->closedAt = old.closedAt;
    next->gate.disconnect();
    it->second = std::move(next);
    return;
  }
  bindings.at(old.binding) = next.get();
  opens.at(old.open) = next.get();
  it->second = std::move(next);
  auto& installed = *it->second;
  if (installed.reports.beginMaintenance) installed.reports.beginMaintenance();
  if (installed.attached.get()) {
    installed.attached->fulfill();
    installed.attached = nullptr;
  }
}

void ProcessWriters::discardUnused(const WriterRoute& route) {
  auto key = route.objectName + "/" + std::to_string(route.facet);
  auto& slot = *routes.at(key);
  KJ_REQUIRE(slot.route == route && !slot.binding && !slot.open && !*slot.image.writerBound);
  routes.erase(key);
}

void ProcessWriters::disconnect() noexcept {
  if (stopped) return;
  for (auto& [_, slot]: routes) slot->seal();
  stopped = true;
  for (auto& [id, slot]: bindings) slot->gate.disconnect();
}

uint64_t ProcessWriters::pendingBytes() const {
  uint64_t total = 0;
  for (auto& [id, slot]: bindings) total += slot->writes.committedBytes();
  return total;
}

// Each wait ends with the ordered CLOSE of one database, the object's
// own first. A facet that was installed meanwhile stays as it is.
kj::Promise<bool> ProcessWriters::closed(WriterRoute route) {
  auto it = routes.find(route.objectName + "/0");
  if (it == routes.end() || !it->second->reload) co_return false;
  for (;;) {
    KJ_IF_SOME(next, pendingClose(route, 0)) {
      co_await next;
    } else {
      co_return true;
    }
  }
}

// SQLite has closed this database, and its file stays its file. The next
// SELECT opens it again where the log ends, whatever was written in between.
bool ProcessWriters::reusable(const Slot& slot) const {
  auto lane = running->deliveries.find(slot.open);
  return slot.closed && slot.receiver.get() && !slot.retirement && !slot.openingFacet && !slot.clear &&
      (!slot.unconfirmed || !slot.owner.unconfirmed().count) &&
      slot.writes.empty() && !slot.writes.fenced() && slot.end() &&
      lane != running->deliveries.end() && lane->second.closed;
}

// Its facets have closed with the object, and each opens its own file when
// it is used. One that cannot takes the whole object back to the store.
bool ProcessWriters::canReopen(const WriterRoute& route) const {
  if (!ready() || failed() || !running || running->ended || running->draining || route.facet) return false;
  auto it = routes.find(route.objectName + "/0");
  if (it == routes.end() || it->second->route != route || !reusable(*it->second)) return false;
  for (++it; it != routes.end() && it->second->route.objectName == route.objectName; ++it) {
    if (it->second->binding && !reusable(*it->second)) return false;
  }
  return true;
}

// Ask the process to close the object. Its next request finds every
// database closed and reads from the store what cannot be opened here.
void ProcessWriters::closeTree(const std::string& objectName) {
  if (!ready() || failed() || !running || running->ended || running->draining) return;
  auto it = routes.find(objectName + "/0");
  if (it == routes.end()) return;
  auto& root = *it->second;
  if (root.closed || root.reload || !root.receiver.get()) return;
  root.seal();
  root.reload.emplace(Slot::Retirement{});
  if (root.reports.retireSockets) root.reports.retireSockets();
  running->askClose(root, Channel::BROKEN);
}

// The object would go on otherwise, with one database that refuses every
// write for as long as requests keep coming.
void ProcessWriters::lose(Slot& slot) {
  slot.seal();
  slot.unconfirmed = true;
  closeTree(slot.route.objectName);
}

// The process can evict an idle home after reserve() but before the
// event reaches it. Never give a new open the old receiver.
kj::Promise<std::shared_ptr<bool>> ProcessWriters::reopenIdle(const std::string& key, uint64_t binding) {
  auto& old = *routes.at(key);
  auto live = [&] {
    return running && ready() && !running->draining && !running->ended && !running->broken &&
        !bindings.contains(binding);
  };
  if (!live() || !reusable(old) || old.binding == binding || old.reopening) co_return nullptr;
  if (old.route.facet) {
    auto parent = routes.find(old.route.objectName + "/" + std::to_string(old.route.parent));
    if (parent == routes.end() || parent->second->closed || !parent->second->receiver.get()) co_return nullptr;
  }
  auto token = old.image.writerBound;
  old.reopening = true;
  KJ_DEFER({
    // A cancelled copy cannot be selected. Fence this already closed
    // slot for a full drain, never a replacement that reused its key.
    auto it = routes.find(key);
    if (it != routes.end() && it->second->image.writerBound == token) {
      auto& slot = *it->second;
      slot.reopening = false;
      if (!slot.retirement) slot.retirement.emplace(Slot::Retirement{});
    }
  });
  auto end = old.end();
  if (!old.reports.reopen || !old.writes.nextOpen()) co_return nullptr;
  auto receipt = std::make_shared<const IdleClose>(IdleClose{old.image.image, !end->pageCount});
  auto copy = old.reports.reopen(receipt).fork();
  // Keep only a completion barrier, never the receipt that permits the
  // copy to commit. A later reservation must drain even on copy failure.
  old.copying = copy.addBranch().ignoreResult().catch_([](kj::Exception&&) {}).fork();
  auto next = co_await copy.addBranch();
  auto found = routes.find(key);
  if (!next || !live() || found == routes.end() || found->second->image.writerBound != token ||
      next->image != old.image.image || next->holder != old.image.holder ||
      next->writerBound == token || !next->writerCurrent()) co_return nullptr;
  next->local = std::move(end);
  next->delivered = old.image.delivered;
  running->deliveries.erase(old.open);
  found->second = std::make_unique<Slot>(old.route, std::move(*next), old.writes, old.history,
      old.sizes, old.owner, std::move(old.beforeProposal), kj::mv(old.attached), std::move(old.reports));
  co_return found->second->image.writerBound;
}

kj::Promise<std::string> ProcessWriters::receive(std::string body, uint64_t deadlineMs) {
  KJ_ON_SCOPE_FAILURE(disconnect());
  Input in{body};
  Output out;
  auto type = in.byte();
  if (!negotiated) {
    KJ_REQUIRE(!stopped && type == 1 && in.word() == pid);
    in.id();  // Child monotonic time.
    auto revision = in.word();
    KJ_REQUIRE((revision == 5 || revision == REVISION) && in.id() == generation,
        "writer binding revision or generation mismatch");
    canPin = revision == REVISION;
    in.end();
    negotiated = true;
    out.byte(5);
    out.word(revision);
    out.id(generation);
    co_return std::move(out.bytes);
  }
  KJ_REQUIRE(ready());
  auto id = in.id();
  KJ_REQUIRE(id);
  if (type == 12) {
    auto binding = in.id();
    auto action = static_cast<Action>(in.byte());
    KJ_REQUIRE(binding);
    out.byte(9);
    out.id(id);
    out.id(binding);
    out.byte(static_cast<uint8_t>(action));
    out.byte(0);
    if (action == Action::SELECT) {
      // One budget from arrival, including a previous CLOSE, registry
      // work and an idle reinstall. Only the wait can time out. Never
      // race the publication of a binding against the refusal reply.
      auto limit = running
          ? running->selectLimit().exclusiveJoin(running->disconnected.addBranch()).fork()
          : kj::ForkedPromise<void>(nullptr);
      auto wait = [&](kj::Promise<void> work) {
        auto done = work.then([] { return true; });
        if (!running) return done;
        return done.exclusiveJoin(limit.addBranch().then([] { return false; }));
      };
      WriterRoute route{in.text(), in.text(), in.text(), in.word(), in.word(), in.text()};
      in.end();
      auto key = route.objectName + "/" + std::to_string(route.facet);
      auto found = routes.find(key);
      // Kept from an earlier term, a facet is opened in this one like any other.
      if (route.facet && (found == routes.end() || found->second->preserved)) {
        auto it = routes.find(route.objectName + "/" + std::to_string(route.parent));
        KJ_REQUIRE(it != routes.end() && route.parent != route.facet && !bindings.contains(binding),
            "unregistered facet parent");
        auto& parent = *it->second;
        KJ_REQUIRE(parent.route.uniqueKey == route.uniqueKey && parent.route.storageId == route.storageId &&
            parent.receiver.get() && parent.reports.openFacet, "foreign facet selection");
        auto live = [&] {
          return ready() && !parent.closed && !parent.unconfirmed && parent.image.writerCurrent() &&
              (!running || (!running->ended && !running->draining && !running->broken &&
                  !running->asked.contains(parent.open) && !running->deliveries[parent.open].closing));
        };
        if (parent.openingFacet || !live()) {
          out.bytes.back() = 1;
          co_return std::move(out.bytes);
        }
        parent.seal();
        parent.openingFacet = true;
        KJ_DEFER(parent.openingFacet = false);
        try {
          if (!co_await wait(parent.reports.openFacet(route.facet, route.name))) {
            // The opening can end half way. Discard only this object with
            // it, leaving every other home running.
            if (live()) closeTree(route.objectName);
            out.bytes.back() = 1;
            co_return std::move(out.bytes);
          }
        } catch (const kj::Exception&) {
          out.bytes.back() = 1;
          co_return std::move(out.bytes);
        }
        if (!live()) {
          out.bytes.back() = 1;
          co_return std::move(out.bytes);
        }
        found = routes.find(key);
      }
      KJ_REQUIRE(found != routes.end() && !bindings.contains(binding), "unregistered WAL selection");
      KJ_REQUIRE(route == found->second->route, "wrong dispatched database");
      if (running && found->second->open) {
        auto lane = running->deliveries.find(found->second->open);
        if (lane != running->deliveries.end() && lane->second.closing && !lane->second.closed) {
          // Only this open's deliveries precede its CLOSE. Other roots
          // keep serving while SELECT waits for that precise receipt.
          auto token = found->second->image.writerBound;
          if (!co_await wait(lane->second.tail.addBranch())) {
            out.bytes.back() = 1;
            co_return std::move(out.bytes);
          }
          found = routes.find(key);
          if (found == routes.end() || found->second->image.writerBound != token ||
              bindings.contains(binding)) {
            out.bytes.back() = 1;
            co_return std::move(out.bytes);
          }
        }
      }
      if (found->second->closed) {
        std::shared_ptr<bool> token;
        try {
          auto open = reopenIdle(key, binding);
          if (running) open = open.exclusiveJoin(limit.addBranch().then([] { return std::shared_ptr<bool>{}; }));
          token = co_await kj::mv(open);
        } catch (const kj::Exception&) {
          out.bytes.back() = 1;
          co_return std::move(out.bytes);
        }
        found = routes.find(key);
        if (!token || found == routes.end() || found->second->image.writerBound != token ||
            found->second->closed || found->second->binding || !found->second->image.writerCurrent() ||
            bindings.contains(binding) || !running || !ready() || running->draining ||
            running->ended || running->broken) {
          // The object goes on without this facet otherwise, for as long as
          // it is in use.
          if (route.facet && running && ready() && !running->ended && !running->draining && !running->broken &&
              routes.contains(route.objectName + "/0")) closeTree(route.objectName);
          out.bytes.back() = 1;
          co_return std::move(out.bytes);
        }
      }
      auto& slot = *found->second;
      KJ_REQUIRE(!slot.binding, "writer selected before its previous binding retired");
      if (!slot.image.writerCurrent()) {
        out.bytes.back() = 1;
        co_return std::move(out.bytes);
      }
      slot.select(out);
      slot.binding = binding;
      slot.last = id;
      bindings.emplace(binding, &slot);
    } else {
      auto& slot = *bindings.at(binding);
      KJ_REQUIRE(!slot.closed && id > slot.last, "replayed WAL binding action");
      auto previous = slot.last;
      slot.last = id;
      switch (action) {
        case Action::PAGES:
          if (!slot.verifyPages(in)) {
            KJ_LOG(WARNING, "a local database file has changed, reading it from the store", slot.route.objectName.c_str());
            in.rest = {};
            out.bytes.back() = 1;
          }
          break;
        case Action::VERIFIED:
          KJ_REQUIRE(!slot.verified && slot.next > slot.start().pageCount, "incomplete kernel verification");
          slot.verified = true;
          break;
        case Action::ATTACH: slot.attach(in); break;
        case Action::RECORD: {
          KJ_REQUIRE(slot.receiver.get() && !slot.gate.pending());
          WalTip tip{slot.route.storageId, in.id(), in.id(), in.word(), in.word(), {}};
          in.take(tip.end.size()).copy(reinterpret_cast<char*>(tip.end.data()), tip.end.size());
          in.end();
          KJ_REQUIRE(tip.openId == slot.open);
          if (slot.unconfirmed || !slot.image.writerCurrent()) {
            out.bytes.back() = 1;
            break;
          }
          KJ_REQUIRE(slot.image.delivered->recorded(tip), "different confirmed WAL");
          break;
        }
        case Action::DELETE_FACET:
        case Action::BEGIN_CLEAR: {
          KJ_REQUIRE(slot.receiver.get() && !slot.gate.pending(), "unattached facet operation");
          std::string name;
          uint64_t ticket = 0;
          if (action == Action::DELETE_FACET) name = in.text();
          else {
            ticket = in.id();
            KJ_REQUIRE(ticket > previous && ticket < id, "invalid clear ticket");
          }
          in.end();
          if (slot.openingFacet || slot.clear || slot.unconfirmed || !slot.image.writerCurrent()) {
            out.bytes.back() = 1;
            break;
          }
          slot.seal();
          slot.openingFacet = true;
          KJ_DEFER(slot.openingFacet = false);
          try {
            if (ticket) {
              KJ_REQUIRE(bool(slot.reports.beginClear));
              auto finish = co_await slot.reports.beginClear();
              KJ_REQUIRE(bool(finish));
              slot.clear.emplace(Slot::Clear{ticket, std::move(finish), {}});
            } else {
              KJ_REQUIRE(bool(slot.reports.deleteFacet));
              co_await slot.reports.deleteFacet(std::move(name));
            }
            KJ_REQUIRE(ready() && !slot.closed && !slot.unconfirmed && slot.image.writerCurrent());
          } catch (const kj::Exception&) {
            out.bytes.back() = 1;
          }
          break;
        }
        case Action::CANCEL_CLEAR:
          KJ_REQUIRE(slot.clear.has_value() && !slot.clear->attempt && in.id() == slot.clear->ticket);
          in.end();
          co_await slot.clear->finish(false);
          slot.clear.reset();
          out.bytes.clear();
          break;
        case Action::PROPOSE:
        case Action::PROPOSE_CLEAR: out.bytes.back() = char(slot.admit(action, in)); break;
        case Action::ROLLED_BACK:
          slot.admit(action, in);
          if (slot.clear && slot.clear->attempt && !slot.clear->through) {
            co_await slot.clear->finish(false);
            slot.clear.reset();
          }
          out.bytes.clear();
          break;
        default:
          // Settlement is ordered before any following FRAMES and
          // carries no reply. A lost connection keeps the original hold.
          slot.admit(action, in);
          out.bytes.clear();
          break;
      }
    }
  } else if (type == 3) {
    auto key = in.text();
    auto& slot = *routes.at(key);
    auto& route = slot.route;
    KJ_REQUIRE(!slot.closed && !slot.open && slot.verified &&
        !opens.contains(id) && route.objectName == in.text() && route.storageId == in.text() &&
        route.facet == in.word() && route.parent == in.word() && route.name == in.text());
    auto salts = in.take(8);
    KJ_REQUIRE(in.word() == slot.frames);
    if (slot.frames) {
      auto& end = slot.image.local->wal->end;
      for (size_t i = 0; i < salts.size(); ++i)
        KJ_REQUIRE(uint8_t(salts[i]) == end[i ^ 3], "different WAL generation");
    }
    in.take(24);  // WAL size, database size and the child's monotonic clock.
    const auto openNs = in.id();
    in.end();
    slot.open = id;
    opens.emplace(id, &slot);
    if (slot.reports.opened) slot.reports.opened(openNs);
    out.byte(7);
    out.id(id);
    out.byte(0);
  } else if (type == 2) {
    auto& slot = *opens.at(id);
    KJ_REQUIRE(slot.receiver.get() && !slot.closed);
    auto before = slot.receiver->position();
    auto started = kj::systemPreciseMonotonicClock().now();
    auto [request, result] = co_await slot.receiver->deliver(std::move(body), deadlineMs);
    if (result != Confirmation::CONFIRMED || !slot.image.answers()) lose(slot);
    bool clearing = slot.clear && slot.clear->through > before &&
        slot.clear->through <= slot.receiver->position();
    if (clearing && !slot.unconfirmed) {
      // A clear is an ordinary confirmed commit. Only this delivery may
      // finish its saved subtree, before this or a later ACK can escape.
      try {
        co_await slot.clear->finish(true);
        slot.clear.reset();
      } catch (const kj::Exception&) {
        lose(slot);
      }
    } else if (clearing && slot.reports.lateClear) {
      // The commit left the owner. The reply stays a timeout.
      slot.leaveClear(true);
    }
    out.byte(1);
    out.id(request);
    out.byte(slot.unconfirmed ? ACK_TIMEOUT : 0);
    if (slot.unconfirmed) {
      if (slot.reports.confirmationFailed) slot.reports.confirmationFailed();
    } else if (slot.reports.confirmed) {
      const auto elapsed = kj::systemPreciseMonotonicClock().now() - started;
      slot.reports.confirmed(slot.receiver->position() - before, (elapsed / kj::MICROSECONDS) / 1000.0);
    }
    co_return std::move(out.bytes);
  } else if (type == 8) {
    // MSG_GAVE_UP is a lost client reply, never a rollback. The owner
    // still has to finish the original append, even after the child exits.
    auto request = in.id();
    auto key = in.text();
    in.id();  // Child monotonic time.
    in.end();
    auto found = opens.find(id);
    if (found == opens.end()) co_return std::string{};
    auto& slot = *found->second;
    if (!slot.closed && slot.receiver.get() && slot.receiver->canGiveUp(request) &&
        key == slot.route.objectName + "/" + std::to_string(slot.route.facet)) {
      lose(slot);
    }
  } else if (type == 4) {
    auto& slot = *opens.at(id);
    KJ_REQUIRE(slot.receiver.get() && !slot.closed &&
        in.text() == slot.route.objectName + "/" + std::to_string(slot.route.facet));
    in.take(40);  // Generation, salts, frame counts, database size and start time.
    const auto checkpointNs = in.id();
    in.text();  // Checkpoint reason.
    const auto walBytes = in.id();
    in.end();
    if (slot.reports.checkpointed) slot.reports.checkpointed(checkpointNs, walBytes);
  } else if (type == 9 || type == 11) {
    // Notifications are not evidence for a commit. A late callback
    // from a closed open cannot update its successor's alarm or relay.
    auto found = opens.find(id);
    if (found == opens.end()) co_return std::string{};
    auto& slot = *found->second;
    if (!slot.receiver.get() || slot.closed || slot.unconfirmed || slot.route.facet || !slot.image.writerCurrent())
      co_return std::string{};
    auto& name = slot.route.objectName;
    if (type == 9) {
      auto key = in.text();
      auto object = in.text();
      auto facet = in.word();
      auto set = in.byte();
      auto time = in.id();
      in.id();  // Kernel monotonic time.
      in.end();
      if (object == name && key == name + "/0" && !facet && set <= 1 && (set || !time)) {
        if (slot.reports.observedAlarm)
          slot.reports.observedAlarm->reported(set ? std::optional(time) : std::nullopt);
        if (slot.reports.alarm) slot.reports.alarm(time);
      }
    } else {
      auto object = in.text();
      auto code = in.text();
      in.end();
      if (object == name) {
        slot.seal();
        if (!slot.retirement) slot.retirement.emplace(Slot::Retirement{});
        if (slot.reports.reset) slot.reports.reset(code);
      }
    }
  } else if (type == 13) {
    auto& slot = *bindings.at(id);
    KJ_REQUIRE(slot.receiver.get() == nullptr);
    slot.seal();
    slot.closed = slot.abandoned = true;
    bindings.erase(id);
    if (slot.open) opens.erase(slot.open);
    // This slot takes no other binding. It goes when the object has closed.
    if (slot.route.facet) closeTree(slot.route.objectName);
  } else if (type == 7) {
    auto& slot = *opens.at(id);
    KJ_REQUIRE(!slot.closed && in.text() == slot.route.objectName + "/" + std::to_string(slot.route.facet));
    in.take(16);
    in.end();
    slot.seal();
    slot.closed = true;
    slot.closedAt = slot.owner.monotonicMs();
    slot.gate.disconnect();
    opens.erase(id);
    bindings.erase(slot.binding);
  } else {
    KJ_FAIL_REQUIRE("unexpected writer message", type);
  }
  in.end();
  co_return std::move(out.bytes);
}
}  // namespace coworkerd::data
