// One tunnel between the kernel and a target: see egress-tunnel.h.
#include "egress-tunnel.h"
#include "egress-connection.h"

#include <kj/debug.h>

#ifdef __linux__
#include <linux/sockios.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#endif
#include <sys/ioctl.h>
#include <sys/socket.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <utility>

namespace coworkerd::egress {
namespace {
// The kernel of the node has no event for "everything is acknowledged".
constexpr auto FIRST_POLL = 1 * kj::MILLISECONDS, LAST_POLL = 50 * kj::MILLISECONDS;
// The node ends a tunnel: nothing more has arrived from the script when this long nothing comes.
constexpr auto QUIET = 10 * kj::MILLISECONDS;
}  // namespace

Tunnel::Tunnel(kj::Own<kj::AsyncIoStream> target, kj::Array<kj::byte> buffer, kj::Timer& timer, Times times,
    std::function<void(bool, size_t)> moved)
    : target(kj::mv(target)), buffer(kj::mv(buffer)), timer(timer), times(times), moved(std::move(moved)),
      lastMoved(timer.now()) {
  KJ_REQUIRE(this->buffer.size() == MAX_RECORD_BYTES);
}

Tunnel::~Tunnel() noexcept(false) {
  if (target.get() != nullptr && scriptEnded) endOnClose(*target);
}

void Tunnel::wake() {
  KJ_IF_SOME(f, changed) f->fulfill();
}

void Tunnel::bound(kj::Duration limit) {
  const auto until = timer.now() + limit;
  if (deadline.orDefault(until + 1 * kj::NANOSECONDS) <= until) return;
  deadline = until;
  wake();
}

void Tunnel::end(std::string reason) {
  if (endedByNode.empty()) endedByNode = std::move(reason);
  bound(NODE_END_LIMIT);
}

kj::Promise<Tunnel::Side> Tunnel::toTarget(RecordReader& reader) {
  while (true) {
    auto record = co_await reader.next();
    switch (record.kind) {
      case RecordReader::Kind::CONTENT: {
        lastMoved = timer.now();
        ++records;
        writing = true;
        bool failed = false;
        try {
          co_await target->write(record.content);
        } catch (const kj::Exception& error) {
          failed = targetGone = true;
          // A broken pipe also follows the target's normal end. Any other error took the reset's place in the socket: a
          // read finds no error there any more, only an end of data, which must not pass for the target's.
          if (!error.getDescription().contains(strerror(EPIPE))) targetCut = true;
        }
        writing = false;
        wake();
        if (failed) co_return Side::BROKEN;
        moved(true, record.content.size());
        lastMoved = timer.now();
        break;
      }
      case RecordReader::Kind::END: {
        bool failed = false;
        try {
          target->shutdownWrite();
          scriptEnded = true;
        } catch (const kj::Exception&) {
          failed = targetGone = true;
        }
        if (failed) co_return Side::BROKEN;
        script = Side::ENDED;
        wake();
        break;
      }
      case RecordReader::Kind::CLOSED:
        if (!scriptEnded) co_return Side::GONE;
        kernelClosed = true;
        co_return Side::ENDED;
      case RecordReader::Kind::INVALID:
        co_return Side::INVALID;
    }
  }
}

kj::Promise<Tunnel::Side> Tunnel::toKernel(RecordWriter& writer) {
  while (true) {
    size_t size = 0;
    bool failed = false;
    try {
      size = co_await target->tryRead(buffer.begin(), 1, buffer.size());
    } catch (const kj::Exception&) {
      failed = targetGone = true;
    }
    if (failed) co_return Side::BROKEN;
    // A write that failed with the reset may not have said so yet.
    if (size == 0 && writing) co_await writeSettled();
    if (size == 0 && targetCut) co_return Side::BROKEN;
    lastMoved = timer.now();
    try {
      if (size == 0) co_await writer.end();
      else co_await writer.content(buffer.first(size));
    } catch (const kj::Exception&) {
      failed = true;
    }
    if (failed) {
      // Not a conclusion: what the script had sent before is still read (toTarget()). The target must be able to take it.
      remote = Side::GONE;
      wake();
      co_await discard();
      co_return Side::BROKEN;
    }
    if (size == 0) co_return Side::ENDED;
    moved(false, size);
    lastMoved = timer.now();
  }
}

// A write to a dead connection fails before the event loop looks at the time again; one to a target that has only ended
// its own side may take as long as it likes, and is not waited for.
kj::Promise<void> Tunnel::writeSettled() {
  const auto until = timer.now() + QUIET;
  while (writing && timer.now() < until) co_await timer.afterDelay(FIRST_POLL);
}

kj::Promise<void> Tunnel::watchIdle() {
  while (timer.now() < lastMoved + times.idle) co_await timer.atTime(lastMoved + times.idle);
  end("idle");
}

// The target's connection fails while nobody reads it, because the script takes nothing: the script must be told all the
// same.
kj::Promise<void> Tunnel::watchTarget() {
  co_await target->whenWriteDisconnected();
  int error = 0;
  uint length = sizeof(error);
  target->getsockopt(SOL_SOCKET, SO_ERROR, &error, &length);
  // Without an error both sides have ended, or a read or write has taken it, and reports it.
  if (error == 0) co_return;
  targetGone = true;
  if (error != EPIPE) targetCut = true;  // EPIPE: reset after its normal end
  bound(times.timeout);
}

kj::Promise<void> Tunnel::relay(kj::AsyncIoStream& kernel, kj::Array<kj::byte> scriptBuffer) {
  RecordReader reader(kernel, kj::mv(scriptBuffer));
  RecordWriter writer(kernel);
  lastMoved = timer.now();
  auto fromScript = toTarget(reader).then([this](Side side) { script = side; wake(); }).eagerlyEvaluate(nullptr);
  auto fromTarget = toKernel(writer).then([this](Side side) { remote = side; wake(); }).eagerlyEvaluate(nullptr);
  auto idle = watchIdle().eagerlyEvaluate(nullptr);
  auto failure = watchTarget().eagerlyEvaluate([](kj::Exception&&) {});
  // Starts the time for the rest, and concludes nothing: more than a buffer can still wait in a closed socket.
  auto hangup = kernel.whenWriteDisconnected().then([this] { bound(times.timeout); }, [](kj::Exception&&) {})
      .eagerlyEvaluate(nullptr);
  while (true) {
    auto paf = kj::newPromiseAndFulfiller<void>();
    changed = kj::mv(paf.fulfiller);
    if (!endedByNode.empty()) {
      result = endedByNode;
      break;
    }
    if (script == Side::INVALID) {
      result = "protocol";
      bound(NODE_END_LIMIT);
      break;
    }
    if (script == Side::GONE) {
      result = "cut";
      bound(times.timeout);
      break;
    }
    // What the target had sent before is with the kernel by then.
    if (remote == Side::BROKEN || (targetGone && remote == Side::ENDED)) {
      result = "reset";
      break;
    }
    if (script == Side::ENDED && (remote == Side::ENDED || kernelClosed)) {
      bound(times.timeout);
      break;
    }
    // One side is gone, and the other one gets what had arrived.
    if (targetGone || remote == Side::GONE) bound(times.timeout);
    KJ_IF_SOME(until, deadline) {
      if (timer.now() >= until) {
        result = targetGone ? "reset" : "timeout";
        break;
      }
      co_await paf.promise.exclusiveJoin(timer.atTime(until));
    } else {
      co_await paf.promise;
    }
  }
  changed = kj::none;
  if (!endedByNode.empty()) {
    // Nothing more goes to the script. What it had sent is delivered, as far as the target takes it in time.
    fromTarget = nullptr;
    while (script == Side::RUNNING && timer.now() < KJ_ASSERT_NONNULL(deadline)) {
      const auto before = records;
      co_await timer.afterDelay(QUIET);
      if (!writing && records == before) break;
    }
  }
}

// The connection is over, whoever ended it. After the target's own end nothing else tells: a read goes on finding that
// end, also when a reset has followed it.
bool Tunnel::over() {
#ifdef __linux__
  KJ_IF_SOME(fd, target->getFd()) {
    tcp_info info{};
    socklen_t length = sizeof(info);
    return getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &length) == 0 && info.tcpi_state == TCP_CLOSE;
  }
#endif
  return false;
}

bool Tunnel::unacknowledged() {
  KJ_IF_SOME(fd, target->getFd()) {
#ifdef __linux__
    int bytes = 0;
    return ioctl(fd, SIOCOUTQ, &bytes) == 0 && bytes > 0;
#elif defined(SO_NWRITE)
    int bytes = 0;
    socklen_t length = sizeof(bytes);
    return getsockopt(fd, SOL_SOCKET, SO_NWRITE, &bytes, &length) == 0 && bytes > 0;
#endif
  }
  return false;
}

// Resolves when the target has acknowledged everything, or can acknowledge nothing any more (targetGone).
kj::Promise<void> Tunnel::acknowledged() {
  auto interval = FIRST_POLL;
  while (true) {
    // Asked first: a connection that is over with nothing left has taken it all.
    const bool dead = over();
    if (!unacknowledged()) co_return;
    if (dead) {
      targetGone = true;
      co_return;
    }
    co_await timer.afterDelay(interval);
    interval = kj::min(interval * 2, LAST_POLL);
  }
}

// end() can bring the deadline forward.
kj::Promise<void> Tunnel::untilDeadline() {
  while (timer.now() < KJ_ASSERT_NONNULL(deadline))
    co_await timer.atTime(kj::min(KJ_ASSERT_NONNULL(deadline), timer.now() + LAST_POLL));
}

// Reads what nobody will get. A target that answers what it reads stops reading when nobody takes its answers, and then
// never acknowledges the rest. Unread data would also turn an ordinary close into a reset. Returns when the target's
// connection fails, and never at its end: the target still acknowledges then.
kj::Promise<void> Tunnel::discard() {
  while (!targetGone) {
    size_t size = 0;
    try {
      size = co_await target->tryRead(buffer.begin(), 1, buffer.size());
    } catch (const kj::Exception&) {
      targetGone = true;
    }
    if (targetGone) break;
    if (size == 0) co_await kj::Promise<void>(kj::NEVER_DONE);
    moved(false, size);
    lastMoved = timer.now();
  }
}

kj::Promise<void> Tunnel::settle() {
  bool delivered = false;
  if (!targetGone && deadline != kj::none)
    co_await acknowledged().then([&] { delivered = !targetGone; }).exclusiveJoin(discard()).exclusiveJoin(untilDeadline());
  if (!delivered && (result.empty() || result == "cut")) result = targetGone ? "reset" : "timeout";
  if (delivered && !scriptEnded)
    co_await timer.afterDelay(RESET_PAUSE).exclusiveJoin(discard()).exclusiveJoin(untilDeadline());
  // Else a reset, also for a target that never takes the rest: an ordinary close would leave that to the system, for as
  // long as the target likes and beyond every limit of the node.
  if (scriptEnded && delivered) endOnClose(*target);
  target = nullptr;
}

}  // namespace coworkerd::egress
