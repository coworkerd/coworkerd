#pragma once

#include "egress-records.h"

#include <kj/async-io.h>
#include <kj/timer.h>

#include <functional>
#include <string>

// One tunnel between the kernel (records, egress-records.h) and a target (a TCP connection that was checked and dialled).
// It knows nothing of tenants and rules. What it answers for is that an end is told as what it was, on both sides:
//
//   The target ends its side       an end record; the other direction goes on
//   The script ends its side       a FIN to the target; the other direction goes on
//   Anything else                  no end record to the kernel, and a reset instead of a FIN to the target
//
// A FIN after half of a transfer would look like its end to the target. A reset, though, throws away what the target has
// not acknowledged. So the tunnel first delivers every whole record that has arrived and waits for the acknowledgement.
// It waits after an end as well, because a close with unread data from the target is a reset too, and reads on meanwhile.
namespace coworkerd::egress {

class Tunnel {
public:
  struct Times {
    kj::Duration idle;     // without any content in either direction: the node ends the tunnel
    kj::Duration timeout;  // for a side that takes nothing, once the other one is gone
  };
  // What the target has to take when the node ends a tunnel itself: a new owner must not wait for an old connection.
  static constexpr kj::Duration NODE_END_LIMIT = 1 * kj::SECONDS;
  // Between the target's acknowledgement and the reset after a cut. A program that finds the last bytes and the reset in
  // one wake-up can take them for a normal end (a Node.js server does), so an idle one gets the time to read the bytes
  // first. No guarantee: one that is busy for longer still can. A protocol has to mark the end of its data itself.
  static constexpr kj::Duration RESET_PAUSE = 50 * kj::MILLISECONDS;

  // `target`: resets its connection when it is closed (resetOnClose()). `moved`: content as it passes, in either
  // direction.
  Tunnel(kj::Own<kj::AsyncIoStream> target, kj::Array<kj::byte> buffer, kj::Timer& timer, Times times,
      std::function<void(bool toTarget, size_t)> moved);
  ~Tunnel() noexcept(false);  // resets the target's connection unless the script's side has ended
  KJ_DISALLOW_COPY_AND_MOVE(Tunnel);

  // Relays until the kernel's connection has nothing more to give or to get. The caller then closes that at once, and
  // lets settle() finish with the target.
  kj::Promise<void> relay(kj::AsyncIoStream& kernel, kj::Array<kj::byte> scriptBuffer);
  kj::Promise<void> settle();

  // The node ends the tunnel, at any time: both directions, within NODE_END_LIMIT.
  void end(std::string reason);

  // How it ended: "" when both sides did so normally, or the script closed; "cut" when the script's side was; "reset" by
  // the target; "timeout" when a side took nothing any more; "protocol" for a kernel that broke the records; or the
  // reason given to end(), "idle" among them.
  const std::string& outcome() const { return result; }

private:
  enum class Side { RUNNING, ENDED, GONE, BROKEN, INVALID };
  kj::Promise<Side> toTarget(RecordReader& reader);
  kj::Promise<Side> toKernel(RecordWriter& writer);
  kj::Promise<void> watchIdle();
  kj::Promise<void> watchTarget();
  kj::Promise<void> discard();
  kj::Promise<void> acknowledged();
  kj::Promise<void> untilDeadline();
  kj::Promise<void> writeSettled();
  bool unacknowledged();
  bool over();
  void bound(kj::Duration limit);
  void wake();

  kj::Own<kj::AsyncIoStream> target;
  kj::Array<kj::byte> buffer;  // toKernel() and then discard(), never simultaneous reads
  kj::Timer& timer;
  const Times times;
  std::function<void(bool, size_t)> moved;
  std::string result, endedByNode;
  Side script = Side::RUNNING, remote = Side::RUNNING;  // what comes from the kernel, and what comes from the target
  bool scriptEnded = false;      // its end record was passed on as a FIN
  bool kernelClosed = false;     // after that end record
  bool targetGone = false;       // its connection has failed
  bool targetCut = false;        // and it had not ended before: an end of data that is read now is none
  bool writing = false;          // to the target
  uint64_t records = 0;
  kj::TimePoint lastMoved;
  kj::Maybe<kj::TimePoint> deadline;  // for what is left to deliver
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> changed;
};

}  // namespace coworkerd::egress
