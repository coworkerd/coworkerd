// Linux-only diagnostic for the design's normal-priority request/completion queues.
#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <poll.h>
#include <string_view>
#include <sys/eventfd.h>
#include <sys/timerfd.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {
constexpr uint64_t NANOSECONDS = 1000000000;
constexpr uint64_t PERIOD = 500000;
constexpr uint64_t BACKGROUND_NS = 100000;
constexpr size_t CALLERS = 2;
constexpr size_t CAPACITY = 4096;
constexpr size_t SLICE = 32;

void require(bool ok, const char* message) {
  if (!ok) {
    std::fprintf(stderr, "%s (errno %d)\n", message, errno);
    std::exit(1);
  }
}

uint64_t clockNs(clockid_t clock = CLOCK_MONOTONIC) {
  timespec now{};
  require(clock_gettime(clock, &now) == 0, "clock_gettime");
  return uint64_t(now.tv_sec) * NANOSECONDS + uint64_t(now.tv_nsec);
}

timespec timestamp(uint64_t ns) {
  return {time_t(ns / NANOSECONDS), long(ns % NANOSECONDS)};
}

struct Fd {
  explicit Fd(int fd): fd(fd) { require(fd >= 0, "create fd"); }
  Fd(const Fd&) = delete;
  ~Fd() { close(fd); }
  const int fd;
};

uint64_t readCounter(int fd) {
  uint64_t count = 0;
  ssize_t bytes;
  do { bytes = read(fd, &count, sizeof(count)); } while (bytes < 0 && errno == EINTR);
  require(bytes == sizeof(count) && count > 0, "read event or timer counter");
  return count;
}

struct Record {
  uint64_t seq, sentNs, token;
  unsigned caller;
};

uint64_t tokenFor(uint64_t seq, unsigned caller) {
  return (seq + caller + 1) * UINT64_C(0x9e3779b97f4a7c15);
}

void handle(Record& entry) {
  require(entry.token == tokenFor(entry.seq, entry.caller), "request token mismatch");
  entry.token = ~entry.token;
}

class Inbox {
public:
  int fd() const { return wake.fd; }
  size_t peak() const { return highWater; }  // Read after joining all producers and the consumer.

  void push(Record entry) {
    bool notify;
    {
      const std::lock_guard lock(mutex);
      require(size < ring.size(), "mailbox full");
      notify = size == 0;
      ring[(head + size) % ring.size()] = entry;
      ++size;
      highWater = std::max(highWater, size);
    }
    if (notify) {
      const uint64_t one = 1;
      ssize_t bytes;
      do { bytes = write(wake.fd, &one, sizeof(one)); } while (bytes < 0 && errno == EINTR);
      require(bytes == sizeof(one), "wake mailbox owner");
    }
  }

  bool take(std::array<Record, SLICE>& batch, size_t& taken) {
    const std::lock_guard lock(mutex);
    taken = std::min(size, batch.size());
    for (size_t i = 0; i < taken; ++i) batch[i] = ring[(head + i) % ring.size()];
    head = (head + taken) % ring.size();
    size -= taken;
    return size > 0;
  }

private:
  Fd wake{eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK)};
  std::mutex mutex;
  std::array<Record, CAPACITY> ring{};
  size_t head = 0, size = 0, highWater = 0;
};

struct Result {
  std::vector<uint64_t> latency;
  uint64_t cpuNs = 0, endNs = 0, missedTicks = 0, handled = 0;
};

void runLoop(unsigned caller, bool queued, unsigned batchSize, uint64_t ticks,
    uint64_t start, Inbox& requests, std::array<Inbox, CALLERS>& replies, Result& result) {
  const bool owner = caller == CALLERS;
  const auto base = start + caller * PERIOD / (CALLERS + 1);
  const uint64_t expected = owner ? (queued ? ticks * batchSize * CALLERS : 0) : ticks * batchSize;
  if (!owner) result.latency.reserve(expected);
  Fd timer{timerfd_create(CLOCK_MONOTONIC, TFD_CLOEXEC)};
  const itimerspec schedule{timestamp(PERIOD), timestamp(base)};
  require(timerfd_settime(timer.fd, TFD_TIMER_ABSTIME, &schedule, nullptr) == 0, "arm timer");
  Inbox& inbox = owner ? requests : replies[caller];
  pollfd fds[] = {{timer.fd, POLLIN, 0}, {queued ? inbox.fd() : -1, POLLIN, 0}};
  uint64_t tick = 0;
  bool more = false;
  const uint64_t cpuStart = clockNs(CLOCK_THREAD_CPUTIME_ID);
  while (tick < ticks || result.handled < expected) {
    int ready;
    do { ready = poll(fds, 2, more ? 0 : 5000); } while (ready < 0 && errno == EINTR);
    require(ready >= 0 && (ready > 0 || more), "poll timed out or failed");
    require(((fds[0].revents | fds[1].revents) & (POLLERR | POLLHUP | POLLNVAL)) == 0, "poll fd error");
    if (fds[0].revents & POLLIN) {
      const uint64_t elapsed = std::min(readCounter(timer.fd), ticks - tick);
      if (elapsed > 1) result.missedTicks += elapsed - 1;
      for (uint64_t i = 0; i < elapsed; ++i, ++tick) {
        const auto busyUntil = clockNs() + BACKGROUND_NS;
        while (clockNs() < busyUntil) {}
        if (owner) continue;
        for (unsigned j = 0; j < batchSize; ++j) {
          const uint64_t seq = tick * batchSize + j;
          Record entry{seq, clockNs(), tokenFor(seq, caller), caller};
          if (queued) {
            requests.push(entry);
          } else {
            handle(entry);
            require(entry.token == ~tokenFor(seq, caller), "inline result mismatch");
            result.latency.push_back(clockNs() - entry.sentNs);
            ++result.handled;
          }
        }
      }
      if (tick == ticks) fds[0].fd = -1;
    }
    if (fds[1].revents & POLLIN) readCounter(inbox.fd());
    if (queued && ((fds[1].revents & POLLIN) || more)) {
      std::array<Record, SLICE> records{};
      size_t count;
      more = inbox.take(records, count);
      for (size_t i = 0; i < count; ++i) {
        auto& entry = records[i];
        require(entry.caller < CALLERS, "invalid caller");
        if (owner) {
          handle(entry);
          replies[entry.caller].push(entry);
        } else {
          require(entry.caller == caller && entry.seq == result.handled &&
              entry.token == ~tokenFor(entry.seq, caller), "wrong reply, sequence or caller");
          result.latency.push_back(clockNs() - entry.sentNs);
        }
        ++result.handled;
      }
    }
  }
  require(result.handled == expected, "incorrect operation count");
  result.cpuNs = clockNs(CLOCK_THREAD_CPUTIME_ID) - cpuStart;
  result.endNs = clockNs();
}

unsigned parse(std::string_view text) {
  unsigned parsed = 0;
  auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), parsed);
  require(error == std::errc() && end == text.data() + text.size() && parsed > 0, "invalid number");
  return parsed;
}
}  // namespace

int main(int argc, char** argv) {
  require(argc == 4, "usage: mailbox-prototype local|queued batch-size seconds");
  const bool queued = std::string_view(argv[1]) == "queued";
  require(queued || std::string_view(argv[1]) == "local", "invalid mode");
  const unsigned batch = parse(argv[2]), seconds = parse(argv[3]);
  require(batch <= 64 && seconds <= 30, "rate or duration exceeds prototype limit");
  const uint64_t ticks = seconds * (NANOSECONDS / PERIOD);
  Inbox requests;
  std::array<Inbox, CALLERS> replies;
  std::array<Result, CALLERS + 1> results;
  const uint64_t start = clockNs() + 250000000;
  std::array<std::thread, CALLERS + 1> loops;
  for (unsigned i = 0; i < loops.size(); ++i)
    loops[i] = std::thread([&, i] { runLoop(i, queued, batch, ticks, start, requests, replies, results[i]); });
  for (auto& loop : loops) loop.join();
  auto& latency = results[0].latency;
  latency.insert(latency.end(), results[1].latency.begin(), results[1].latency.end());
  std::sort(latency.begin(), latency.end());
  const uint64_t end = std::max({results[0].endNs, results[1].endNs, results[2].endNs});
  std::printf("{\"mode\":\"%s\",\"offeredPerSecond\":%lu,\"count\":%zu,\"wallNs\":%lu,"
              "\"p50Ns\":%lu,\"p99Ns\":%lu,\"cpuNs\":[%lu,%lu,%lu],"
              "\"missedTicks\":[%lu,%lu,%lu],\"queuePeak\":[%zu,%zu,%zu]}\n",
      argv[1], uint64_t(batch) * (NANOSECONDS / PERIOD) * CALLERS, latency.size(), end - start,
      latency[(latency.size() * 50 - 1) / 100], latency[(latency.size() * 99 - 1) / 100],
      results[0].cpuNs, results[1].cpuNs, results[2].cpuNs,
      results[0].missedTicks, results[1].missedTicks, results[2].missedTicks,
      requests.peak(), replies[0].peak(), replies[1].peak());
}
