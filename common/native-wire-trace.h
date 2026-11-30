#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdio>

namespace coworkerd::native {

struct WriteCredits {
  size_t window = 0;
  size_t bytes = 0;
  size_t senders = 0;
};

class WireTrace {
public:
  void record(const char* side, uint64_t generation, uint64_t owner, uint64_t session,
      const WriteCredits& credits, size_t queued, size_t active, size_t largest, size_t framing) {
    if (queued <= queuedPeak && active <= activePeak && queued + active <= retainedPeak &&
        largest <= messagePeak && credits.bytes <= creditPeak && credits.senders <= sendersPeak) return;
    if (queued > queuedPeak) queuedPeak = queued;
    if (active > activePeak) activePeak = active;
    if (queued + active > retainedPeak) retainedPeak = queued + active;
    if (largest > messagePeak) messagePeak = largest;
    if (credits.bytes > creditPeak) creditPeak = credits.bytes;
    if (credits.senders > sendersPeak) sendersPeak = credits.senders;
    std::fprintf(stderr,
        "[native-write-trace] {\"side\":\"%s\",\"generation\":%llu,\"owner\":%llu,\"session\":%llu,"
        "\"window\":%zu,\"credit\":%zu,\"senders\":%zu,\"queued\":%zu,\"active\":%zu,"
        "\"largest\":%zu,\"framing\":%zu}\n",
        side, (unsigned long long)generation, (unsigned long long)owner, (unsigned long long)session,
        credits.window, credits.bytes, credits.senders, queued, active, largest, framing);
  }

private:
  size_t queuedPeak = 0;
  size_t activePeak = 0;
  size_t retainedPeak = 0;
  size_t messagePeak = 0;
  size_t creditPeak = 0;
  size_t sendersPeak = 0;
};

} // namespace coworkerd::native

