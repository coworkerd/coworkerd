#pragma once

#include "config.h"
#include "tenant-line.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <sys/types.h>

namespace coworkerd {

// Shared with the daemon. Only the query thread in the forked drainer owns
// the history, including its index, rate windows and file descriptors.
struct WorkerLogCounters {
  std::atomic<uint64_t> tenantWorkers{0}, tenantKeptLines{0}, tenantDroppedLines{0}, tenantTruncatedLines{0};
  std::atomic<uint64_t> tenantEvictedLines{0}, tenantBufferBytes{0}, tenantEntries{0}, tenantOrder{0};
};

class TenantLogs {
public:
  using Write = ssize_t (*)(int, const void*, size_t);
  using Read = ssize_t (*)(int, void*, size_t, off_t);
  TenantLogs(WorkerLogCounters& counters, const WorkerLogSettings& settings, std::string directory,
      Write writeRecord = nullptr, Read scanRead = nullptr);
  ~TenantLogs();

  void backlogDrop(const std::string& tenant, uint64_t count);
  void add(const std::string& processId, const TenantLine& line, uint64_t now);
  std::string query(std::string_view request, uint64_t now);

private:
  class Impl;
  std::unique_ptr<Impl> impl;
};

}  // namespace coworkerd
