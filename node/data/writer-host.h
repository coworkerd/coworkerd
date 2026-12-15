#pragma once

#include "control-peers.h"
#include "state/namespaces.h"
#include <atomic>
#include "process-writers.h"

namespace coworkerd::data {

class NamespaceRevocations;

// Supplied by the process registration, never decoded from the child.
struct WriterDispatch {
  uint32_t pid;
  uint64_t generation;
  uint64_t dataEpoch;
  UploadPolicy policy;
};

// The selected image owns an immutable fd. No LocalDatabase, NodeImage,
// event-loop callbacks or storage clients accompany this message. CONTROL
// alone owns the two lifetime tokens and sets the final admission flag.
struct WriterOpening {
  SessionStart start;
  state::NamespaceRegistration space;
  TermRecord winner;
  File cut;
  std::shared_ptr<const ReplayResult> image;
  std::vector<ListedObject> listing;
  WriterDispatch process;
  // Both registries synchronize their own data. Per-record holds,
  // callbacks and pending promises stay on the loop that created them.
  std::shared_ptr<NamespaceRevocations> revocations;
  std::shared_ptr<NodeUploadBudget> uploads;
  std::weak_ptr<const uint8_t> owner, admission;
  std::shared_ptr<const std::atomic<bool>> served;

  const Database& db() const { return image->history.database(); }
  Term term() const { return {WRITE_GENERATION, winner.number}; }
  bool owns() const;
  WriterRoute route() const;
};

// All borrows into the account, the size history, O5 and its uploader
// stay on LOG. EOF releases only the channel. Losing an answer to a
// drain must never cause a second ledger to be installed.
class WriterHost {
public:
  using Opening = std::shared_ptr<const WriterOpening>;
  using Latest = std::function<kj::Promise<bool>(Opening)>;
  WriterHost(DurableLog&, kj::Timer&, Latest);
  ~WriterHost() noexcept;
  KJ_DISALLOW_COPY_AND_MOVE(WriterHost);

  kj::Promise<void> install(Opening);
  kj::Promise<void> serve(uint32_t pid, uint64_t generation, kj::OwnFd);
  kj::Promise<void> attached(Opening);
  kj::Promise<uint64_t> drain(Opening);
  void forget(Opening);

private:
  struct Writer;
  struct Process;
  Process& process(uint32_t pid, uint64_t generation);
  DurableLog& log;
  kj::Timer& timer;
  std::shared_ptr<NodeUploadBudget> budget;
  Latest latest;
  GrowthAccount growth;
  std::map<std::string, std::unique_ptr<Writer>> streams;
  std::map<std::pair<uint32_t, uint64_t>, std::unique_ptr<Process>> children;
};

}  // namespace coworkerd::data
