#pragma once

#include "../control.h"
#include "bucket-writer.h"

#include <span>

namespace coworkerd::control {

// One verified tenant read. Supply the definition objects under their
// manifest hashes. Inspection needs the requested versions and the active
// closure. Removal needs the other active definitions, secret deletion
// only the selected active definition. Never fetch inside a ConditionalEdit.
struct WorkerSnapshot {
  state::Manifest manifest{};
  std::map<std::string, state::CodeObject> definitions;
};

struct WorkerRoutes {
  std::string defaultHost;
  std::span<const state::Claim> verified;
  bool pathRouting = true;  // Admission only. Stored path routes continue to serve.
};

// The handler authenticates and scopes the request before reading the
// tenant. An omitted name projects the collection. Responses contain
// secret metadata only.
ApiAnswer inspectWorkers(const WorkerSnapshot&, std::span<const SecretsKey>, const WorkerRoutes&,
    std::optional<std::string> worker = {});
ApiAnswer inspectSecrets(const state::Manifest&, std::span<const SecretsKey>, std::string worker,
    std::optional<std::string> secret = {});

struct WorkerTarget {
  std::string tenant, worker;
  uint64_t nowUnixMs;
};

// Keep the refusal, changedBase and any borrowed immutable snapshot alive
// through publish(). On rejection the edit sets refusal and throws. If
// changedBase is set, re-read the manifest and definitions before rebuilding.
// A settled no-op leaves both clear. Storage errors propagate.
ConditionalEdit removeWorker(WorkerTarget, const WorkerSnapshot&,
    std::optional<ApiAnswer>& refusal, bool& changedBase);
ConditionalEdit deleteWorkerVersion(WorkerTarget, std::string version, std::optional<ApiAnswer>& refusal);
// The raw edit does not settle a prior interruption. Use
// WorkerManagement::setLimits for the PATCH response.
ConditionalEdit setWorkerLimits(WorkerTarget, WorkerLimits, std::optional<ApiAnswer>& refusal);
ConditionalEdit putWorkerSecret(WorkerTarget, std::string name, const SecretsKey&, std::string value,
    std::optional<ApiAnswer>& refusal);
ConditionalEdit deleteWorkerSecret(WorkerTarget, std::string name, const WorkerSnapshot&,
    std::optional<ApiAnswer>& refusal, bool& changedBase);

// Keep one per admitted writer. An unchanged PATCH may be a retry after
// the revision was created but before its hint or notice was published.
// Reannounce that exact head without creating a second revision.
template <typename Objects>
class WorkerManagement final {
  using Writer = BucketWriter<Objects>;
  struct Replay {
    explicit Replay(Writer& writer): stream(writer.take()), notices(stream->changes) {}
    kj::Own<typename Writer::Stream> stream;
    state::ChangeWriter notices;
  };

  Writer& writer;
  std::vector<kj::Own<Replay>> idle;

  kj::Own<Replay> take() {
    writer.requireReady();
    if (idle.empty()) return kj::heap<Replay>(writer);
    auto replay = kj::mv(idle.back());
    idle.pop_back();
    return replay;
  }

public:
  explicit WorkerManagement(Writer& writer): writer(writer) {}
  KJ_DISALLOW_COPY_AND_MOVE(WorkerManagement);

  kj::Promise<PublishedTenant> setLimits(WorkerTarget target, WorkerLimits limits,
      std::optional<ApiAnswer>& refusal) {
    auto id = target.tenant;
    auto result = co_await writer.publish(id, setWorkerLimits(std::move(target), limits, refusal));
    if (result.change) co_return std::move(result);

    // A failed or cancelled publication discards its stream. Keep the
    // same notice writer across successful serial retries.
    auto replay = take();
    auto current = co_await replay->stream->names.tenants.read(id);
    if (!current || *current != result.manifest) failConflict("Worker limits changed during publication");
    state::ManifestKey revision{id, current->revision};
    try {
      co_await writer.storage.publishCurrent(revision);
      co_await writer.storage.checkWriter();
      state::Change change;
      change.revisions.emplace(id, current->revision);
      result.change = co_await replay->notices.append(std::move(change));
    } catch (kj::Exception& error) {
      state::markTenantRevisionUnknown(error, revision);
      throw;
    }
    if (!writer.isStopped()) idle.push_back(kj::mv(replay));
    co_return std::move(result);
  }
};

}  // namespace coworkerd::control
