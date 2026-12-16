#pragma once

#include "../control.h"
#include "registration-response.h"
#include "support.h"

#include <set>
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
    std::optional<std::string> secret = {}, state::MemberFeatures::Role role = state::MemberFeatures::CONTROL_PLANE);

// Only active definitions are needed. Compare with the previous view
// when a deployment might invalidate a retained service binding.
std::map<std::string, std::string> activeWorkerProblems(const WorkerSnapshot&, std::span<const SecretsKey>);

struct WorkerTarget {
  std::string tenant, worker;
  uint64_t nowUnixMs;
};

// Keep the refusal, changedBase and any borrowed immutable snapshot alive
// through publish(). On rejection the edit sets refusal and throws. If
// changedBase is set, re-read the manifest and definitions before rebuilding.
// A settled no-op leaves both clear. Storage errors propagate.
// A tool removal may take several interdependent Workers offline in
// one revision. Only bindings from Workers that stay active block it.
ConditionalEdit removeWorkers(std::string tenant, std::set<std::string> names, uint64_t now,
    state::MemberFeatures::Role, const WorkerSnapshot&, std::optional<ApiAnswer>& refusal, bool& changedBase);
ConditionalEdit removeWorker(WorkerTarget, const WorkerSnapshot&,
    std::optional<ApiAnswer>& refusal, bool& changedBase);
ConditionalEdit deleteWorkerVersion(WorkerTarget, std::string version, std::optional<ApiAnswer>& refusal);
// The raw edit does not settle a prior interruption. Use
// WorkerManagement::setLimits for the PATCH response.
ConditionalEdit setWorkerLimits(WorkerTarget, WorkerLimits, std::optional<ApiAnswer>& refusal);
// The raw edit only covers immediate refusals. Use WorkerManagement::putSecret
// for PUT so the final publication refusal is filtered as well.
// On successful publication, created describes the winning edit's base.
ConditionalEdit putWorkerSecret(WorkerTarget, std::string name, const SecretsKey&, std::string value,
    std::optional<ApiAnswer>& refusal, bool* created = nullptr,
    state::MemberFeatures::Role role = state::MemberFeatures::CONTROL_PLANE);
ConditionalEdit deleteWorkerSecret(WorkerTarget, std::string name, const WorkerSnapshot&,
    std::optional<ApiAnswer>& refusal, bool& changedBase,
    state::MemberFeatures::Role role = state::MemberFeatures::CONTROL_PLANE);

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

  // --max-retries counts fresh computations, including a changed base
  // discovered while fetching the active definition. Never replay an
  // interrupted publication here.
  kj::Promise<PublishedTenant> publish(std::string id, ConditionalEdit edit, std::optional<unsigned>& remaining) {
    if (!remaining) return writer.publish(std::move(id), std::move(edit));
    return writer.publish(std::move(id), [edit = std::move(edit), &remaining](const state::Manifest& base) {
      if (!*remaining) failConflict("Worker edit retry limit reached");
      --*remaining;
      return edit(base);
    });
  }

  // Return the confirmed publication for the handler's receipt, or the
  // final API error. A limit imposed by the writer can reject an otherwise
  // valid edit. Keep only a fingerprint while the sealed edit is retried.
  kj::Promise<std::variant<PublishedTenant, ApiAnswer>> putSecret(WorkerTarget target,
      std::string name, const SecretsKey& key, std::string value, bool* created = nullptr,
      std::optional<unsigned> remaining = {}) {
    auto id = target.tenant;
    auto length = value.size();
    auto fingerprint = length >= 8 ? sha256Hex(value) : std::string{};
    std::optional<ApiAnswer> refusal;
    auto edit = putWorkerSecret(std::move(target), std::move(name), key, std::move(value), refusal, created,
        writer.local.role);
    try {
      co_return co_await publish(std::move(id), std::move(edit), remaining);
    } catch (const kj::Exception& error) {
      auto answer = refusal ? std::move(*refusal) : tenantRequest::failure(error);
      std::string_view reason = answer.reason;
      if (length >= 8 && length <= reason.size()) {
        for (size_t i = 0; i <= reason.size() - length; ++i)
          if (sha256Hex(reason.substr(i, length)) == fingerprint)
            co_return ApiAnswer::error(422, "SECRET_REFUSED", {});
      }
      co_return std::move(answer);
    }
  }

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
    // A matching PATCH did not attempt a manifest create. Propagate a
    // hint or notice failure without claiming ownership of this revision.
    co_await writer.storage.publishCurrent(revision);
    co_await writer.storage.checkWriter();
    state::Change change;
    change.revisions.emplace(id, current->revision);
    result.change = co_await replay->notices.append(std::move(change));
    if (!writer.isStopped()) idle.push_back(kj::mv(replay));
    co_return std::move(result);
  }
};

}  // namespace coworkerd::control
