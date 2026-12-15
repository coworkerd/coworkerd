#pragma once

#include "../invocation-leases.h"
#include "worker-source.h"

namespace coworkerd::catalog {

// CONTROL only. A load check can fetch before the invocation has a
// lease. Give it a distinct, scoped id. The future invocation id is
// attribution only, never authority to load code during the check.
class WorkerLoads final {
public:
  explicit WorkerLoads(const InvocationLeases& leases): leases(leases) {}
  KJ_DISALLOW_COPY_AND_MOVE(WorkerLoads);

  class Probe final {
  public:
    Probe(WorkerLoads& loads, std::string id, std::string forInvocation,
        std::string process, uint64_t generation, double deadline,
        std::shared_ptr<const WorkerSource> source)
        : loads(loads), id(std::move(id)), forInvocation(std::move(forInvocation)),
          process(std::move(process)), generation(generation), deadline(deadline), source(std::move(source)) {
      KJ_REQUIRE(this->source != nullptr && !this->id.empty() && !this->forInvocation.empty() &&
          this->id != this->forInvocation && !this->process.empty(), "invalid Worker probe");
      KJ_REQUIRE(!loads.leases.find(this->id) && loads.probes.emplace(this->id, this).second,
          "duplicate Worker probe");
    }
    ~Probe() { loads.probes.erase(id); }
    KJ_DISALLOW_COPY_AND_MOVE(Probe);

  private:
    friend class WorkerLoads;
    WorkerLoads& loads;
    std::string id, forInvocation, process;
    uint64_t generation;
    double deadline;
    std::shared_ptr<const WorkerSource> source;
  };

  struct Reply { std::string invocationId, body; };

  Reply fetch(const std::string& id, const VersionPin& requested, const std::string& process,
      const std::string& generation, double now) const {
    const auto* lease = leases.find(id);
    if (auto it = probes.find(id); it != probes.end()) {
      const auto& probe = *it->second;
      KJ_REQUIRE(!lease && now < probe.deadline && process == probe.process &&
          generation == std::to_string(probe.generation), "stale Worker probe");
      return {probe.forInvocation, probe.source->sourceJson(requested)};
    }
    KJ_REQUIRE(lease && lease->workerSource && lease->executionSource && lease->live(now),
        "Worker source requires a live execution");
    const auto& owner = *lease->executionSource;
    KJ_REQUIRE(owner.worker == requested.workerId && owner.version == requested.versionId &&
        owner.processId == process && std::to_string(owner.processGeneration) == generation,
        "Worker execution changed");
    return {id, lease->workerSource->sourceJson(requested)};
  }

private:
  const InvocationLeases& leases;
  std::map<std::string, const Probe*> probes;
};

}  // namespace coworkerd::catalog
