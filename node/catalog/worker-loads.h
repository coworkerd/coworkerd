#pragma once

#include "../invocation-leases.h"
#include "worker-source.h"
#include "coworkerd.capnp.h"

namespace coworkerd::catalog {

// CONTROL only. A load check can fetch before the invocation has a
// lease. Give it a distinct, scoped id. The future invocation id is
// attribution only, never authority to load code during the check.
class WorkerLoads final {
public:
  explicit WorkerLoads(const InvocationLeases& leases): leases(leases) {}
  KJ_DISALLOW_COPY_AND_MOVE(WorkerLoads);

  // Only the executing node supplies secrets. Select a single view for
  // the entire descriptor and never look up a missing value in another one.
  enum class Definition { INLINE, REFERENCED };
  static void describe(v1::rpc::InvocationDescriptor::Builder descriptor, const VersionDefinition& version,
      const WorkerSource* source, const DeploymentState* files, Definition definition = Definition::INLINE) {
    KJ_REQUIRE((source != nullptr) != (files != nullptr), "ambiguous Worker source");
    KJ_REQUIRE(!source || &source->version() == &version, "Worker descriptor changed after admission");
    descriptor.setWorkerId(version.workerId.c_str());
    descriptor.setVersionId(version.versionId.c_str());
    if (definition == Definition::INLINE) {
      descriptor.setCompatibilityDate(version.compatibilityDate.c_str());
      descriptor.setMainModule(version.mainModule.c_str());
    }
    descriptor.setContentHash((source ? source->loaderPin().contentHash : version.contentHash).c_str());
    descriptor.setDefinitionHash(version.definitionHash.c_str());
    descriptor.setFormat(version.format.c_str());
    if (!version.secrets.empty()) {
      auto secrets = descriptor.initSecrets(version.secrets.size());
      for (size_t i = 0; i < version.secrets.size(); ++i) {
        const auto& name = version.secrets[i];
        const std::string* value;
        if (source) {
          value = &source->bound().secrets.at(name);
        } else {
          const auto* secret = files->secret(version.workerId, name);
          KJ_REQUIRE(secret != nullptr, "secret unavailable at dispatch", version.workerId.c_str(), name.c_str());
          value = &secret->value;
        }
        secrets[i].setName(name.c_str());
        secrets[i].setValue(capnp::Text::Reader(value->data(), value->size()));
      }
    }
  }

  class Probe final {
  public:
    Probe(WorkerLoads& loads, std::string id, std::string forInvocation,
        std::string process, uint64_t generation, double deadline,
        std::shared_ptr<const WorkerSource> source)
        : loads(loads), id(std::move(id)), forInvocation(std::move(forInvocation)),
          process(std::move(process)), generation(generation), deadline(deadline), source(std::move(source)) {
      KJ_REQUIRE(this->id != this->forInvocation, "load check requires a distinct id");
      install();
    }

    // A trial has no future invocation. Its own id carries attribution
    // and lasts only until the quarantine request finishes or is canceled.
    struct Trial {};
    Probe(WorkerLoads& loads, Trial, std::string id, std::string process, uint64_t generation,
        double deadline, std::shared_ptr<const WorkerSource> source)
        : loads(loads), id(std::move(id)), forInvocation(this->id), process(std::move(process)),
          generation(generation), deadline(deadline), source(std::move(source)) {
      install();
    }
    ~Probe() { loads.probes.erase(id); }
    KJ_DISALLOW_COPY_AND_MOVE(Probe);

  private:
    friend class WorkerLoads;
    void install() {
      KJ_REQUIRE(source != nullptr && !id.empty() && !forInvocation.empty() && !process.empty(),
          "invalid Worker probe");
      KJ_REQUIRE(!loads.leases.find(id) && loads.probes.emplace(id, this).second, "duplicate Worker probe");
    }
    WorkerLoads& loads;
    std::string id, forInvocation, process;
    uint64_t generation;
    double deadline;
    std::shared_ptr<const WorkerSource> source;
  };

  // The source to read once this returns. No check needs repeating then.
  struct Reply { std::string invocationId; std::shared_ptr<const WorkerSource> source; };

  Reply fetch(const std::string& id, const VersionPin& requested, const std::string& process,
      const std::string& generation, double now) const {
    const auto* lease = leases.find(id);
    if (auto it = probes.find(id); it != probes.end()) {
      const auto& probe = *it->second;
      KJ_REQUIRE(!lease && now < probe.deadline && process == probe.process &&
          generation == std::to_string(probe.generation) && requested == probe.source->loaderPin(), "stale Worker probe");
      return {probe.forInvocation, probe.source};
    }
    KJ_REQUIRE(lease && lease->workerSource && lease->executionSource && lease->live(now),
        "Worker source requires a live execution");
    const auto& owner = *lease->executionSource;
    KJ_REQUIRE(owner.worker == requested.workerId && owner.version == requested.versionId &&
        owner.processId == process && std::to_string(owner.processGeneration) == generation &&
        requested == lease->workerSource->loaderPin(),
        "Worker execution changed");
    return {id, lease->workerSource};
  }

private:
  const InvocationLeases& leases;
  std::map<std::string, const Probe*> probes;
};

}  // namespace coworkerd::catalog
