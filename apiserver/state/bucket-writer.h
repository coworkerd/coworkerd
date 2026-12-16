#pragma once

#include "bucket-claims.h"
#include "bucket-registry.h"
#include "state/bucket-changes.h"

#include <kj/debug.h>

#include <chrono>
#include <set>
#include <vector>

namespace coworkerd::control {

// One admitted API or tool instance on its event loop. The owner keeps
// the fixed object client and writer exclusion alive until requests drain.
// check() is also the periodic compatibility check. Individual mutations
// recheck REWRITE and the live writer fence immediately before dispatch.
template <typename Objects>
class BucketWriter final {
public:
  using Stop = typename BucketNamespaces<Objects>::Stop;
  struct Options {
    std::string defaultHost;
    state::ManifestLimits limits;
    uint64_t minimumAgeMs, readBudget;
    std::function<bool()> canWrite;
    Stop stopNamespace;
  };

  BucketWriter(Objects& objects, state::Bucket expected, state::MemberFeatures local, Options options)
      : expected(std::move(expected)), local(std::move(local)), options(std::move(options)),
        markers(objects), storage(objects, markers, this->expected, this->local,
            [this] { return !stopped && this->options.canWrite(); },
            this->options.minimumAgeMs, this->options.readBudget, [this] { stop(); }),
        listing(objects, [this] { return storage.checkWriter(); }),
        transport{objects, storage, this->local.role} {
    KJ_REQUIRE(!this->local.memberId.empty() && (this->local.role == state::MemberFeatures::CONTROL_PLANE ||
        this->local.role == state::MemberFeatures::TOOL), "expected an admitted control writer");
    KJ_REQUIRE(bool(this->options.canWrite) && bool(this->options.stopNamespace) &&
        hostnameValid(this->options.defaultHost), "incomplete control writer");
  }
  KJ_DISALLOW_COPY_AND_MOVE(BucketWriter);

  kj::Promise<void> check() {
    KJ_REQUIRE(!stopped, "control writer stopped");
    co_await storage.checkCompatibility(state::Access::READ);
    KJ_REQUIRE(!stopped, "incompatible control bucket");
    ready = true;
  }

  bool isStopped() const { return stopped; }

  void stop() {
    stopped = true;
    idle.clear();
  }

  kj::Promise<std::optional<state::Manifest>> read(std::string id) {
    requireReady();
    co_await check();
    auto result = co_await reader.names.tenants.read(std::move(id));
    KJ_REQUIRE(!stopped, "control writer stopped during read");
    co_return std::move(result);
  }

  kj::Promise<RegistrationResult> create(TenantRegistrationRequest request) {
    auto stream = take();
    std::set<std::string> seen;
    KJ_REQUIRE(request.hostnames.size() <= request.quotas.hostnames, "hostname quota exceeded");
    for (const auto& host: request.hostnames) {
      KJ_REQUIRE(hostnameValid(host) && host != options.defaultHost && seen.insert(host).second,
          "invalid initial hostname");
    }
    RegistrationResult result;
    {
      BucketRegistry<Objects> registry(stream->names, markers, expected, local, nowUnixMs());
      result = co_await registry.create(std::move(request));
    }
    if (!stopped) idle.push_back(kj::mv(stream));
    co_return std::move(result);
  }

  // One request, never an automatic replay. Only a completed operation
  // returns its serial publishers to the pool. On error or cancellation
  // abandon the streams so a later request cannot finish this one's work.
  kj::Promise<PublishedTenant> publish(std::string id, ConditionalEdit edit) {
    auto stream = take();
    PublishedTenant result;
    {
      BucketRegistry<Objects> registry(stream->names, markers, expected, local, nowUnixMs());
      auto operation = registry.beginDeployment(std::move(id), std::move(edit));
      result = co_await operation.publish();
    }
    if (!stopped) idle.push_back(kj::mv(stream));
    co_return std::move(result);
  }

private:
  const state::Bucket expected;
  const state::MemberFeatures local;
  const Options options;
  bool ready = false, stopped = false;
  state::integration::SetupStore<Objects> markers;
  BucketTenantStorage<Objects> storage;
  state::BucketChanges<Objects> listing;
  NamespaceObjects<Objects> transport;
  state::ManifestContentGraph graph;

  // One set of publication positions per simultaneous operation, never
  // per tenant. A held PUT cannot serialize a different tenant. A second
  // operation on a settled stream advances that same writer's sequence.
  struct Stream {
    explicit Stream(BucketWriter& owner)
        : changes(owner.listing, 1000), claims(owner.storage, owner.options.defaultHost),
          names(owner.transport, claims, changes, state::newChangeWriter(), state::newChangeWriter(),
              owner.options.limits, owner.graph, owner.options.stopNamespace) {
      claims.bind(names.tenants);
    }
    state::PagedChangeStore changes;
    BucketClaims<Objects> claims;
    BucketNamespaces<Objects> names;
  };
  // Reads only use the stateless TenantStore::read path. A large list
  // or many simultaneous reads cannot allocate new publication streams.
  Stream reader{*this};
  std::vector<kj::Own<Stream>> idle;

  void requireReady() const {
    KJ_REQUIRE(ready && !stopped, "control bucket is not active");
  }

  kj::Own<Stream> take() {
    requireReady();
    if (idle.empty()) return kj::heap<Stream>(*this);
    auto stream = kj::mv(idle.back());
    idle.pop_back();
    return stream;
  }

  static uint64_t nowUnixMs() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
  }
};

}  // namespace coworkerd::control
