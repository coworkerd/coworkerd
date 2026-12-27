#pragma once

#include "keys.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

// docs/bucket-format.md §§5–6, 11 and docs/durable-data-format.md §9.4.
// One immutable marker covers both halves. The caller supplies the format
// number supported by this build. No legacy bucket is converted.
namespace coworkerd::state {

struct Bucket {
  uint64_t format;
  std::string clusterId;
  bool operator==(const Bucket&) const = default;
};
// Keep this proposal across lost replies. Draw another only for a new bucket.
Bucket newBucket(uint64_t supportedFormat);

struct Feature {
  enum Kind { MAY_IGNORE, MUST_UNDERSTAND };
  std::string name;
  Kind kind;
  uint64_t format;
  bool operator==(const Feature&) const = default;
};
struct MemberFeatures {
  enum Role { NODE, CONTROL_PLANE, TOOL };
  std::string memberId, clusterId;
  std::set<std::string> known;
  Role role = NODE;
  bool operator==(const MemberFeatures&) const = default;
};
enum class BucketError { NONEMPTY, MISSING, LEGACY_MARKER, CHANGED, FORMAT, WRONG_CLUSTER,
                         UNKNOWN_FEATURE, MEMBER_NOT_READY, FEATURE_NOT_READY, OPTIONAL_HASH_FIELD };
enum class Access { READ, REWRITE, HASHED_OBJECT };
std::string encodeBucket(const Bucket&);
// Encode only the verified bucket's format number in a JSON object (§4).
// Supply the same bytes to facet deletion and alarm adapters
// (docs/durable-data-format.md §§2, 11). Readers decide from names alone.
std::string formatOnlyBody(uint64_t format);
std::optional<Bucket> decodeBucket(std::string_view);
std::string encodeFeature(const Feature&);
std::optional<Feature> decodeFeature(std::string_view);

// For READ and REWRITE pass the registry. For HASHED_OBJECT pass the
// extensions used by the object and their actual registrations. Local
// capability alone cannot authorize an extension. See checkHashedObject.
std::optional<BucketError> checkFeatures(Access, std::span<const Feature>, const MemberFeatures& local,
    std::span<const Feature> registrations = {});
bool canRegister(const Feature&, std::span<const MemberFeatures> members);
bool sameCluster(const Bucket&, const MemberFeatures& peer);

// docs/bucket-format.md §§11–12. Bind one node id to one data directory
// in its cluster. The fake can lose local history or return a newer bucket
// registration. Compare the full registration identity, including instance.
struct NodeRegistration {
  std::string nodeId, instance;
  uint64_t epoch;
  bool operator==(const NodeRegistration&) const = default;
};
class NodeDirectory {
public:
  virtual ~NodeDirectory() = default;
  virtual std::optional<std::string> boundNodeId() const = 0;
  virtual bool recorded(const NodeRegistration&) const = 0;
  virtual kj::Promise<std::optional<NodeRegistration>> newest(std::string nodeId) = 0;
  virtual kj::Promise<bool> retired(std::string nodeId) = 0;
  // Atomically bind if unbound and append evidence only for the bound id.
  // Return false on a competing binding. Resolve true only after the flush.
  virtual kj::Promise<bool> bindAndFlush(NodeRegistration) = 0;
  // Under exclusive directory ownership, atomically reject replacement or
  // retirement and activate only this registration. A successor must fence
  // this owner before publishing. Check that fence before each later use.
  virtual bool activateIfCurrent(const NodeRegistration&) = 0;
};
// At startup refuse a different id, a retired id or a newest registration
// absent locally. Storage errors stop startup. Durably record each proposed
// registration before publishing it. Keep earlier evidence until superseded.
// Moving the directory is safe. This check cannot detect every disk rollback.
kj::Promise<bool> prepareRegistration(NodeDirectory&, NodeRegistration);

// After publication verify the newest registration and retirement, then
// activate at the directory fence. The result is not a lease.
kj::Promise<bool> registrationActive(NodeDirectory&, NodeRegistration);

// All calls in an operation target one fixed bucket. Never retarget a live
// adapter. A change of configuration must drain the old operations first.
class MarkerStore {
public:
  virtual ~MarkerStore() = default;
  // Inspect clusterPrefix() to the end or the first entry of any kind.
  virtual kj::Promise<bool> clusterEmpty() = 0;
  // Only under setup exclusion (§11). Refuse any intervening entry before
  // dispatch, then conditionally create key(Marker::BUCKET). The exclusion
  // outlives cancellation and uncertain writes. Only an exception tagged
  // isWriteOutcomeUnknown permits reconciliation. Propagate other failures.
  virtual kj::Promise<bool> createOnce(Bucket) = 0;
  // Only confirmed absence is nullopt. Reject malformed data and I/O errors.
  virtual kj::Promise<std::optional<Bucket>> read() = 0;
  virtual kj::Promise<bool> exists(Marker legacy) = 0;
  // All pages of featuresPrefix(). Check each recognized FeatureKey against
  // the decoded name and reject malformed objects or incomplete reads.
  // Visit one record at a time. Do not retain the visitor after cancellation.
  virtual kj::Promise<void> visitFeatures(std::function<void(const Feature&)>) = 0;
  // Under the registration exclusion of §11, verify the same bucket and
  // complete current membership before dispatch. Refuse a stale snapshot.
  // Keep changes excluded even after cancellation until the create cannot
  // still win. Never replace a winner. Accept only the exact registration.
  virtual kj::Promise<std::optional<BucketError>> registerOnce(
      Bucket expected, Feature, std::vector<MemberFeatures> expectedMembers) = 0;
  virtual std::optional<std::string> localClusterId() = 0;
  // Persist before returning. Never replace another id. Programs without
  // a data directory keep this pin for the lifetime of the process.
  virtual void rememberClusterId(std::string clusterId) = 0;
};

// Fakes switch buckets, introduce either legacy marker and race setup.
// Refuse setup on any cluster entry. Pin the id to the data directory at
// first join. Read features alongside the marker at startup, periodically
// and for every term create, there up to 15 s old. A new field may be written
// only after its feature has been registered for longer than those 15 s plus
// one configured check interval.
kj::Promise<std::optional<BucketError>> initialize(MarkerStore&, Bucket);
// HASHED_OBJECT here checks only bucket compatibility. For an actual
// object use checkHashedObject below. First join may leave local.clusterId
// empty. Use the checked id from localClusterId() in admitMember.
kj::Promise<std::optional<BucketError>> checkBucket(MarkerStore&, uint64_t supportedFormat,
    std::optional<Bucket> previous, Access, MemberFeatures local);
// Check all extensions against the exact registrations in this bucket
// in one scan. An unchanged object needs no extensions.
kj::Promise<std::optional<BucketError>> checkHashedObject(MarkerStore&, Bucket expected,
    MemberFeatures local, std::vector<Feature> extensions);

// One admission holds the same exclusion as feature registration. Loss of
// the exclusion permanently invalidates this attempt. Publish rechecks the
// binding at dispatch and holds exclusion through settlement, even after
// cancellation or process exit. A node prepares its directory first.
class MemberAdmission {
public:
  virtual ~MemberAdmission() = default;
  virtual bool heldFor(const MarkerStore&, const Bucket&, const MemberFeatures&) const = 0;
  virtual kj::Promise<void> publish(Bucket, MemberFeatures) = 0;
};
// All joins and capability changes, including rollbacks, use this check.
// A prior startup check does not suffice. Admission requires read support.
// Whole-object writes still require the separate rewrite check.
kj::Promise<std::optional<BucketError>> admitMember(MarkerStore&, MemberAdmission&,
    Bucket expected, MemberFeatures local);
// Supply the actual writing program and the complete advertised roster.
// Exactly one entry must identify the caller by cluster, role and member id.
// Check its advertised capabilities separately.
kj::Promise<std::optional<BucketError>> registerFeature(MarkerStore&, Feature,
    MemberFeatures writer, std::vector<MemberFeatures>);

// A completed read of this immutable registration supplies a conservative
// lower bound on its age. Discard the observation on a clock domain change.
// Keep evidence local to the observing program and discard it on restart.
// Sharing a clock does not let one member count another's observation.
// Retain the clock identity with the sample. A new clock, even one
// reporting the same value, starts another observation interval.
using FeatureClock = std::shared_ptr<const std::function<uint64_t()>>;
class FeatureObservation {
public:
  // Read through the last page and recheck the marker before sampling.
  static kj::Promise<std::variant<FeatureObservation, BucketError>> read(
      MarkerStore&, Bucket expected, MemberFeatures local, Feature, FeatureClock);
  const Bucket bucket;
  const Feature feature;
  const std::string memberId;
  const MemberFeatures::Role role;
  const uint64_t observedMs;
  const FeatureClock clock;

private:
  FeatureObservation(Bucket, Feature, MemberFeatures, FeatureClock);
};
// A feature definition requiring observation by all members supplies a
// check for that exact registration in addition to the time condition.
struct FeatureRule {
  enum Requirement { INTERVAL, EVERY_MEMBER } requirement;
  std::function<bool(const Bucket&, const Feature&)> observedByAll;
};
// Repeat the whole-object check and require the exact field registration
// both in this round and in the evidence from the same monotonic clock.
// `roundMs`: 15 s, for which a node may go by its last check of the marker,
// plus one configured check interval.
kj::Promise<std::optional<BucketError>> checkFeatureWrite(MarkerStore&, Bucket expected,
    MemberFeatures local, Access destination, Feature field, std::optional<FeatureObservation> evidence,
    uint64_t roundMs, FeatureClock monotonicMs, FeatureRule rule);

}  // namespace coworkerd::state
