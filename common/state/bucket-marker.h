#pragma once

#include "keys.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// docs/bucket-format.md §§5–6, 11 and docs/durable-data-format.md §9.4.
// One immutable marker covers both halves. The caller supplies the format
// number supported by this build. No legacy bucket is converted.
namespace coworkerd::state {

struct Bucket {
  uint64_t format;
  std::string clusterId;
};
struct Feature {
  enum Kind { MAY_IGNORE, MUST_UNDERSTAND };
  std::string name;
  Kind kind;
};
struct MemberFeatures {
  std::string memberId, clusterId;
  std::set<std::string> known;
};
enum class BucketError { NONEMPTY, MISSING, LEGACY_MARKER, CHANGED, FORMAT, WRONG_CLUSTER,
                         UNKNOWN_FEATURE, MEMBER_NOT_READY };
enum class Access { READ, REWRITE, HASHED_OBJECT };
std::string encodeBucket(const Bucket&);
// Encode only the verified bucket's format number in a JSON object (§4).
// Supply the same bytes to facet deletion and alarm adapters
// (docs/durable-data-format.md §§2, 11). Readers decide from names alone.
std::string formatOnlyBody(uint64_t format);
std::optional<Bucket> decodeBucket(std::string_view);
std::string encodeFeature(const Feature&);
std::optional<Feature> decodeFeature(std::string_view);

// Readers can ignore optional features. A rewriter must understand every
// registered feature and hashed objects always require understood fields.
// Include the control plane and internal tool in the membership check.
std::optional<BucketError> checkFeatures(Access, std::span<const Feature>, const MemberFeatures& local);
bool canRegister(const Feature&, std::span<const MemberFeatures> members);
bool sameCluster(const Bucket&, const MemberFeatures& peer);

// docs/bucket-format.md §§11–12. Bind one node id to one data directory
// in its cluster. The fake can lose local history or return a newer bucket
// registration. Compare the full registration identity, including instance.
struct NodeRegistration {
  std::string nodeId, instance;
  uint64_t epoch;
};
class NodeDirectory {
public:
  virtual ~NodeDirectory() = default;
  virtual std::optional<std::string> boundNodeId() const = 0;
  virtual bool recorded(const NodeRegistration&) const = 0;
  virtual kj::Promise<std::optional<NodeRegistration>> newest(std::string nodeId) = 0;
  virtual kj::Promise<bool> retired(std::string nodeId) = 0;
  virtual kj::Promise<void> bindAndFlush(NodeRegistration) = 0;
};
// At startup refuse a different id, a retired id or a newest registration
// absent locally. Storage errors stop startup. Durably record each proposed
// registration before publishing it. Keep earlier evidence until superseded.
// Moving the directory is safe. This check cannot detect every disk rollback.
kj::Promise<bool> prepareRegistration(NodeDirectory&, NodeRegistration);

class MarkerStore {
public:
  virtual ~MarkerStore() = default;
  virtual kj::Promise<bool> clusterEmpty() = 0;
  virtual kj::Promise<bool> createOnce(Bucket) = 0;
  virtual kj::Promise<std::optional<Bucket>> read() = 0;
  virtual kj::Promise<bool> exists(Marker legacy) = 0;
  virtual kj::Promise<std::vector<Feature>> features() = 0;
  virtual kj::Promise<void> registerOnce(Feature) = 0;
  virtual std::optional<std::string> localClusterId() = 0;
  virtual void rememberClusterId(std::string clusterId) = 0;
};

// Fakes switch buckets, introduce either legacy marker and race setup.
// Refuse setup on any cluster entry. Pin the id to the data directory at
// first join. Read features alongside the marker at startup, periodically
// and before every term create. A new field may be written only after its
// feature has been registered for longer than one complete check round.
kj::Promise<std::optional<BucketError>> initialize(MarkerStore&, Bucket);
kj::Promise<std::optional<BucketError>> checkBucket(MarkerStore&, uint64_t supportedFormat,
    std::optional<Bucket> previous, Access, MemberFeatures local);
kj::Promise<std::optional<BucketError>> registerFeature(MarkerStore&, Feature, std::vector<MemberFeatures>);

}  // namespace coworkerd::state
