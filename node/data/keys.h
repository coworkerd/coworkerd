#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

// docs/durable-data-format.md §§2–3. Directory prefixes end in a slash. File kind prefixes end in a hyphen.
// Builders reject invalid identities and positions with std::invalid_argument.
// Parsers return nullopt for unknown names. Callers must leave those keys alone.
namespace coworkerd::data {

struct Shard {
  std::string namespaceId;
  uint32_t number;
  bool operator==(const Shard&) const = default;
};

struct Object {
  std::string namespaceId, objectId;
  bool operator==(const Object&) const = default;
};

struct Database {
  Object object;
  uint32_t number;  // zero for the object's own database
  bool operator==(const Database&) const = default;
};

uint32_t shardOf(std::string_view objectId, uint32_t shardCount);

// Keep the input wide so the naming boundary rejects overflow before narrowing.
using Term = uint64_t;
constexpr bool validTerm(Term term) { return term > 0 && term <= UINT32_MAX; }
std::string termDigits(Term);
std::optional<Term> parseTermDigits(std::string_view);
std::string ownerStem(const Database&, Term);

struct TermKey {
  enum Kind { TERM, END };
  Shard shard;
  uint64_t number;
  Kind kind;
  bool operator==(const TermKey&) const = default;
};

// Immutable hints name only database zero (§11). A commit of zero precedes
// the first commit. A due time of zero means wake immediately.
struct AlarmHint {
  Shard shard;
  std::string objectId;
  Term term;
  uint64_t commit, dueUnixMs;
  bool operator==(const AlarmHint&) const = default;
};

// The existing discovery locator is a clue, outside the fixed format (§11).
struct AlarmLocator {
  std::string nodeId;
  uint64_t memberEpoch;
  Shard shard;
  uint64_t shardEpoch;
  std::string presence;
  bool operator==(const AlarmLocator&) const = default;
};

struct FacetKey {
  Database database;
  bool deleted;
  bool operator==(const FacetKey&) const = default;
};

// Immutable term-scoped deletion request. Distinct from the permanent
// FacetKey{database, true}, which closes the number for all successors.
struct FacetIntentKey {
  Database database;
  Term term;
  bool operator==(const FacetIntentKey&) const = default;
};

// The inclusive range of an LTX file. A snapshot starts at 1. A cut is a
// boundary only and uses start == end so that no increment can overflow.
struct File {
  enum Kind { SNAPSHOT, MERGED_LOG, SMALL_LOG, CUT };
  Kind kind;
  uint64_t start, end;
  Term term;
  std::optional<Term> previousCut = std::nullopt;  // CUT only, absent encodes eight zeros
  bool operator==(const File&) const = default;
};

struct FileKey {
  Database database;
  File file;
  bool operator==(const FileKey&) const = default;
};

inline constexpr std::string_view DATA_PREFIX = "do/";
std::string namespacePrefix(std::string_view namespaceId);
std::string shardsPrefix(std::string_view namespaceId);
std::optional<Shard> parseShardPrefix(std::string_view prefix);
std::string termsPrefix(const Shard& shard);
std::string alarmsPrefix(const Shard& shard);
std::string alarmsPrefix(const Shard& shard, std::string_view objectId);
constexpr bool validMemberEpoch(uint64_t epoch) { return epoch && epoch <= 9999999999ull; }
std::string alarmWakePrefix();
std::string alarmWakePrefix(const std::string& nodeId);
std::optional<std::string> parseAlarmOwnerPrefix(std::string_view);
std::optional<uint64_t> parseAlarmEpochPrefix(std::string_view, const std::string& nodeId);
std::string alarmWakePrefix(const std::string& nodeId, uint64_t memberEpoch, const Shard&, uint64_t shardEpoch);
std::string objectsPrefix(std::string_view namespaceId);
std::string facetsPrefix(const Object& object);
std::string facetIntentPrefix(const Database&);
std::string databasePrefix(const Database& database);
std::string filePrefix(const Database& database, File::Kind kind);

std::string key(const TermKey&);
std::string key(const AlarmHint&);
std::string key(const AlarmLocator&);
std::string key(const FacetKey&);
std::string key(const FacetIntentKey&);
std::string key(const FileKey&);
using Key = std::variant<TermKey, AlarmHint, AlarmLocator, FacetKey, FileKey, FacetIntentKey>;
std::optional<Key> parseKey(std::string_view key);

// Relative to databasePrefix(). The caller selects covering logs, then
// prefers the higher term and, within a term, the greater end (§3 rule 3).
std::string fileName(const File&);
std::optional<File> parseFileName(std::string_view name);
bool preferLog(const File& candidate, const File& other);

}  // namespace coworkerd::data
