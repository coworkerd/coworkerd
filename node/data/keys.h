#pragma once

#include <compare>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

// docs/durable-data-format.md §§2–3. Prefixes include the trailing slash.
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

// Use this generation for new 0.7 writes. Preserve the full term when
// formatting a supplied name, including later generations in listings.
inline constexpr uint32_t WRITE_GENERATION = 1;
uint32_t shardOf(std::string_view objectId, uint32_t shardCount);

struct Term {
  uint32_t generation;
  uint64_t number;
  auto operator<=>(const Term&) const = default;  // generation first
};

struct EpochKey {
  enum Kind { TERM, START, RELEASED };
  Shard shard;
  uint64_t number;
  Kind kind;
  bool operator==(const EpochKey&) const = default;
};

struct OwnerHint {
  Shard shard;
  bool operator==(const OwnerHint&) const = default;
};

// The existing /0 name is the object's root hint (§2).
struct AlarmHint {
  Shard shard;
  std::string objectId;
  bool operator==(const AlarmHint&) const = default;
};

struct FacetKey {
  Database database;
  bool deleted;
  bool operator==(const FacetKey&) const = default;
};

// The inclusive range of an LTX file. A snapshot starts at 1. A cut is a
// boundary only and uses start == end so that no increment can overflow.
struct File {
  enum Kind { SNAPSHOT, MERGED_LOG, SMALL_LOG, CUT };
  Kind kind;
  uint64_t start, end;
  Term term;
  bool operator==(const File&) const = default;
};

struct FileKey {
  Database database;
  File file;
  bool operator==(const FileKey&) const = default;
};

std::string namespacePrefix(std::string_view namespaceId);
std::string shardsPrefix(std::string_view namespaceId);
std::string epochsPrefix(const Shard& shard);
std::string alarmsPrefix(const Shard& shard);
std::string objectsPrefix(std::string_view namespaceId);
std::string facetsPrefix(const Object& object);
std::string databasePrefix(const Database& database);
std::string filePrefix(const Database& database, File::Kind kind);

std::string key(const EpochKey&);
std::string key(const OwnerHint&);
std::string key(const AlarmHint&);
std::string key(const FacetKey&);
std::string key(const FileKey&);
using Key = std::variant<EpochKey, OwnerHint, AlarmHint, FacetKey, FileKey>;
std::optional<Key> parseKey(std::string_view key);

// Relative to databasePrefix(). The caller selects covering logs, then
// prefers the higher term and, within a term, the greater end (§3 rule 3).
std::string fileName(const File&);
std::optional<File> parseFileName(std::string_view name);
bool preferLog(const File& candidate, const File& other);

}  // namespace coworkerd::data
