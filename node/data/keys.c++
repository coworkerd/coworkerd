#include "keys.h"
#include "state/keys.h"

#include <charconv>
#include <format>
#include <stdexcept>
#include <tuple>

namespace coworkerd::data {
namespace {
using View = std::string_view;

bool lowerHex(View text, size_t width) {
  return text.size() == width && text.find_first_not_of("0123456789abcdef") == View::npos;
}

void require(bool valid) {
  if (!valid) throw std::invalid_argument("invalid durable data key");
}

std::string id(View text) {
  require(lowerHex(text, 64));
  return std::string(text);
}

template <class T>
bool readHex(View text, T& value) {
  if (!lowerHex(text, 2 * sizeof(T))) return false;
  auto result = std::from_chars(text.data(), text.data() + text.size(), value, 16);
  return result.ec == std::errc{};
}

bool consume(View& text, View prefix) {
  if (!text.starts_with(prefix)) return false;
  text.remove_prefix(prefix.size());
  return true;
}

// An absent delimiter fails even if the remaining component would be valid.
View take(View& text, char delimiter = '/') {
  auto at = text.find(delimiter);
  if (at == View::npos) return {};
  auto part = text.substr(0, at);
  text.remove_prefix(at + 1);
  return part;
}

bool strip(View& text, View suffix) {
  if (!text.ends_with(suffix)) return false;
  text.remove_suffix(suffix.size());
  return true;
}

std::string shardPrefix(const Shard& shard) {
  return shardsPrefix(shard.namespaceId) + std::to_string(shard.number) + '/';
}

std::string objectPrefix(const Object& object) {
  return objectsPrefix(object.namespaceId) + id(object.objectId) + '/';
}

View directory(File::Kind kind) {
  switch (kind) {
    case File::SNAPSHOT: return "snapshot/";
    case File::MERGED_LOG: return "log/1/";
    case File::SMALL_LOG: return "log/0/";
    case File::CUT: return "cut/";
  }
  throw std::invalid_argument("unknown durable file kind");
}

bool valid(const File& file) {
  return file.start && file.start <= file.end && file.term.generation && file.term.number &&
      (file.kind != File::SNAPSHOT || file.start == 1) &&
      (file.kind != File::CUT || file.start == file.end);
}
}  // namespace

uint32_t shardOf(View objectId, uint32_t shardCount) {
  uint64_t high = 0;
  require(shardCount && lowerHex(objectId, 64) && readHex(objectId.substr(0, 16), high));
  return static_cast<uint32_t>(high % shardCount);
}

std::string namespacePrefix(View ns) { return state::dataPrefix(ns); }
std::string shardsPrefix(View ns) { return namespacePrefix(ns) + "shards/"; }
std::string objectsPrefix(View ns) { return namespacePrefix(ns) + "objects/"; }
std::string epochsPrefix(const Shard& shard) { return shardPrefix(shard) + "epochs/"; }
std::string alarmsPrefix(const Shard& shard) { return shardPrefix(shard) + "alarms/"; }
std::string facetsPrefix(const Object& object) { return objectPrefix(object) + "facets/"; }
std::string databasePrefix(const Database& db) {
  return objectPrefix(db.object) + std::format("{:08x}/", db.number);
}
std::string filePrefix(const Database& db, File::Kind kind) {
  return databasePrefix(db) + std::string(directory(kind));
}

std::string key(const EpochKey& epoch) {
  require(epoch.number != 0);
  auto base = epochsPrefix(epoch.shard) + std::format("{:016x}", epoch.number);
  switch (epoch.kind) {
    case EpochKey::TERM: return base;
    case EpochKey::START: return base + ".start";
    case EpochKey::RELEASED: return base + ".released";
  }
  throw std::invalid_argument("unknown epoch key kind");
}

std::string key(const OwnerHint& hint) { return shardPrefix(hint.shard) + "owner"; }

std::string key(const AlarmHint& hint) {
  // The existing alarm hint names the object's root with the literal suffix /0.
  return alarmsPrefix(hint.shard) + id(hint.objectId) + "/0";
}

std::string key(const FacetKey& facet) {
  require(facet.database.number != 0);
  return facetsPrefix(facet.database.object) + std::format("{:08x}", facet.database.number) +
      (facet.deleted ? ".deleted" : "");
}

std::string key(const FileKey& entry) { return databasePrefix(entry.database) + fileName(entry.file); }

std::string fileName(const File& file) {
  require(valid(file));
  std::string name(directory(file.kind));
  if (file.kind == File::MERGED_LOG || file.kind == File::SMALL_LOG)
    name += std::format("{:016x}-", file.start);
  name += std::format("{:016x}-{:08x}-{:016x}", file.end, file.term.generation, file.term.number);
  if (file.kind != File::CUT) name += ".ltx";
  return name;
}

std::optional<File> parseFileName(View name) {
  File file{};
  for (auto kind : {File::SNAPSHOT, File::MERGED_LOG, File::SMALL_LOG, File::CUT}) {
    if (!consume(name, directory(kind))) continue;
    file.kind = kind;
    if (kind != File::CUT && !strip(name, ".ltx")) return std::nullopt;
    if ((kind == File::MERGED_LOG || kind == File::SMALL_LOG) && !readHex(take(name, '-'), file.start))
      return std::nullopt;
    if (!readHex(take(name, '-'), file.end) || !readHex(take(name, '-'), file.term.generation) ||
        !readHex(name, file.term.number)) return std::nullopt;
    if (kind == File::SNAPSHOT) file.start = 1;
    if (kind == File::CUT) file.start = file.end;
    if (valid(file)) return file;
    return std::nullopt;
  }
  return std::nullopt;
}

std::optional<Key> parseKey(View name) {
  if (!consume(name, "do/")) return std::nullopt;
  auto ns = take(name);
  if (!lowerHex(ns, 64)) return std::nullopt;
  if (consume(name, "shards/")) {
    auto digits = take(name);
    if (digits.empty() || (digits.size() > 1 && digits.front() == '0')) return std::nullopt;
    Shard shard{std::string(ns), 0};
    auto end = digits.data() + digits.size();
    auto result = std::from_chars(digits.data(), end, shard.number);
    if (result.ec != std::errc{} || result.ptr != end) return std::nullopt;
    if (name == "owner") return OwnerHint{shard};
    if (consume(name, "alarms/")) {
      if (!strip(name, "/0") || !lowerHex(name, 64)) return std::nullopt;
      return AlarmHint{shard, std::string(name)};
    }
    if (!consume(name, "epochs/")) return std::nullopt;
    EpochKey epoch{shard, 0, EpochKey::TERM};
    if (strip(name, ".start")) epoch.kind = EpochKey::START;
    else if (strip(name, ".released")) epoch.kind = EpochKey::RELEASED;
    if (!readHex(name, epoch.number) || !epoch.number) return std::nullopt;
    return epoch;
  }
  if (!consume(name, "objects/")) return std::nullopt;
  auto object = take(name);
  if (!lowerHex(object, 64)) return std::nullopt;
  Database db{{std::string(ns), std::string(object)}, 0};
  if (consume(name, "facets/")) {
    bool deleted = strip(name, ".deleted");
    if (!readHex(name, db.number) || !db.number) return std::nullopt;
    return FacetKey{db, deleted};
  }
  if (!readHex(take(name), db.number)) return std::nullopt;
  if (auto file = parseFileName(name)) return FileKey{db, *file};
  return std::nullopt;
}

bool preferLog(const File& candidate, const File& other) {
  return std::tie(candidate.term, candidate.end) > std::tie(other.term, other.end);
}

}  // namespace coworkerd::data
