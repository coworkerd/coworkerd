#include "keys.h"
#include "state/keys.h"
#include "state/term-chain.h"
#include "support.h"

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

template <class T>
bool readDecimal(View digits, T& value, size_t width = 0) {
  if (digits.empty() || (width && digits.size() != width)) return false;
  if (!width && digits.size() > 1 && digits.front() == '0') return false;
  auto end = digits.data() + digits.size();
  auto result = std::from_chars(digits.data(), end, value);
  return result.ec == std::errc{} && result.ptr == end;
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

View kindPrefix(File::Kind kind) {
  switch (kind) {
    case File::SNAPSHOT: return "snapshot-";
    case File::MERGED_LOG: return "log1-";
    case File::SMALL_LOG: return "log0-";
    case File::CUT: return "cut-";
  }
  throw std::invalid_argument("unknown durable file kind");
}

bool valid(Term term) { return term.generation && term.number; }

bool valid(const File& file) {
  return file.start && file.start <= file.end && valid(file.term) &&
      (!file.previousCut || (file.kind == File::CUT && file.start > 1 &&
          valid(*file.previousCut) && *file.previousCut < file.term)) &&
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
std::string termsPrefix(const Shard& shard) { return shardPrefix(shard) + "terms/"; }
std::string epochsPrefix(const Shard& shard) { return shardPrefix(shard) + "epochs/"; }
std::string alarmsPrefix(const Shard& shard) { return shardPrefix(shard) + "alarms/"; }
std::string alarmsPrefix(const Shard& shard, View objectId) {
  return alarmsPrefix(shard) + id(objectId) + '/';
}
std::string alarmWakePrefix() { return "alarm-wake/by-owner/"; }
std::string alarmWakePrefix(const std::string& nodeId) {
  require(nodeIdName(nodeId));
  return alarmWakePrefix() + nodeId + '/';
}
std::optional<std::string> parseAlarmOwnerPrefix(View name) {
  if (!consume(name, alarmWakePrefix())) return std::nullopt;
  std::string owner(take(name));
  if (!name.empty() || !nodeIdName(owner)) return std::nullopt;
  return owner;
}

std::optional<uint64_t> parseAlarmEpochPrefix(View name, const std::string& nodeId) {
  uint64_t epoch;
  if (!consume(name, alarmWakePrefix()) || take(name) != nodeId ||
      !readDecimal(take(name), epoch, 20) || !epoch || !name.empty()) return std::nullopt;
  return epoch;
}

std::string alarmWakePrefix(const std::string& nodeId, uint64_t memberEpoch, const Shard& shard,
    uint64_t shardEpoch) {
  require(memberEpoch && shardEpoch);
  return alarmWakePrefix(nodeId) + std::format("{:020}/{}/{}/{:020}/",
      memberEpoch, id(shard.namespaceId), shard.number, shardEpoch);
}
std::string facetsPrefix(const Object& object) { return objectPrefix(object) + "facets/"; }
std::string databasePrefix(const Database& db) {
  return objectPrefix(db.object) + std::format("{:08x}/", db.number);
}
std::string filePrefix(const Database& db, File::Kind kind) {
  return databasePrefix(db) + std::string(kindPrefix(kind));
}

std::string key(const TermKey& term) {
  require(term.number && term.number <= UINT32_MAX);
  auto base = termsPrefix(term.shard) + std::format("{:08x}", term.number);
  switch (term.kind) {
    case TermKey::TERM: return base;
    case TermKey::END: return base + ".end";
  }
  throw std::invalid_argument("unknown term key kind");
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
  require(valid(hint.term));
  return alarmsPrefix(hint.shard, hint.objectId) + std::format("{:08x}-{:016x}-{:016x}-{:016x}",
      hint.term.generation, hint.term.number, hint.commit, hint.dueUnixMs);
}

std::string key(const AlarmLocator& locator) {
  require(lowerHex(locator.presence, 32));
  return alarmWakePrefix(locator.nodeId, locator.memberEpoch, locator.shard, locator.shardEpoch) + locator.presence;
}

std::string key(const FacetKey& facet) {
  require(facet.database.number != 0);
  return facetsPrefix(facet.database.object) + std::format("{:08x}", facet.database.number) +
      (facet.deleted ? ".deleted" : "");
}

std::string facetIntentPrefix(const Database& db) {
  return key(FacetKey{db, false}) + ".delete-";
}

std::string key(const FacetIntentKey& intent) {
  require(valid(intent.term));
  return facetIntentPrefix(intent.database) +
      std::format("{:08x}-{:016x}", intent.term.generation, intent.term.number);
}

std::string key(const FileKey& entry) { return databasePrefix(entry.database) + fileName(entry.file); }

std::string fileName(const File& file) {
  require(valid(file));
  std::string name(kindPrefix(file.kind));
  if (file.kind == File::MERGED_LOG || file.kind == File::SMALL_LOG)
    name += std::format("{:016x}-", file.start);
  name += std::format("{:016x}-{:08x}-{:016x}", file.end, file.term.generation, file.term.number);
  if (file.kind == File::CUT) {
    auto previous = file.previousCut.value_or(Term{});
    name += std::format("-{:08x}-{:016x}", previous.generation, previous.number);
  } else {
    name += ".ltx";
  }
  return name;
}

std::optional<File> parseFileName(View name) {
  File file{};
  for (auto kind : {File::SNAPSHOT, File::MERGED_LOG, File::SMALL_LOG, File::CUT}) {
    if (!consume(name, kindPrefix(kind))) continue;
    file.kind = kind;
    if (kind != File::CUT && !strip(name, ".ltx")) return std::nullopt;
    if ((kind == File::MERGED_LOG || kind == File::SMALL_LOG) && !readHex(take(name, '-'), file.start))
      return std::nullopt;
    if (!readHex(take(name, '-'), file.end) || !readHex(take(name, '-'), file.term.generation) ||
        !readHex(kind == File::CUT ? take(name, '-') : name, file.term.number)) return std::nullopt;
    if (kind == File::SNAPSHOT) file.start = 1;
    if (kind == File::CUT) {
      file.start = file.end;
      Term previous;
      if (!readHex(take(name, '-'), previous.generation) || !readHex(name, previous.number)) return std::nullopt;
      if (previous != Term{}) file.previousCut = previous;
    }
    if (valid(file)) return file;
    return std::nullopt;
  }
  return std::nullopt;
}

std::optional<Shard> parseShardPrefix(View prefix) {
  if (!consume(prefix, DATA_PREFIX)) return std::nullopt;
  auto ns = take(prefix);
  uint32_t number;
  if (!lowerHex(ns, 64) || !consume(prefix, "shards/") ||
      !readDecimal(take(prefix), number) || !prefix.empty()) return std::nullopt;
  return Shard{std::string(ns), number};
}

std::optional<Key> parseKey(View name) {
  if (consume(name, alarmWakePrefix())) {
    AlarmLocator locator{};
    locator.nodeId = take(name);
    if (!nodeIdName(locator.nodeId) || !readDecimal(take(name), locator.memberEpoch, 20) || !locator.memberEpoch)
      return std::nullopt;
    locator.shard.namespaceId = take(name);
    if (!lowerHex(locator.shard.namespaceId, 64) || !readDecimal(take(name), locator.shard.number) ||
        !readDecimal(take(name), locator.shardEpoch, 20) || !locator.shardEpoch || !lowerHex(name, 32))
      return std::nullopt;
    locator.presence = name;
    return locator;
  }
  if (!consume(name, DATA_PREFIX)) return std::nullopt;
  auto ns = take(name);
  if (!lowerHex(ns, 64)) return std::nullopt;
  if (consume(name, "shards/")) {
    Shard shard{std::string(ns), 0};
    if (!readDecimal(take(name), shard.number)) return std::nullopt;
    if (name == "owner") return OwnerHint{shard};
    if (consume(name, "alarms/")) {
      auto object = take(name);
      if (!lowerHex(object, 64)) return std::nullopt;
      AlarmHint hint{shard, std::string(object), {}, 0, 0};
      if (!readHex(take(name, '-'), hint.term.generation) || !readHex(take(name, '-'), hint.term.number) ||
          !valid(hint.term) || !readHex(take(name, '-'), hint.commit) || !readHex(name, hint.dueUnixMs))
        return std::nullopt;
      return hint;
    }
    if (consume(name, "terms/")) {
      auto position = state::parseTermPosition(name);
      if (!position) return std::nullopt;
      return TermKey{shard, position->number, position->ended ? TermKey::END : TermKey::TERM};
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
    if (!readHex(name.substr(0, 8), db.number) || !db.number) return std::nullopt;
    name.remove_prefix(8);
    if (name.empty() || name == ".deleted") return FacetKey{db, !name.empty()};
    Term term{};
    if (!consume(name, ".delete-") || !readHex(take(name, '-'), term.generation) ||
        !readHex(name, term.number) || !valid(term)) return std::nullopt;
    return FacetIntentKey{db, term};
  }
  if (!readHex(take(name), db.number)) return std::nullopt;
  if (auto file = parseFileName(name)) return FileKey{db, *file};
  return std::nullopt;
}

bool preferLog(const File& candidate, const File& other) {
  return std::tie(candidate.term, candidate.end) > std::tie(other.term, other.end);
}

}  // namespace coworkerd::data
