#include "owner-files.h"

#include <kj/io.h>

#include <algorithm>
#include <charconv>
#include <fcntl.h>
#include <map>

namespace coworkerd::data {
namespace {

template <typename T>
T parseNumber(std::string_view field, int radix = 10) {
  T result;
  auto end = field.data() + field.size();
  auto parsed = std::from_chars(field.data(), end, result, radix);
  KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == end &&
      (radix != 10 || field.size() == 1 || field.front() != '0'), "invalid local owner position");
  return result;
}

OwnerEvidence identify(const kj::Directory& directory, std::string_view stem) {
  auto rest = stem;
  auto take = [&] {
    auto end = rest.find('-');
    KJ_REQUIRE(end != rest.npos && end, "incomplete local owner name");
    auto field = rest.substr(0, end);
    rest.remove_prefix(end + 1);
    return field;
  };
  auto area = take();
  auto ns = take();
  auto objects = take();
  auto object = take();
  auto number = parseNumber<uint32_t>(take(), 16);
  Term term{parseNumber<uint32_t>(take()), parseNumber<uint64_t>(rest)};
  Database db{{std::string(ns), std::string(object)}, number};
  auto prefix = databasePrefix(db);
  std::replace(prefix.begin(), prefix.end(), '/', '-');
  KJ_REQUIRE(area == "do" && objects == "objects" && term.generation == WRITE_GENERATION && term.number &&
      stem == prefix + std::to_string(term.generation) + "-" + std::to_string(term.number),
      "noncanonical local owner name");
  return RecoveryJournal(directory, db, term).read();
}

// Recover the shard from the first surviving record. The reader checks
// the full canonical header and digest, including the shard, on every
// record. This value is not a substitute for a namespace registration.
uint32_t readShard(const kj::Directory& dir, const std::string& stem, uint64_t number) {
  auto file = dir.openFile(kj::Path::parse(kj::str(stem.c_str(), "-", number, ".commit")));
  kj::byte bytes[4];
  KJ_REQUIRE(file->read(140, kj::arrayPtr(bytes, 4)) == 4, "short owner header");
  return uint32_t(bytes[0]) | (uint32_t(bytes[1]) << 8) | (uint32_t(bytes[2]) << 16) |
      (uint32_t(bytes[3]) << 24);
}

}  // namespace

OwnerInventory OwnerInventory::load(const std::filesystem::path& stack) {
  OwnerInventory result;
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
  auto path = kj::Path({"owner-records"});
  if (!root->exists(path)) return result;
  auto directory = root->openSubdir(path, kj::WriteMode::MODIFY);
  struct Group {
    bool journal = false;
    std::vector<uint64_t> numbers;
  };
  std::map<std::string, Group> groups;
  for (auto& item: directory->listNames()) {
    std::string_view name(item.begin(), item.size());
    if (name.ends_with(".recovery")) {
      name.remove_suffix(9);
      groups[std::string(name)].journal = true;
    } else if (name.ends_with(".commit")) {
      name.remove_suffix(7);
      auto at = name.rfind('-');
      KJ_REQUIRE(at != name.npos, "invalid local owner name");
      auto number = parseNumber<uint64_t>(name.substr(at + 1));
      KJ_REQUIRE(number, "missing local owner position");
      groups[std::string(name.substr(0, at))].numbers.push_back(number);
    }
  }

  for (auto& [stem, group]: groups) {
    KJ_REQUIRE(group.journal, "owner record without its recovery journal");
    auto saved = identify(*directory, stem);
    // Returning from a durable deletion restores the fence even if
    // cleanup already removed all local records.
    if (saved.settled) {
      for (auto n: group.numbers) {
        KJ_REQUIRE(n <= saved.settled, "record beyond the deletion boundary");
      }
      result.streams.push_back({std::move(saved), {}, {}});
      continue;
    }
    std::sort(group.numbers.begin(), group.numbers.end());
    auto through = saved.published;
    Retained retained{saved, {}, {}};
    std::optional<uint64_t> prior;
    for (auto n: group.numbers) {
      if (n <= saved.published) continue;  // interrupted trim
      // The serialized writer may have installed one record before
      // syncing its watermark. A second unaccounted write is impossible.
      KJ_REQUIRE(saved.registered && n == through + 1 && through <= std::max(saved.published, saved.exposed),
          "gap in local owner history");
      if (!retained.shard) retained.shard = readShard(*directory, stem, n);
      auto entry = OwnerFiles(*directory, saved.database, saved.term, *retained.shard).read(n);
      KJ_REQUIRE(entry.has_value() && (!prior || *prior == entry->preChecksum),
          "broken local owner chain");
      retained.bytes.push_back(ownerRecordBytes(entry->payload.frames.size()));
      prior = entry->postChecksum;
      through = n;
    }
    KJ_REQUIRE(through >= saved.exposed, "missing exposed owner tail");
    if (!retained.bytes.empty()) result.streams.push_back(std::move(retained));
  }
  return result;
}

void OwnerInventory::restore(NodeUploadBudget& budget) const {
  for (auto& stream: streams) {
    auto& saved = stream.evidence;
    if (saved.settled) {
      budget.recoverDeletion({saved.database, saved.term, saved.settled});
      continue;
    }
    auto n = saved.published;
    for (auto bytes: stream.bytes) {
      budget.recover(saved.database, saved.term, ++n, bytes, false, RecoveryExposure::UNKNOWN);
    }
  }
}

}  // namespace coworkerd::data
