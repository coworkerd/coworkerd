#include "keys.h"
#include "json.h"

#include <format>
#include <iostream>
#include <type_traits>

// Test fixture only. Decode the names from one independent listing page.
// Keep uint64 values lossless across JSON. Never infer a winning start,
// publication, coverage or deletion from the name of an object.
namespace {
using namespace coworkerd::data;
using coworkerd::json::quote;

std::string shardFields(const Shard& shard) {
  return std::format(R"("namespaceId":{},"shard":{})", quote(shard.namespaceId), shard.number);
}

std::string databaseFields(const Database& db) {
  return std::format(R"("namespaceId":{},"objectId":{},"number":{})",
      quote(db.object.namespaceId), quote(db.object.objectId), db.number);
}

std::string termFields(Term term) {
  return std::format(R"("generation":{},"term":"{}")", term.generation, term.number);
}

std::string describe(const auto& value) {
  using T = std::remove_cvref_t<decltype(value)>;
  if constexpr (std::is_same_v<T, EpochKey>) {
    auto kind = value.kind == EpochKey::TERM ? "term" : value.kind == EpochKey::START ? "start" : "release";
    return std::format(R"("kind":"{}",{},"term":"{}")", kind, shardFields(value.shard), value.number);
  } else if constexpr (std::is_same_v<T, OwnerHint>) {
    return R"("kind":"owner-hint",)" + shardFields(value.shard);
  } else if constexpr (std::is_same_v<T, AlarmHint>) {
    return std::format(R"("kind":"hint",{},"objectId":{},{},"commit":"{}","dueUnixMs":"{}")",
        shardFields(value.shard), quote(value.objectId), termFields(value.term), value.commit, value.dueUnixMs);
  } else if constexpr (std::is_same_v<T, AlarmLocator>) {
    return std::format(R"("kind":"locator",{},"nodeId":{},"memberEpoch":"{}","term":"{}","presence":{})",
        shardFields(value.shard), quote(value.nodeId), value.memberEpoch, value.shardEpoch, quote(value.presence));
  } else if constexpr (std::is_same_v<T, FacetKey>) {
    return std::format(R"("kind":"{}",{})", value.deleted ? "facet-mark" : "facet", databaseFields(value.database));
  } else if constexpr (std::is_same_v<T, FileKey>) {
    const auto& file = value.file;
    const char* kind = nullptr;
    switch (file.kind) {
      case File::CUT: kind = "cut"; break;
      case File::SNAPSHOT: kind = "snapshot"; break;
      case File::MERGED_LOG: kind = "merged-log"; break;
      case File::SMALL_LOG: kind = "small-log"; break;
    }
    auto result = std::format(R"("kind":"{}",{},{},"first":"{}","last":"{}")",
        kind, databaseFields(value.database), termFields(file.term), file.start, file.end);
    if (file.kind == File::CUT) {
      result += R"(,"previousCut":)";
      result += file.previousCut ? "{" + termFields(*file.previousCut) + "}" : "null";
    }
    return result;
  }
  return {};
}
}  // namespace

int main() {
  // NUL framing keeps an unknown name containing a newline in its own slot.
  std::string name;
  while (std::getline(std::cin, name, '\0')) {
    if (std::cin.eof()) return 1;
    auto parsed = parseKey(name);
    auto fields = parsed ? std::visit([](const auto& entry) { return describe(entry); }, *parsed) : "";
    std::cout << (fields.empty() ? "null" : "{" + fields + "}") << '\n';
  }
  return std::cin.eof() && std::cout.flush() ? 0 : 1;
}
