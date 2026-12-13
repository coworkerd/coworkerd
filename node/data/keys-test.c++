#include "keys.h"

#include <stdexcept>

namespace {
using namespace coworkerd::data;

void check(bool ok, const std::string& context) {
  if (!ok) throw std::runtime_error(context);
}

template <typename T>
void roundTrip(const T& value, const std::string& expected) {
  check(key(value) == expected, "wrong key for " + expected);
  check(parseKey(expected) == Key(value), "wrong parse for " + expected);
}

template <typename T>
void invalid(const T& value) {
  try {
    key(value);
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("built an invalid key");
}
}  // namespace

int main() {
  const std::string ns(64, 'a'), object(64, 'b');
  const Shard shard{ns, 17};
  const Database root{{ns, object}, 0}, facet{{ns, object}, 26};
  const auto prefix = "do/" + ns + "/";
  const auto base = prefix + "shards/17/";
  const auto epoch = base + "epochs/00000000000000af";
  roundTrip(EpochKey{shard, 175, EpochKey::TERM}, epoch);
  roundTrip(EpochKey{shard, 175, EpochKey::START}, epoch + ".start");
  roundTrip(EpochKey{shard, 175, EpochKey::RELEASED}, epoch + ".released");
  roundTrip(OwnerHint{shard}, base + "owner");
  roundTrip(AlarmHint{shard, object}, base + "alarms/" + object + "/0");
  roundTrip(OwnerHint{{ns, 0}}, prefix + "shards/0/owner");

  const auto obj = prefix + "objects/" + object + "/";
  roundTrip(FacetKey{facet, false}, obj + "facets/0000001a");
  roundTrip(FacetKey{facet, true}, obj + "facets/0000001a.deleted");
  const auto db = obj + "0000001a/";
  const File small{File::SMALL_LOG, 10, 16, {1, 175}};
  const File merged{File::MERGED_LOG, 1, 16, {1, 175}};
  const File snapshot{File::SNAPSHOT, 1, 16, {1, 175}};
  const File cut{File::CUT, 17, 17, {2, 1}};
  const std::string tail = "0000000000000010-00000001-00000000000000af.ltx";
  roundTrip(FileKey{facet, small}, db + "log/0/000000000000000a-" + tail);
  roundTrip(FileKey{facet, merged}, db + "log/1/0000000000000001-" + tail);
  roundTrip(FileKey{root, snapshot}, obj + "00000000/snapshot/" + tail);
  roundTrip(FileKey{root, cut}, obj + "00000000/cut/0000000000000011-00000002-0000000000000001");
  roundTrip(FileKey{{facet.object, UINT32_MAX}, {File::CUT, UINT64_MAX, UINT64_MAX, {UINT32_MAX, UINT64_MAX}}},
      obj + "ffffffff/cut/ffffffffffffffff-ffffffff-ffffffffffffffff");

  for (auto file : {small, merged, snapshot, cut}) {
    check(parseFileName(fileName(file)) == file, "relative name");
    check(key(FileKey{facet, file}).starts_with(filePrefix(facet, file.kind)), "listing prefix");
    auto name = fileName(file);
    for (size_t i = 0; i < name.size(); ++i) {
      check(!parseFileName(name.substr(0, i)), "accepted truncated " + name);
      auto changed = name;
      changed[i] = 'X';
      check(!parseFileName(changed), "accepted " + changed);
    }
    check(!parseFileName(name + ".tmp"), "accepted extension");
  }
  for (auto bad : {epoch + ".deleted", epoch + ".start.released", base + "epochs/0000000000000000",
           base + "epochs/00000000000000AF", base + "alarms/" + object + "/1", base + "owner/",
           prefix + "shards/017/owner", prefix + "shards/4294967296/owner", prefix + "shards/1a/owner",
           prefix + "shards//owner", obj + "facets/00000000", obj + "facets/1.deleted",
           obj + "1/snapshot/" + tail, db + "log/2/0000000000000001-" + tail,
           db + "log/0/0000000000000011-" + tail, db + "log/0/0000000000000000-" + tail,
           db + "cut/0000000000000001-00000001-0000000000000000", db + "snapshot/" + tail + "/",
           std::string("do/../shards/0/owner"), "x" + epoch})
    check(!parseKey(bad), "accepted " + bad);

  invalid(FacetKey{root, false});
  invalid(OwnerHint{{"a/b", 0}});
  invalid(AlarmHint{shard, std::string(64, 'A')});
  invalid(EpochKey{shard, 0, EpochKey::TERM});
  invalid(FileKey{root, {File::MERGED_LOG, 2, 1, {1, 1}}});
  invalid(FileKey{root, {File::SNAPSHOT, 2, 2, {1, 1}}});
  invalid(FileKey{root, {File::CUT, 2, 3, {1, 1}}});

  check(fileName(small) < fileName({File::SMALL_LOG, 16, 16, {1, 1}}), "position order");
  check(Term{2, 1} > Term{1, UINT64_MAX}, "generation precedes term");
  check(preferLog({File::MERGED_LOG, 10, 10, {1, 176}}, small), "higher term wins");
  check(preferLog({File::SMALL_LOG, 10, 17, small.term}, small), "longer range wins");
  check(!preferLog(small, merged) && !preferLog(merged, small), "level and start do not break ties");
}
