#include "keys.h"
#include "../durable-shards.h"
#include "support.h"
#include "coworkerd.capnp.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>

#include <algorithm>
#include <array>
#include <fstream>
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

// The fill benchmark and the product check the same six literal names at index 7.
void checkFillKeys(const char* path) {
  std::ifstream input(path);
  check(input.is_open(), "cannot open database key fixture");
  const Database db{{coworkerd::sha256Hex("bucket-fill namespace"), coworkerd::sha256Hex("object/7")}, 0};
  constexpr Term term{1};
  struct Sample {
    File file;
    const char* formerDirectory;
  };
  constexpr Sample samples[] = {
    {{File::SNAPSHOT, 1, 100, term}, "snapshot/"},
    {{File::MERGED_LOG, 101, 164, term}, "log/1/"},
    {{File::SMALL_LOG, 165, 165, term}, "log/0/"},
    {{File::SMALL_LOG, 166, 166, term}, "log/0/"},
    {{File::SMALL_LOG, 167, 167, term}, "log/0/"},
    {{File::CUT, 1, 1, term}, "cut/"},
  };
  const auto prefix = databasePrefix(db);
  std::string expected;
  for (auto [file, formerDirectory] : samples) {
    check(bool(std::getline(input, expected)), "missing database key");
    roundTrip(FileKey{db, file}, expected);
    const auto name = expected.substr(prefix.size());
    check(fileName(file) == name && parseFileName(name) == file, "wrong file name " + name);
    const auto old = formerDirectory + name.substr(name.find('-') + 1);
    check(!parseFileName(old) && !parseKey(prefix + old), "accepted subdirectory key " + old);
  }
  check(std::getline(input, expected) && expected.empty(), "expected a blank line after six database keys");
}

void logOrders() {
  // All logs cover position 10. The first two have equal priority.
  const std::array files{
    File{File::SMALL_LOG, 10, 14, 1},
    File{File::MERGED_LOG, 1, 14, 1},
    File{File::SMALL_LOG, 10, 15, 1},
    File{File::MERGED_LOG, 1, 11, 2},
    File{File::SMALL_LOG, 10, 10, 256},
  };
  const std::array rank{0, 0, 1, 2, 3};
  std::array order{0, 1, 2, 3, 4};
  do {
    auto best = order.front();
    for (auto i : order) {
      for (auto j : order)
        check(preferLog(files[i], files[j]) == (rank[i] > rank[j]), "incorrect log preference");
      if (preferLog(files[i], files[best])) best = i;
    }
    check(files[best] == files.back(), "listing order changed the winner");
  } while (std::next_permutation(order.begin(), order.end()));
}

void objectNames() {
  namespace rpc = coworkerd::v1::rpc;
  const std::string ns(64, '0');
  const std::string room = "739de326ac22d7ed407e2db23c17d672632422e43a59b4a4be74b8b6a62937c4";
  check(coworkerd::checkedDurableObjectName(ns, room, "room") == "room", "named ID differs from kernel");
  for (const auto& name : {std::string(), std::string("a\0b", 3), std::string(1024, 'x'), std::string(1025, 'x')}) {
    const auto id = coworkerd::durableObjectIdFromName(ns, name);
    capnp::MallocMessageBuilder binding, peer, descriptor;
    auto call = binding.initRoot<rpc::BindingDescriptor>().initDurableObject();
    auto remote = peer.initRoot<rpc::ObjectInvocation>();
    auto target = descriptor.initRoot<rpc::InvocationDescriptor>().initDurableObject();
    check(!call.hasActorName() && !remote.hasActorName() && !target.hasActorName(), "unnamed call acquired a name");
    call.setActorName(kj::StringPtr(name.c_str(), name.size()));
    remote.setActorName(call.getActorName());
    check(call.hasActorName() && remote.hasActorName(), "lost supplied name");
    auto value = coworkerd::checkedDurableObjectName(ns, id, remote.getActorName());
    if (name.size() > 1024) {
      check(!value, "kept an oversized name");
      continue;
    }
    check(value == name, "changed supplied name");
    target.setActorName(kj::StringPtr(value->c_str(), value->size()));
    capnp::JsonCodec codec;
    auto encoded = codec.encode(target.asReader());
    capnp::MallocMessageBuilder decoded;
    auto copy = decoded.initRoot<rpc::InvocationDescriptor::DurableObjectTarget>();
    codec.decode(encoded, copy);
    check(copy.hasActorName() && copy.getActorName() == kj::StringPtr(name.c_str(), name.size()),
        "owner descriptor lost the name");
  }
  try {
    coworkerd::checkedDurableObjectName(ns, room, "other");
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("accepted a name for another object");
}

void placement() {
  const std::array ids{
    std::string(64, '0'), std::string(64, 'f'),
    "8000000000000000" + std::string(48, 'a'),
    "0123456789abcdef" + std::string(48, '0'),
    "0123456789abcdef" + std::string(48, 'f'),
    "fffffffffffffc11" + std::string(48, 'b')
  };
  for (const auto& id : ids) {
    for (uint32_t count : {1u, 101u, 1024u, 65537u, UINT32_MAX})
      check(shardOf(id, count) == coworkerd::durableShardOf(id, count), "changed shard for " + id);
  }
}

void alarmNames(const Shard& shard, const std::string& object, const std::string& base) {
  const auto prefix = base + "alarms/" + object + "/";
  check(alarmsPrefix(shard, object) == prefix, "alarm object prefix");
  const std::string first = "00000001-0000000000000000-0000000000000000";
  roundTrip(AlarmHint{shard, object, 1, 0, 0}, prefix + first);
  const std::string tail = "000000af-0000000000000010-0000000000000123";
  roundTrip(AlarmHint{shard, object, 175, 16, 291}, prefix + tail);
  const std::array ordered{
    AlarmHint{shard, object, 1, 0, 0},
    AlarmHint{shard, object, 1, 0, UINT64_MAX},
    AlarmHint{shard, object, 1, 1, 0},
    AlarmHint{shard, object, 1, UINT64_MAX, UINT64_MAX},
    AlarmHint{shard, object, 2, 0, 0},
    AlarmHint{shard, object, 255, UINT64_MAX, UINT64_MAX},
    AlarmHint{shard, object, 256, 0, 0},
  };
  std::string last;
  for (const auto& hint : ordered) {
    check(last < key(hint), "alarm name order");
    last = key(hint);
    check(parseKey(last) == Key(hint), "alarm round trip");
  }
  for (size_t i = 0; i < tail.size(); ++i) {
    check(!parseKey(prefix + tail.substr(0, i)), "truncated alarm");
    auto changed = tail;
    changed[i] = 'X';
    check(!parseKey(prefix + changed), "bad alarm field");
  }
  for (auto bad : {std::string("0"), std::string("current"), tail + ".ltx", "00000000" + first.substr(8),
           "00000001-0000000000000001-" + first.substr(9)})
    check(!parseKey(prefix + bad), "accepted alarm " + bad);
  check(!parseKey(base + "alarms/" + object.substr(1) + "g/" + tail), "object character");
  invalid(AlarmHint{shard, object, uint64_t{1} << 32, 1, 1});
  invalid(AlarmHint{shard, object, 0, 1, 1});

  const std::string owner = "alarm-wake/node-a/";
  const auto locator = owner + "0000000002/" + shard.namespaceId + "/17/000000af-";
  const std::string presence(32, 'e');
  check(alarmWakePrefix() == "alarm-wake/", "wake root");
  check(alarmWakePrefix("node-a") == owner, "wake owner");
  check(parseAlarmOwnerPrefix(owner) == "node-a" && !parseAlarmOwnerPrefix(owner + "extra/") &&
      !parseAlarmOwnerPrefix(alarmWakePrefix() + "../"), "wake owner prefix");
  check(parseAlarmEpochPrefix(owner + "0000000002/", "node-a") == 2 &&
      !parseAlarmEpochPrefix(owner + "0000000002/", "node-b"), "wake epoch prefix");
  for (auto bad: {"2/", "0000000000/", "+0000000000000000002/", "18446744073709551616/",
           "0000000002", "0000000002/extra/"})
    check(!parseAlarmEpochPrefix(owner + bad, "node-a"), "accepted wake epoch " + owner + bad);
  check(alarmWakePrefix("node-a", 2, shard, 175) == locator, "wake shard");
  roundTrip(AlarmLocator{"node-a", 2, shard, 175, presence}, locator + presence);
  for (auto bad : {locator, locator + presence + "0", locator + std::string(32, 'G'),
           owner + "18446744073709551616" + locator.substr(owner.size() + 10) + presence,
           owner + "0000000000" + locator.substr(owner.size() + 10) + presence,
           owner + "0000000002/" + shard.namespaceId + "/017/000000af-" + presence})
    check(!parseKey(bad), "accepted locator " + bad);
  roundTrip(AlarmLocator{"node-a", 9999999999ull, shard, UINT32_MAX, presence},
      owner + "9999999999/" + shard.namespaceId + "/17/ffffffff-" + presence);
  invalid(AlarmLocator{"node-a", 10000000000ull, shard, 1, presence});
  invalid(AlarmLocator{"node-a", 2, shard, uint64_t{1} << 32, presence});
  invalid(AlarmLocator{"..", 2, shard, 1, presence});
  invalid(AlarmLocator{"node-a", 2, shard, 0, presence});
}

void invalidPlacement(const std::string& id, uint32_t count) {
  try {
    shardOf(id, count);
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("accepted invalid placement");
}
}  // namespace

int main(int argc, char** argv) {
  check(argc == 2, "expected the database key fixture");
  checkFillKeys(argv[1]);
  logOrders();
  placement();
  objectNames();
  const std::string ns(64, 'a'), object = "fffffffffffffc11" + std::string(48, 'b');
  check(shardOf(object, 1024) == 17, "alarm placement");
  check(shardOf(std::string(64, 'f'), 101) == UINT64_MAX % 101, "full leading 64 bits");
  check(shardOf(object, 1) == 0, "one shard");
  invalidPlacement(object, 0);
  invalidPlacement(object.substr(1), 1024);
  invalidPlacement(object.substr(0, 63) + "x", 1024);
  const Shard shard{ns, 17};
  const Database root{{ns, object}, 0}, facet{{ns, object}, 26};
  const auto prefix = "do/" + ns + "/";
  const auto base = prefix + "shards/17/";
  check(parseShardPrefix(base) == shard && !parseShardPrefix(base + "owner") &&
      !parseShardPrefix(prefix + "shards/017/") && !parseShardPrefix(prefix + "shards/17") &&
      !parseShardPrefix(prefix + "objects/17/"), "shard listing group");
  const auto chain = base + "terms/";
  check(termsPrefix(shard) == chain, "term prefix");
  roundTrip(TermKey{shard, 1, TermKey::TERM}, chain + "00000001");
  roundTrip(TermKey{shard, 175, TermKey::END}, chain + "000000af.end");
  roundTrip(TermKey{shard, UINT32_MAX, TermKey::TERM}, chain + "ffffffff");
  invalid(TermKey{shard, 0, TermKey::TERM});
  invalid(TermKey{shard, uint64_t{1} << 32, TermKey::END});
  for (auto bad: {"00000000", "00000000.end", "0000000A", "0000001", "000000001", "100000000",
                  "00000001.end.end", "00000001.start", "00000001.released", "00000001/"})
    check(!parseKey(chain + bad), "accepted " + chain + bad);
  const auto epoch = base + "epochs/00000000000000af";
  alarmNames(shard, object, base);

  const auto obj = prefix + "objects/" + object + "/";
  roundTrip(FacetKey{facet, false}, obj + "facets/0000001a");
  roundTrip(FacetKey{facet, true}, obj + "facets/0000001a.deleted");
  const auto intent = obj + "facets/0000001a.delete-";
  check(facetIntentPrefix(facet) == intent, "facet deletion request prefix");
  roundTrip(FacetIntentKey{facet, 175}, intent + "000000af");
  roundTrip(FacetIntentKey{facet, UINT32_MAX}, intent + "ffffffff");
  invalid(FacetIntentKey{root, 1});
  invalid(FacetIntentKey{facet, uint64_t{1} << 32});
  invalid(FacetIntentKey{facet, 0});
  for (auto bad : {"", "00000000", "00000000-0000000000000001",
           "0000001", "00000001-0000000000000001", "000000AF", "00000001.deleted"})
    check(!parseKey(intent + bad), "accepted bad facet request");
  check(!parseKey(obj + "facets/00000000.delete-00000001"), "root deletion request");
  const auto db = obj + "0000001a/";
  check(namespacePrefix(ns) == prefix, "namespace prefix");
  check(shardsPrefix(ns) == prefix + "shards/", "shards prefix");
  check(alarmsPrefix(shard) == base + "alarms/", "alarms prefix");
  check(objectsPrefix(ns) == prefix + "objects/", "objects prefix");
  check(facetsPrefix(facet.object) == obj + "facets/", "facets prefix");
  check(databasePrefix(facet) == db, "database prefix");
  check(filePrefix(facet, File::SMALL_LOG) == db + "log0-", "small prefix");
  check(filePrefix(facet, File::MERGED_LOG) == db + "log1-", "merged prefix");
  check(filePrefix(facet, File::SNAPSHOT) == db + "snapshot-", "snapshot prefix");
  check(filePrefix(facet, File::CUT) == db + "cut-", "cut prefix");
  const Term term{175};
  const File small{File::SMALL_LOG, 10, 16, term};
  const File merged{File::MERGED_LOG, 1, 16, term};
  const File snapshot{File::SNAPSHOT, 1, 16, term};
  const File cut{File::CUT, 17, 17, 256, term};
  // With a predecessor, its ordering alone could reject a zero term.
  const File unlinkedCut{File::CUT, 17, 17, 256};
  const std::string tail = "0000000000000010-000000af.ltx";
  roundTrip(FileKey{facet, small}, db + "log0-000000000000000a-" + tail);
  roundTrip(FileKey{facet, merged}, db + "log1-0000000000000001-" + tail);
  roundTrip(FileKey{root, snapshot}, obj + "00000000/snapshot-" + tail);
  invalid(FileKey{root, {File::CUT, 0, 0, 1}});
  check(!parseKey(obj + "00000000/cut-0000000000000000-00000001-00000000"),
      "cut at zero");
  const auto firstCut = obj + "00000000/cut-0000000000000001-00000100";
  roundTrip(FileKey{root, {File::CUT, 1, 1, 256}}, firstCut + "-00000000");
  invalid(FileKey{root, {File::CUT, 1, 1, 256, term}});
  check(!parseKey(firstCut + "-000000af"), "first cut names a predecessor");
  roundTrip(FileKey{root, {File::CUT, 2, 2, 256, term}},
      obj + "00000000/cut-0000000000000002-00000100-000000af");
  const auto cutBase = obj + "00000000/cut-0000000000000011-00000100";
  roundTrip(FileKey{root, cut}, cutBase + "-000000af");
  roundTrip(FileKey{root, unlinkedCut}, cutBase + "-00000000");
  roundTrip(FileKey{root, {File::CUT, 17, 17, 176, term}},
      obj + "00000000/cut-0000000000000011-000000b0-000000af");
  for (auto bad : {cutBase, cutBase + "-0000000A", cutBase + "-00000000-0000000000000001",
           cutBase + "-00000100", cutBase + "-00000101"})
    check(!parseKey(bad), "bad cut predecessor " + bad);
  invalid(FileKey{root, {File::CUT, 1, 1, term, Term{0}}});
  invalid(FileKey{root, {File::SMALL_LOG, 1, 1, 256, term}});
  roundTrip(FileKey{{facet.object, UINT32_MAX}, {File::CUT, UINT64_MAX, UINT64_MAX, UINT32_MAX}},
      obj + "ffffffff/cut-ffffffffffffffff-ffffffff-00000000");

  // Previous spellings cannot supply an endpoint, including a cut with no predecessor.
  for (auto old : {"snapshot-0000000000000010-00000001-00000000000000af.ltx",
                   "log0-0000000000000001-0000000000000010-00000001-00000000000000af.ltx",
                   "log1-0000000000000001-0000000000000010-00000001-00000000000000af.ltx",
                   "cut-0000000000000011-00000001-00000000000000af-00000000-0000000000000000"}) {
    check(!parseFileName(old) && !parseKey(db + old), "accepted legacy file name");
  }

  const auto archived = "archive/" + fileName(small);
  check(!parseFileName(archived) && !parseKey(db + archived), "accepted nested small log");

  for (auto file : {small, merged, snapshot, cut, unlinkedCut}) {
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
    // Locate the exact writer term, leaving the position, separators and cut predecessor intact.
    const auto pos = name.find(file.kind == File::CUT ? "00000100" : "000000af");
    check(pos != std::string::npos, "missing writer term in " + name);
    auto zero = name;
    zero.replace(pos, 8, "00000000");
    check(!parseFileName(zero) && !parseKey(db + zero), "zero term in " + zero);
    auto bad = file;
    bad.term = uint64_t{1} << 32;
    invalid(FileKey{root, bad});
    bad = file;
    bad.term = 0;
    invalid(FileKey{root, bad});
  }
  for (auto bad : {epoch, epoch + ".start", epoch + ".released", base + "owner",
           epoch + ".deleted", epoch + ".start.released", base + "epochs/0000000000000000",
           base + "epochs/00000000000000AF", base + "alarms/" + object + "/1", base + "owner/",
           prefix + "shards/017/owner", prefix + "shards/4294967296/owner", prefix + "shards/1a/owner",
           prefix + "shards//owner", obj + "facets/00000000", obj + "facets/1.deleted",
           obj + "1/snapshot-" + tail, db + "log2-0000000000000001-" + tail,
           db + "log0-0000000000000011-" + tail, db + "log0-0000000000000000-" + tail,
           db + "cut-0000000000000001-00000000", db + "snapshot-" + tail + "/",
           std::string("do/../shards/0/owner"), "x" + epoch})
    check(!parseKey(bad), "accepted " + bad);

  check(!parseKey("do/" + ns.substr(1) + "G/shards/17/owner"), "namespace character");
  check(!parseKey(prefix + "objects/" + object.substr(1) + "G/00000001/snapshot-" + tail), "object id");
  invalid(FacetKey{root, false});
  invalid(AlarmHint{shard, std::string(64, 'A'), term, 0, 0});
  invalid(FileKey{root, {File::MERGED_LOG, 2, 1, 1}});
  invalid(FileKey{root, {File::SNAPSHOT, 2, 2, 1}});
  invalid(FileKey{root, {File::CUT, 2, 3, 1}});

  // Cross the hexadecimal digit boundary with writer terms in the opposite order.
  for (auto kind : {File::SMALL_LOG, File::MERGED_LOG, File::SNAPSHOT, File::CUT}) {
    const File earlier{kind, kind == File::SNAPSHOT ? 1u : 15u, 15, term};
    const File later{kind, kind == File::SNAPSHOT ? 1u : 16u, 16, 1};
    check(fileName(earlier) < fileName(later), "position order for " + fileName(earlier));
  }
  invalid(FileKey{root, {File::CUT, 17, 17, 2, Term{1} << 32}});
  check(preferLog({File::MERGED_LOG, 10, 10, 176}, small), "higher term wins");
  check(preferLog({File::SMALL_LOG, 10, 17, small.term}, small), "longer range wins");
  check(!preferLog(small, merged) && !preferLog(merged, small), "level and start do not break ties");
}
