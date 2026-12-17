#include "bucket-test-support.h"

template class coworkerd::control::BucketClaims<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using namespace coworkerd::state;

const std::string host = "site.test";
const std::string hint = key(HostnameKey{host, {}});
std::string slot(uint64_t n) { return key(HostnameKey{host, n}); }
std::string rev(uint64_t n) { return key(ManifestKey{"a", n}); }
const Claim original{host, "a", "01", 1}, replacement{host, "a", "next", 2};

void lost() {
  auto e = storageFailure(kj::Exception::Type::FAILED, kj::str("lost reply"));
  markWriteOutcomeUnknown(e);
  kj::throwFatalException(kj::mv(e));
}

void publish(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  auto& claims = r.claims;
  auto add = [&] { return addHostname(claims, "a", host); };
  check(addHostname(claims, "a", "entry.test").wait(wait) == ClaimResult::TAKEN &&
      o.events.empty(), "default host entered directory");
  o.afterCreate = [&](auto name) {
    if (name == slot(1)) {
      check(!o.data.contains(hint) && !o.data.contains(directory) && o.changes.empty() &&
          ownsHostname(*decodeClaim({host, 1}, o.data.at(name)), o.revision(2)), "claim out of order");
      lost();
    }
  };
  o.loseNotice = true;
  failed(wait, add());
  check(o.data.at(hint) == encodeCurrentHint(CurrentHint::HOSTNAME, 1) &&
      o.data.at(directory) == encodeCurrentHint(CurrentHint::TENANT, 2) &&
      o.changes.size() == 1 && o.count("write " + slot(1)) == 1, "lost publication identity");
  auto at = o.changes.begin()->first;
  auto position = std::get<ChangeKey>(*parseKey(at));
  auto claim = *resolveHostname(claims, host).wait(wait);
  check(claim.number.size() == 64 && ownsHostname(claim, o.revision(2)), "missing verified owner");
  o.afterCreate = {};
  for (unsigned i = 2; i <= 3; ++i) {
    o.data.erase(hint);
    check(add().wait(wait) == ClaimResult::CLAIMED && o.count("change " + at) == 2 &&
        o.changes.size() == i && o.count("write " + slot(1)) == 1 && !o.data.contains(rev(3)) &&
        o.data.contains(hint), "duplicate add changed pair or skipped publication");
    auto& entry = o.changes.at(key(ChangeKey{position.writer, i}));
    check(entry.claimedHostnames == std::vector{host} &&
        (i == 2 ? entry.revisions.at("a") == 2 : entry.revisions.empty()),
        "claim announcement changed identity");
  }
  check(releaseHostname(claims, claim).wait(wait) == ClaimResult::RELEASED &&
      !resolveHostname(claims, host).wait(wait) && o.data.contains(slot(1)) &&
      o.changes.at(key(ChangeKey{writer, 1})).revisions.at("a") == 3, "release did not publish");
  check(add().wait(wait) == ClaimResult::CLAIMED, "failed reacquisition");
  auto next = *resolveHostname(claims, host).wait(wait);
  check(next.number != claim.number && next.sequence == 2 && ownsHostname(next, o.revision(4)),
      "reused original attempt");
  releaseHostname(claims, claim).wait(wait);
  check(!o.data.contains(rev(5)) && resolveHostname(claims, host).wait(wait)->number == next.number,
      "stale withdrawal erased successor");
}

void combinedEdit(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  std::string second = "also.test";
  auto next = key(HostnameKey{second, 1});
  bool checked = false;
  o.beforeCreate = [&](const std::string& name) {
    if (name != next) return;
    checked = true;
    check(o.data.contains(slot(1)) && o.data.contains(hint) && !o.data.contains(directory) &&
        o.changes.size() == 1 && o.changes.begin()->second.revisions.empty() &&
        o.changes.begin()->second.claimedHostnames == std::vector{host},
        "first claim published a partially completed revision");
  };
  std::optional<Publication> attempt;
  auto result = r.names.tenants.commit("a", [&](const Manifest& base) {
    Revision edit{base};
    for (auto name: {host, second}) {
      auto number = freshClaimNumber();
      edit.manifest.hostnames[name] = {number, 0};
      edit.claims.push_back({name, "a", number, 0});
    }
    return edit;
  }, attempt).wait(wait);
  auto& announcement = o.changes.at(key(ChangeKey{writer, 1}));
  check(checked && std::get<Manifest>(result).revision == 2 && o.data.contains(next) &&
      o.data.at(directory) == encodeCurrentHint(CurrentHint::TENANT, 2) &&
      announcement.revisions.at("a") == 2 && announcement.claimedHostnames == std::vector{host, second},
      "ordinary edit lost final publication");
}

void delayedNotice(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  ClaimStore& claims = r.claims;
  check(claims.listPair(original).wait(wait) && claims.createOnce(original).wait(wait), "unconfirmed pair");
  auto current = o.revision(2);
  current.revision = 3;
  o.seed(current);
  o.data[directory] = encodeCurrentHint(CurrentHint::TENANT, 3);
  claims.publishHints(original).wait(wait);
  check(o.data.at(directory) == encodeCurrentHint(CurrentHint::TENANT, 3) &&
      o.changes.begin()->second.revisions.at("a") == 2, "notice rewound or borrowed a later revision");

  for (auto later: {Claim{host, "a", "1", 1}, Claim{host, "a", "01", 2},
                    Claim{"other.test", "a", "01", 1}, Claim{host, "aa", "01", 1}}) {
    Rig race;
    race.seed();
    ClaimStore& store = race.claims;
    check(store.listPair(original).wait(wait), "pending operation");
    auto latest = race.o.revision(2);
    latest.revision = 3;
    latest.tenantId = later.tenantId;
    latest.hostnames.clear();
    latest.hostnames[later.hostname] = {later.number, later.sequence};
    race.o.data[key(TenantIdKey{later.tenantId, false})] = encodeRegistration(TenantRegistration{later.tenantId, 1});
    race.o.seed(latest);
    check(store.createOnce(later).wait(wait), "later claim");
    store.publishHints(later).wait(wait);
    check(race.o.changes.size() == 1 && race.o.changes.begin()->second.revisions.empty(),
        "unrelated announcement inherited pending revision");
  }
}

void repair(kj::WaitScope& wait) {
  for (bool foreignOwner: {false, true}) {
    Rig r;
    r.seed();
    auto& o = r.o;
    auto pending = o.revision(1);
    auto& database = pending.databases.at("db");
    if (foreignOwner) {
      database.status = "restoring";
      database.restore = restoreIntent;
    } else {
      database.restoreReceipt = restoreIntent;
      database.restoredAtUnixMs = 250;
    }
    pending.hostnames[host] = {"01", 1};
    o.seed(pending);
    o.data[slot(1)] = encodeClaim({host, "aa", "1", 1});
    if (!foreignOwner) {
      // Deletion withdraws the losing pair in the reserved revision.
      // No replacement claim or intermediate repair may consume it.
      Rig retiring;
      retiring.seed();
      retiring.o.data = o.data;
      static_cast<TenantRegistry&>(retiring.registry).markDeleting("a").wait(wait);
      auto mark = retiring.o.revision(2);
      check(mark.status == "deleting" && mark.hostnames.empty() && mark.databases == pending.databases &&
          !retiring.o.data.contains(slot(2)) && !retiring.o.data.contains(rev(3)),
          "tenant deletion repaired a losing claim");
    }
    if (foreignOwner) {
      auto other = pending;
      other.tenantId = "aa";
      other.hostnames[host] = {"1", 1};
      other.workers.clear();
      other.databases.clear();
      o.data[key(TenantIdKey{"aa", false})] = encodeRegistration(TenantRegistration{"aa", 1});
      o.seed(other);
    }
    // The writer previews the edit to distinguish a tenant deletion.
    // Repair must discard that proposal and reload the repaired base.
    std::optional<Publication> attempt;
    std::vector<uint64_t> bases;
    auto result = r.names.tenants.commit("a", [&](const Manifest& base) {
      bases.push_back(base.revision);
      return Revision{base};
    }, attempt).wait(wait);
    auto repaired = o.revision(2);
    auto owner = resolveHostname(r.claims, host).wait(wait);
    check(bases == std::vector<uint64_t>{1, 2}, "repair did not reload the base");
    check(std::get<Manifest>(result).revision == 3 &&
        repaired.databases == pending.databases && repaired.workers == pending.workers &&
        o.revision(3).databases == pending.databases && o.revision(3).hostnames == repaired.hostnames &&
        owner.has_value(), "lost unrelated manifest fields");
    if (foreignOwner) {
      check(repaired.hostnames.empty() && !o.data.contains(slot(2)) && owner->tenantId == "aa",
          "kept losing pair");
    } else {
      check(owner->sequence == 2 && owner->number != "01" && owner->tenantId == "a" &&
          ownsHostname(*owner, repaired) && o.count("write " + slot(2)) == 1, "non-atomic replacement");
    }
  }
}

void conflicts(kj::WaitScope& wait) {
  for (int kind = 0; kind < 3; ++kind) {
    for (bool sameNumber: {false, true}) {
      Rig r;
      r.seed();
      auto& o = r.o;
      ClaimStore& claims = r.claims;
      auto base = o.revision(1);
      if (kind) base.hostnames[host] = {"01", 1};
      o.seed(base);
      o.beforeCreate = [&](auto k) {
        if (k != rev(2)) return;
        auto winner = base;
        winner.revision = 2;
        winner.hostnames[host] = sameNumber ? HostnamePair{"01", 3} : HostnamePair{"1", 1};
        o.seed(winner);
      };
      bool changed = kind == 0 ? claims.listPair(original).wait(wait) :
          kind == 1 ? claims.removePair(original).wait(wait) : claims.replacePair(original, replacement).wait(wait);
      check(!changed && !o.data.contains(rev(3)) && o.changes.empty() && !r.claims.pendingPair(),
          "stale pair matched on retry");
    }
  }
}

void interrupted(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  auto& o = r.o;
  ClaimStore& store = r.claims;
  std::string bytes;
  o.afterCreate = [&](auto k) {
    if (k != rev(2)) return;
    bytes = o.data.at(k);
    o.data.erase(k);
    lost();
  };
  failed(wait, store.listPair(original));
  check(r.claims.pendingPair() && o.changes.empty(), "forgot unconfirmed edit");
  failed(wait, store.listPair(replacement));
  o.afterCreate = {};
  o.data[rev(2)] = bytes;
  check(r.claims.resumePair().wait(wait) && !r.claims.pendingPair() && o.count("write " + rev(2)) == 1 &&
      o.data.at(rev(2)) == bytes && o.changes.empty(), "recomputed an uncertain revision");
  check(repairHostname(store, "a", host).wait(wait) == ClaimResult::CLAIMED &&
      store.readClaim(host, 1).wait(wait)->number == "01", "did not reuse pending pair");

  Rig late;
  late.seed();
  auto& io = late.o;
  io.afterCreate = [&](auto k) {
    if (k != rev(2)) return;
    auto head = io.revision(1);
    for (auto n: {3, 4}) {
      head.revision = n;
      io.seed(head);
    }
    io.data.erase(k);
  };
  auto e = failed(wait, static_cast<ClaimStore&>(late.claims).listPair(original));
  auto attempted = tenantWriteAttempt(e);
  check(attempted && attempted->tenantId == "a" && attempted->revision == 2,
      "lost late hostname revision");
  check(isWriteOutcomeUnknown(e) && io.count("head " + rev(4)) && io.changes.empty(),
      "late revision was not reread");
  auto reads = io.events.size();
  failed(wait, late.claims.resumePair());
  check(!late.claims.pendingPair() && io.events.size() == reads && !io.data.contains(rev(5)),
      "replayed late pair");
}

void boundaries(kj::WaitScope& wait) {
  Rig r;
  r.seed();
  ClaimStore& store = r.claims;
  auto& o = r.o;
  check(store.randomNumber().size() == 64 && store.randomNumber() != store.randomNumber(), "reused random draw");
  for (auto other: {Claim{"other.test", "a", "2", 2}, Claim{host, "aa", "2", 2},
                    Claim{host, "a", "01", 2}, Claim{host, "a", "2", 1}}) {
    failed(wait, store.replacePair(original, other));
  }
  failed(wait, store.listPair({"entry.test", "a", "2", 1}));
  Rig system;
  system.seed("default");
  Claim site{host, "default", "2", 1};
  failed(wait, static_cast<ClaimStore&>(system.claims).listPair(site));
  Rig tool(MemberFeatures::TOOL);
  tool.seed("default");
  check(addHostname(tool.claims, "default", host).wait(wait) == ClaimResult::CLAIMED &&
      resolveHostname(tool.claims, host).wait(wait)->tenantId == "default", "tool lost system hostname");
  check(!o.data.contains(rev(2)), "invalid new pair");
  o.writerAllowed = false;
  failed(wait, store.createOnce(original));
  check(!o.data.contains(slot(1)), "unfenced claim");
  o.writerAllowed = true;
  check(store.listPair(original).wait(wait) && store.createOnce(original).wait(wait) &&
      !store.createOnce(original).wait(wait), "create was not conditional");
  o.writerAllowed = false;
  failed(wait, store.publishHints(original));
  check(!o.data.contains(hint), "unfenced hint");
  o.writerAllowed = true;
  o.afterPut = [&](auto k) { if (k == directory) o.writerAllowed = false; };
  failed(wait, store.publishHints(original));
  check(o.data.contains(hint) && o.changes.empty(), "unfenced announcement");
  o.writerAllowed = true;
  o.afterPut = {};
  auto wrong = original;
  wrong.number = "1";
  failed(wait, store.publishHints(wrong));
  check(o.changes.empty(), "announced foreign pair");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  publish(wait);
  combinedEdit(wait);
  delayedNotice(wait);
  repair(wait);
  conflicts(wait);
  interrupted(wait);
  boundaries(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
