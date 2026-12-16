#include "partner-coverage.h"

#include <algorithm>
#include <stdexcept>

namespace coworkerd::data {
// Standalone substitutes for the default quorum and registered placement.
Quorum quorum(uint32_t count, std::optional<uint32_t> partners, std::optional<uint32_t> confirmations) {
  KJ_REQUIRE(count && !partners && !confirmations);
  auto slots = std::min(count - 1, 3u);
  return {slots, (slots + 1) / 2};
}

bool placedOn(const Object& object, const Shard& shard, uint32_t count) {
  return object.namespaceId == shard.namespaceId && shardOf(object.objectId, count) == shard.number;
}
}  // namespace coworkerd::data

namespace {
using namespace coworkerd::data;
using Reason = PartnerBlocker;

const Shard shard{std::string(64, 'a'), 3};
const Member self{"owner", 2};
const std::vector<Member> all{self, {"one", 3}, {"two", 4}, {"three", 5}, {"four", 6}};
const TermRecord first{shard, 1, self, "instance", std::string(32, 'a'), "first", 1, {}, 0, {}, 0};

void expect(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

void idleShard() {
  uint64_t stopped = 0;
  uint32_t checks = 0;
  bool eligible = false;
  PartnerCoverage coverage(shard, 8, self,
      [&](const TermRecord& term) { return stopped == term.number; },
      [&](const TermRecord& term) {
        ++checks;
        if (!eligible) return Reason::ELIGIBILITY;
        stopped = term.number;
        return Reason::UPLOADING;
      });
  coverage.membership(std::span(all).first(1));
  // The solo proposal is in flight. Membership refresh precedes OPEN.
  coverage.membership(all);
  expect(!checks && !coverage.report(), "a proposal counted as an open term");
  coverage.adopted(first);
  auto status = coverage.report();
  expect(status && status->shard == shard && status->openTerm == 1 && !status->recorded &&
      status->defaultPartners == 3 && status->localFlushAlone && status->blocker == Reason::ELIGIBILITY && checks == 1,
      "missed the join before adoption");
  Database db{{shard.namespaceId, std::string(64, '3')}, 0};
  expect(coverage.reportFor(db).value().blocker == Reason::ELIGIBILITY, "idle root hidden while waiting");
  db.number = 7;
  expect(coverage.reportFor(db).value().localFlushAlone, "facet did not follow the root");
  db.object.namespaceId[0] = 'b';
  expect(!coverage.reportFor(db), "reported another namespace");
  db.object = {shard.namespaceId, std::string(64, '4')};
  expect(!coverage.reportFor(db), "reported another shard");

  bool rejected = false;
  try {
    coverage.progress(1, Reason::UPLOADING);
  } catch (const kj::Exception&) {
    rejected = true;
  }
  expect(rejected, "started a drain with live confirmations");
  expect(checks == 1, "a read triggered a change");
  eligible = true;
  coverage.eligibilityChanged();
  expect(checks == 2 && stopped == 1 && !coverage.report().value().localFlushAlone,
      "confirmation remained possible after eligibility changed");
  coverage.membership(all);
  coverage.eligibilityChanged();
  expect(checks == 2, "started a second drain");
  for (auto reason: {Reason::UPLOADING, Reason::UPLOAD_FAILED, Reason::UPLOADING, Reason::OPENING}) {
    coverage.progress(1, reason);
    coverage.adopted(first);
    coverage.membership(std::nullopt);
    status = coverage.report();
    expect(status && status->openTerm == 1 && status->recorded == 0 && status->defaultPartners == 3 &&
        !status->localFlushAlone && status->blocker == reason, "lost a stalled or failed drain");
  }

  eligible = false;
  auto next = first;
  for (uint32_t count = 1; count <= 3; ++count) {
    next.previousTerm = next.number;
    ++next.number;
    next.previousOwner = self;
    next.partners.push_back(all[count].nodeId);
    next.confirmations = (count + 1) / 2;
    next.nonce[0]++;
    coverage.adopted(next);
    coverage.adopted(first);
    coverage.progress(1, Reason::POLICY);
    if (count == 3) break;
    status = coverage.report();
    expect(status && status->openTerm == next.number && status->recorded == count &&
        status->defaultPartners == 3 && !status->localFlushAlone &&
        status->blocker == Reason::ELIGIBILITY && checks == count + 2,
        "partial increase cleared the shortfall or stale progress won");
  }
  coverage.membership(all);
  coverage.eligibilityChanged();
  expect(!coverage.report() && checks == 4, "full term still short or rebalanced");
}

void eligibleAtDiscovery() {
  for (bool beforeOpen: {true, false}) {
    bool stopped = false;
    PartnerCoverage coverage(shard, 8, self, [&](const TermRecord&) { return stopped; },
        [&](const TermRecord&) {
          stopped = true;
          return Reason::UPLOADING;
        });
    coverage.membership(std::span(all).first(1));
    if (beforeOpen) coverage.membership(all);
    coverage.adopted(first);
    expect(stopped == beforeOpen, "missed or prematurely fenced at adoption");
    if (!beforeOpen) coverage.membership(all);
    expect(stopped, "returned from refresh with confirmations still enabled");
    auto status = coverage.report();
    expect(status && !status->localFlushAlone && status->blocker == Reason::UPLOADING,
        "eligible growth exposed a local-only confirmation");
  }
}

void rejectForeignEvidence() {
  PartnerCoverage coverage(shard, 8, self, [](const TermRecord&) { return false; },
      [](const TermRecord&) { return Reason::POLICY; });
  coverage.membership(all);
  coverage.adopted(first);
  for (auto invalid: {std::vector<Member>{{"owner", 3}}, std::vector<Member>{self, self}}) {
    try {
      coverage.membership(invalid);
      throw std::runtime_error("accepted invalid membership");
    } catch (const kj::Exception&) {}
  }
  for (int mismatch = 0; mismatch < 3; ++mismatch) {
    auto wrong = first;
    ++wrong.number;
    if (mismatch == 0) ++wrong.shard.number;
    if (mismatch == 1) ++wrong.owner.nodeEpoch;
    if (mismatch == 2) wrong.owner.nodeId = "replacement";
    try {
      coverage.adopted(wrong);
      throw std::runtime_error("accepted another shard or owner");
    } catch (const kj::Exception&) {}
  }
  auto status = coverage.report();
  expect(status && status->openTerm == 1 && status->defaultPartners == 3, "invalid evidence changed the report");
}

void lowerTarget() {
  PartnerCoverage coverage(shard, 8, self, [](const TermRecord&) { return false; },
      [](const TermRecord&) { return Reason::POLICY; });
  coverage.adopted(first);
  coverage.membership(all);
  auto status = coverage.report();
  expect(status && status->blocker == Reason::POLICY && status->localFlushAlone,
      "complete refresh skipped the decision or blocked an ineligible write");
  coverage.membership(std::span(all).first(2));
  expect(coverage.report().value().defaultPartners == 1 && coverage.report().value().blocker == Reason::POLICY,
      "lower target hid a remaining gap");
  coverage.progress(1, Reason::MEMBERSHIP);
  coverage.membership(std::nullopt);
  expect(coverage.report().value().blocker == Reason::MEMBERSHIP, "incomplete refresh lowered the target");
  coverage.membership(std::span(all).first(1));
  expect(!coverage.report(), "complete solo view failed to clear the gap");
  coverage.membership(all);
  expect(coverage.report().value().openTerm == 1, "subsequent join lost the current term");
}
void pendingAtFence() {
  // The term module classifies notices. The adapter must preserve that
  // decision in the shared view and replace only stale write evidence.
  struct View {
    unsigned notice = 0;
    bool enough = true;
    bool writesPending = false;
    void rememberStops(const TermRecord& record) {
      expect(record.nonce == first.nonce, "classified another proposal");
      if (!notice) notice = enough ? 1 : 2;
    }
  } live;
  Database root{{shard.namespaceId, std::string(64, '3')}, 0};
  Database facet{root.object, 7};
  Term term{WRITE_GENERATION, first.number};
  SizeHistory a({root, term, 2, 1, 4096, 2}), b({facet, term, 1, 0, 4096, 0});
  const SizeHistory* second = &b;
  PartnerRefresh<View> owner{first, 4, [&]() -> View& { return live; }, [&](const auto& visit) {
    visit(a);
    visit(*second);
  }};
  auto decision = live;
  owner.stopping();
  expect(live.notice == 1, "lost stop decision");
  auto sample = [&] { return owner.refreshPartners(first, decision); };
  SizeHistory::Change held(a, 4096, 1);
  expect(!sample().writesPending, "counted a pre-commit reservation");
  held.commit();
  expect(sample().writesPending, "missed commit during eligibility read");
  SizeHistory::Change changed(b, 4096, 1);
  changed.commit();
  decision = sample();
  live.writesPending = true;
  live.enough = false;
  owner.stopping();
  expect(a.confirmed(root, term, 2) && sample().writesPending, "lost the waiting facet");
  expect(b.confirmed(facet, term, 1) && !sample().writesPending && sample().notice == 1,
      "stale trigger after final coverage or duplicate notice");
  auto wrong = first;
  ++wrong.owner.nodeEpoch;
  bool failed = false;
  try { owner.refreshPartners(wrong, decision); } catch (const kj::Exception&) { failed = true; }
  expect(failed, "used a different owner");
  SizeHistory previous({facet, {WRITE_GENERATION, first.number + 1}, 1, 0, 4096, 0});
  second = &previous;
  failed = false;
  try { sample(); } catch (const kj::Exception&) { failed = true; }
  expect(failed, "mixed pending writes between terms");
}
}  // namespace

int main() {
  idleShard();
  eligibleAtDiscovery();
  rejectForeignEvidence();
  lowerTarget();
  pendingAtFence();
}
