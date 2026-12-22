#include "data-state.h"

#include <array>
#include <iostream>

namespace {
using namespace coworkerd::data;
using Reason = PartnerBlocker;
const Shard shard{std::string(64, 'a'), 3};
const Shard other{std::string(64, 'b'), 3};
const Member self{"owner", 2};
const Term term{UINT32_MAX - 2};
const Object root{shard.namespaceId, "0000000000000403" + std::string(48, 'f')};

void emit(const char* name, std::span<const OpenDataState> open,
    const std::optional<DataAccounting>& log, std::span<const WaitingShard> waits = {}) {
  std::cout << name << ' ' << dataStateJson(open, waits, log) << '\n';
}

// No database handle, opener or storage adapter exists in this process.
// The only live query permitted during inspection is the confirmation fence.
void idle() {
  bool reading = false, stopped = false;
  PartnerCoverage view(shard, 1024, self, [&](const TermRecord&) { return stopped; },
      [&](const TermRecord&) {
    KJ_REQUIRE(!reading, "inspection started partner work");
    return Reason::ELIGIBILITY;
  });
  const std::vector<Member> members{self, {"a", 1}, {"b", 1}, {"c", 1}};
  view.membership(members);
  KJ_REQUIRE(!view.snapshot());
  TermRecord opened{shard, term, self, "instance", std::string(32, 'b'), {}, 0};
  view.adopted(opened);
  auto read = [&] {
    reading = true;
    KJ_DEFER(reading = false);
    return view.snapshot().value();
  };
  auto before = read();
  stopped = true;
  view.progress(term, Reason::UPLOAD_FAILED);
  view.membership(std::nullopt);
  emit("failed", std::array{read()}, std::nullopt);
  view.progress(term, Reason::ELIGIBILITY);
  view.eligibilityChanged();
  emit("reselect", std::array{read()}, DataAccounting{});
  for (const auto& [name, reason]: std::array{
      std::pair{"checking", Reason::CHECKING}, std::pair{"membership", Reason::MEMBERSHIP},
      std::pair{"policy", Reason::POLICY}, std::pair{"uploading", Reason::UPLOADING}}) {
    view.progress(term, reason);
    emit(name, std::array{read()}, DataAccounting{});
  }
  emit("idle", std::array{before}, DataAccounting{});
  ++opened.number;
  opened.partners = {"a"};
  opened.confirmations = 1;
  stopped = false;
  view.adopted(opened);
  emit("partial", std::array{read()}, DataAccounting{});
  view.membership(std::span(members).first(2));
  emit("full", std::array{read()}, DataAccounting{});
}

void accounting() {
  const std::array open{OpenDataState{shard, term, {}}, OpenDataState{other, term, {}}};
  DataAccounting log;
  auto add = [&](Object object, uint32_t number, Term position, uint32_t pages) {
    SizeHistory history({{object, number}, position, 2, 1, 4096, pages});
    SizeHistory::Change shrink(history, 4096, 1);
    shrink.commit();
    log.addRetained(history, 1024, 1);
  };
  add(root, 0, term, 3);
  add(root, 7, term, 1);
  add(root, 9, term + 2, 2);  // Neither the current term nor its replacement.
  add(root, 10, term - 1, 2);
  add({other.namespaceId, root.objectId}, 0, term, 4);
  add({shard.namespaceId, std::string(64, '0')}, 0, term, 2);

  SizeHistory history({{root, 11}, term, 2, 1, 4096, 2});
  SizeHistory::Change staged(history, 4096, 1);
  log.addRetained(history, 1024, 1);
  staged.commit();
  KJ_REQUIRE(history.confirmed({root, 11}, term, 2));
  log.addRetained(history, 1024, 1);
  log.observeSmallLogs({root, 0}, 500);
  log.observeSmallLogs({root, 11}, 1024);
  log.observeSmallLogs({root, 7}, 1024);
  log.observeSmallLogs({{other.namespaceId, root.objectId}, 0}, 1);
  emit("pending", open, log);
  auto changed = open.front();
  ++changed.term;
  emit("replaced", std::array{changed}, log);
  auto inherited = history.current();
  inherited.term = changed.term;
  inherited.answeredCut = inherited.through + 1;
  SizeHistory latest(inherited);
  SizeHistory::Change(latest, 4096, 2).commit();
  DataAccounting newer;
  newer.addRetained(latest, 1024, 2);
  emit("newerLog", open, newer);
  emit("currentLog", std::array{changed}, newer);
}

void siblings() {
  SizeHistory one({{root, 0}, term, 2, 1, 4096, 5});
  SizeHistory two({{root, 7}, term, 2, 1, 4096, 4});
  SizeHistory::Change(one, 4096, 3).commit();
  SizeHistory::Change(one, 4096, 1).commit();
  SizeHistory::Change(two, 4096, 2).commit();
  auto sample = [&](const char* name, uint64_t first, uint64_t second) {
    DataAccounting log;
    log.addRetained(one, 1024, first);
    log.addRetained(two, 1024, second);
    emit(name, std::array{OpenDataState{shard, term, {}}}, log);
  };
  sample("both", 1, 1);
  sample("partialAnswer", 2, 1);
  sample("oneLeft", 3, 1);
  sample("settled", 3, 2);
  KJ_REQUIRE(one.writesPending() && two.writesPending(), "inspection changed the histories");

  DataAccounting::PendingWrites total{UINT64_MAX - 1, UINT64_MAX - 1};
  total.include(1);
  KJ_REQUIRE(total.databases == UINT64_MAX && total.heldBytes == UINT64_MAX);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { total.include(0); }) != kj::none, "database count overflow");
  total.databases = 0;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { total.include(1); }) != kj::none, "byte count overflow");
}

void takeover() {
  const std::array waits{
    WaitingShard{other, UINT32_MAX, term, 2, 1, {"two", "three"}},
    WaitingShard{{shard.namespaceId, 4}, 9, 8, 1, 1, {"spare"}}
  };
  const std::array open{
    OpenDataState{shard, term, PartnerShortfall{shard, term, 0, 2, false, Reason::OPENING}},
    OpenDataState{other, 1, PartnerShortfall{other, 1, 1, 2, false, Reason::POLICY}}
  };
  emit("mixed", open, DataAccounting{}, waits);
  emit("unavailable", {}, std::nullopt, waits);
  auto stale = open.front();
  ++stale.term;
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    (void)dataStateJson(std::array{stale}, {}, {});
  }) != kj::none, "accepted a stale shortfall");
}
}  // namespace

int main() {
  std::cout << "problems " << dataStateJson({}, {}, DataAccounting{},
      std::array{shard, Shard{shard.namespaceId, 4}}, std::array{other}) << '\n';
  idle();
  accounting();
  siblings();
  takeover();
}
