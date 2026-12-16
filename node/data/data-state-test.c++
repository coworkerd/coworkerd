#include "data-state.h"

#include <array>
#include <iostream>

namespace {
using namespace coworkerd::data;
using Reason = PartnerBlocker;
const Shard shard{std::string(64, 'a'), 3};
const Shard other{std::string(64, 'b'), 3};
const Member self{"owner", 2};
const Term term{WRITE_GENERATION, UINT64_MAX - 2};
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
  TermRecord opened{shard, term.number, self, "instance", std::string(32, 'b'), "partners", 1,
      self, term.number - 1, {}, 0};
  view.adopted(opened);
  auto read = [&] {
    reading = true;
    KJ_DEFER(reading = false);
    return view.snapshot().value();
  };
  auto before = read();
  stopped = true;
  view.progress(term.number, Reason::UPLOAD_FAILED);
  view.membership(std::nullopt);
  emit("failed", std::array{read()}, std::nullopt);
  emit("idle", std::array{before}, DataAccounting{});
  opened.previousTerm = opened.number;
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
    log.add(history, 1024);
  };
  add(root, 0, term, 3);
  add(root, 7, term, 1);
  add(root, 9, {term.generation + 1, term.number}, 2);
  add(root, 10, {term.generation, term.number - 1}, 2);
  add({other.namespaceId, root.objectId}, 0, term, 4);
  add({shard.namespaceId, std::string(64, '0')}, 0, term, 2);

  SizeHistory history({{root, 11}, term, 2, 1, 4096, 2});
  SizeHistory::Change staged(history, 4096, 1);
  log.add(history, 1024);
  staged.commit();
  KJ_REQUIRE(history.confirmed({root, 11}, term, 2));
  log.add(history, 1024);
  emit("pending", open, log);
  auto changed = open.front();
  ++changed.term.number;
  emit("replaced", std::array{changed}, log);
}

void takeover() {
  const std::array waits{
    WaitingShard{other, UINT64_MAX, term.number, 2, 1, {"two", "three"}},
    WaitingShard{{shard.namespaceId, 4}, 9, 8, 1, 1, {"spare"}}
  };
  const std::array open{
    OpenDataState{shard, term, PartnerShortfall{shard, term.number, 0, 2, false, Reason::OPENING}},
    OpenDataState{other, {WRITE_GENERATION, 1}, PartnerShortfall{other, 1, 1, 2, false, Reason::POLICY}}
  };
  emit("mixed", open, DataAccounting{}, waits);
  auto stale = open.front();
  ++stale.term.number;
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    (void)dataStateJson(std::array{stale}, {}, {});
  }) != kj::none, "accepted a stale shortfall");
}
}  // namespace

int main() {
  idle();
  accounting();
  takeover();
}
