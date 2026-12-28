#include "owner-recovery.h"

#include "bucket-history.h"
#include "bucket-open.h"

#include <algorithm>
#include <charconv>

namespace coworkerd::data {
namespace {

uint64_t field(std::string_view& input) {
  auto end = input.find('\n');
  KJ_REQUIRE(end != input.npos && end > 0 && (end == 1 || input.front() != '0'), "invalid recovery field");
  uint64_t value = 0;
  auto result = std::from_chars(input.data(), input.data() + end, value);
  KJ_REQUIRE(result.ec == std::errc{} && result.ptr == input.data() + end, "invalid recovery number");
  input.remove_prefix(end + 1);
  return value;
}

}  // namespace

RecoveryJournal::RecoveryJournal(const kj::Directory& directory, Database database, Term term)
    : directory(directory), database(std::move(database)), term(term),
      name(ownerStem(this->database, term) + ".recovery") {}

OwnerEvidence RecoveryJournal::read() const {
  auto evidence = saved();
  if (!evidence.registered || evidence.settled) return evidence;
  auto end = std::max(evidence.exposed, evidence.published);
  auto exists = [&](uint64_t n) {
    return directory.exists(kj::Path::parse(kj::str(ownerStem(database, term).c_str(), "-", n, ".commit")));
  };
  while (end != UINT64_MAX && exists(end + 1)) evidence.exposed = ++end;
  return evidence;
}

OwnerEvidence RecoveryJournal::saved() const {
  KJ_IF_SOME(file, directory.tryOpenFile(kj::Path::parse(name.c_str()))) {
    auto bytes = file->readAllText();
    std::string_view rest(bytes.begin(), bytes.size());
    KJ_REQUIRE(rest.starts_with(name + "\n"), "different recovery stream");
    rest.remove_prefix(name.size() + 1);
    auto registered = field(rest), exposed = field(rest), published = field(rest);
    auto settled = field(rest), basis = field(rest);
    KJ_REQUIRE(rest.empty() && registered <= 1 && basis <= unsigned(DeletionBasis::SUPERSEDED) &&
        bool(settled) == bool(basis));
    KJ_REQUIRE(!settled || (settled >= exposed && settled >= published));
    KJ_REQUIRE(basis != 1 || database.number);
    KJ_REQUIRE(basis != 3 || registered);
    if (basis == unsigned(DeletionBasis::SUPERSEDED)) {
      KJ_REQUIRE(registered && settled > published && settled - std::max(exposed, published) <= 1,
          "invalid superseded owner boundary");
    }
    return {database, term, bool(registered), exposed, published, settled, static_cast<DeletionBasis>(basis)};
  }
  return {database, term};
}

void RecoveryJournal::save(const OwnerEvidence& state, bool flush) const {
  auto bytes = kj::str(name.c_str(), "\n", unsigned(state.registered), "\n", state.exposed,
      "\n", state.published, "\n", state.settled, "\n", unsigned(state.deletion), "\n");
  auto next = directory.replaceFile(kj::Path::parse(name.c_str()), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  next->get().writeAll(bytes);
  if (flush) next->get().sync();
  next->commit();
  if (flush) directory.sync();
}

void RecoveryJournal::registered(const state::NamespaceRegistration& registration) {
  KJ_REQUIRE(registration.namespaceId == database.object.namespaceId, "different namespace");
  auto evidence = read();
  KJ_REQUIRE(!evidence.settled);
  evidence.registered = true;
  save(evidence);
}

void RecoveryJournal::endsAt(uint64_t position) {
  auto evidence = saved();
  KJ_REQUIRE(!evidence.settled && position >= evidence.published, "closed recovery stream");
  evidence.exposed = position;
  save(evidence);
}

void RecoveryJournal::published(const FileKey& accepted, bool flush) {
  (void)key(accepted);
  auto& file = accepted.file;
  KJ_REQUIRE(accepted.database == database && file.term == term && file.kind != File::CUT);
  auto evidence = read();
  // An independent partner answer may arrive while the terminal save
  // or its reply is outstanding. It can only prove prior positions. Keep
  // the fence and the exposure history, including after a lost reply.
  KJ_REQUIRE(!evidence.settled || file.end <= evidence.settled, "publication past deletion fence");
  KJ_REQUIRE(evidence.deletion != DeletionBasis::SUPERSEDED || file.end <= evidence.published,
      "publication of a superseded record");
  KJ_REQUIRE(file.start - 1 <= evidence.published, "unproved publication prefix");
  evidence.published = std::max(evidence.published, file.end);
  save(evidence, flush);
}

void RecoveryJournal::inherit(const FileKey& cut, const VerifiedHistory& history) {
  (void)key(cut);
  KJ_REQUIRE(cut.database == database && cut.file.term == term && cut.file.kind == File::CUT);
  const auto& plan = history.plan();
  KJ_REQUIRE(history.database() == database && !plan.cutChain.empty() &&
      plan.cutChain.front() == cut.file, "different database or cut");
  KJ_REQUIRE(plan.through == cut.file.start - 1, "publication does not meet the cut");
  auto earlier = [&](const File& file) { return file.term < term; };
  KJ_REQUIRE((!plan.snapshot || earlier(*plan.snapshot)) &&
      std::ranges::all_of(plan.logs, earlier), "not an earlier publication");
  auto evidence = read();
  KJ_REQUIRE(!evidence.settled);
  evidence.published = std::max(evidence.published, plan.through);
  save(evidence);
}

void RecoveryJournal::reopen(const state::NamespaceRegistration& registration,
    const FileKey& answered, const VerifiedHistory& history) {
  KJ_REQUIRE(registration.namespaceId == database.object.namespaceId, "different opening namespace");
  (void)key(answered);
  auto& cut = answered.file;
  auto& plan = history.plan();
  KJ_REQUIRE(answered.database == database && history.database() == database &&
      cut.kind == File::CUT && cut.term <= term && cut.start - 1 <= plan.through,
      "unrelated owner replay");
  if (!plan.cutChain.empty() && plan.cutChain.front().term >= cut.term) {
    KJ_REQUIRE(plan.cutChain.front() == cut, "another opening cut");
  } else {
    KJ_REQUIRE(plan.snapshot.has_value() && snapshotCoversCut(*plan.snapshot, cut, term),
        "missing answered cut");
  }
  auto current = [&](const File& file) { return file.term <= term; };
  KJ_REQUIRE((!plan.snapshot || current(*plan.snapshot)) &&
      std::ranges::all_of(plan.logs, current), "newer owner replay");
  auto saved = read();
  KJ_REQUIRE(!saved.settled && plan.through >= saved.published && plan.through >= saved.exposed,
      "owner replay needs recovery");
  saved.registered = true;
  saved.published = plan.through;
  save(saved);
}

SelectedOwnerCut SelectedOwnerCut::verify(const VerifiedHistory& history, Term serving,
    const ShardOpenings& holder, OwnerEvidence prefix, uint64_t last, std::optional<File> higherSnapshot) {
  const auto& plan = history.plan();
  KJ_REQUIRE(history.database() == prefix.database && prefix.registered && !prefix.settled &&
      prefix.deletion == DeletionBasis::NONE && last > prefix.published && last >= prefix.exposed &&
      last - std::max(prefix.published, prefix.exposed) <= 1, "different retained owner suffix");
  auto current = [&](const File& file) { return file.term <= serving; };
  // A partner change keeps the answer. Release and reacquisition clear
  // it, even if the same process later serves this database again.
  auto answered = holder.answeredCut(prefix.database);
  KJ_REQUIRE(holder.owns(prefix.database, serving) && answered &&
      prefix.term < answered->term && answered->term <= serving &&
      answered->start && answered->start - 1 <= plan.through &&
      plan.through >= prefix.published && (!plan.snapshot || current(*plan.snapshot)) &&
      std::ranges::all_of(plan.logs, current), "missing selected opening cut");
  if (!plan.cutChain.empty() && plan.cutChain.front().term >= answered->term) {
    KJ_REQUIRE(plan.cutChain.front() == *answered, "missing selected opening cut");
  } else {
    KJ_REQUIRE(plan.snapshot.has_value() && snapshotCoversCut(*plan.snapshot, *answered, serving) &&
        std::ranges::all_of(plan.outsideChain, [&](const File& cut) {
      return cut.term < answered->term || cut == *answered;
    }), "missing selected opening cut");
  }
  // A higher snapshot can fence an earlier cut out of the chain.
  // Use the strictest line, never a later replay endpoint alone.
  auto line = std::find_if(plan.cutChain.rbegin(), plan.cutChain.rend(),
      [&](const File& cut) { return cut.term > prefix.term; });
  auto limit = line == plan.cutChain.rend() ? UINT64_MAX : line->start - 1;
  if (plan.snapshot && plan.snapshot->term > prefix.term) limit = std::min(limit, plan.snapshot->end);
  if (higherSnapshot) {
    KJ_REQUIRE(higherSnapshot->kind == File::SNAPSHOT && higherSnapshot->term > prefix.term &&
        current(*higherSnapshot), "foreign snapshot line");
    limit = std::min(limit, higherSnapshot->end);
  }
  // A listed and verified higher snapshot covers earlier positions and
  // excludes later ones (§6.3). Selected logs of later terms cover positions
  // too: no file of this term counts there (§3, rule 3), and their owner may
  // have removed the originals (§5). Below the line the number has only one
  // content (§4.3). A merge can end before the line, with files of this term
  // behind it. The caller has compared those. One that continues the prefix
  // would have been credited. No line may contradict the credited prefix.
  bool snapshot = higherSnapshot && plan.snapshot && plan.snapshot->term > prefix.term;
  auto decided = prefix.published;
  for (auto& file : plan.logs) {
    if (file.end <= decided) continue;
    bool own = file.term == prefix.term && decided > prefix.published;
    if (file.start - 1 > decided || !(own || file.term > prefix.term)) break;
    decided = file.end;
  }
  KJ_REQUIRE(limit == prefix.published || (limit > prefix.published &&
      (snapshot || decided >= std::min(limit, last))), "unproved owner exclusion");
  prefix.settled = last;
  prefix.deletion = DeletionBasis::SUPERSEDED;
  return SelectedOwnerCut(std::move(prefix));
}

void RecoveryJournal::settle(const SelectedOwnerCut& proof) {
  auto& expected = proof.receipt();
  expected.requireStream(database, term);
  auto before = expected;
  before.settled = 0;
  before.deletion = DeletionBasis::NONE;
  auto saved = read();
  KJ_REQUIRE(saved == before || saved == expected, "changed owner settlement");
  save(expected);  // Repeat both syncs even when a prior rename is visible.
}

void RecoveryJournal::preserveAdmission(uint64_t number) {
  auto saved = read();
  KJ_REQUIRE(saved.deletion != DeletionBasis::SUPERSEDED && number && saved.registered &&
      saved.settled == number && std::max(saved.published, saved.exposed) == number - 1,
      "unexpected terminal admission");
  // Conservative possible exposure, never a confirmation or publication.
  saved.exposed = number;
  save(saved);
}

void RecoveryJournal::settle(uint64_t through, DeletionBasis basis) {
  auto evidence = read();
  KJ_REQUIRE(through && through >= evidence.exposed && through >= evidence.published);
  KJ_REQUIRE(basis >= DeletionBasis::FACET && basis <= DeletionBasis::REGISTRATION_GONE &&
      (basis != DeletionBasis::FACET || database.number) &&
      (basis != DeletionBasis::REGISTRATION_GONE || evidence.registered));
  KJ_REQUIRE(!evidence.settled || (evidence.settled == through && evidence.deletion == basis),
      "different terminal settlement");
  evidence.settled = through;
  evidence.deletion = basis;
  // Resync even on a retry. An earlier directory sync may have failed.
  save(evidence);
}

}  // namespace coworkerd::data
