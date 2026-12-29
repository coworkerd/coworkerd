#include "owner-files.h"
#include "owner-receipt.h"
#include "replay-job.h"
#include "settlement-links.h"

#include <algorithm>
#include <fcntl.h>

namespace coworkerd::data {

OwnerFiles::OwnerFiles(const kj::Directory& parent, Database db, Term epoch, uint32_t shard, LateDisk late)
    : directory(parent), db(std::move(db)), epoch(epoch), shard(shard), late(std::move(late)),
      journal(directory, this->db, epoch) {}

kj::Path OwnerFiles::path(uint64_t number) const {
  KJ_REQUIRE(number, "missing owner position");
  return kj::Path::parse(kj::str(ownerStem(db, epoch).c_str(), "-", number, ".commit"));
}

kj::Path OwnerFiles::roster(const Shard& scope, uint64_t number) {
  return kj::Path::parse(kj::str(receiptName(scope, number).c_str()));
}

void OwnerFiles::prepare(const state::NamespaceRegistration& space, const File& cut,
    const VerifiedHistory& verified) {
  KJ_REQUIRE(space.namespaceId == db.object.namespaceId &&
      shardOf(db.object.objectId, space.shards) == shard, "wrong owner registration");
  auto through = verified.plan().through;
  if (through != UINT64_MAX) {
    KJ_REQUIRE(!directory.exists(path(through + 1)), "recover the surviving owner tail first");
  }
  journal.reopen(space, {db, cut}, verified);
  // Consume the empty-term proof before any commit can be admitted.
  // A delayed OPEN retry must never recreate it.
  auto name = roster({db.object.namespaceId, shard}, epoch);
  KJ_IF_SOME(file, directory.tryOpenFile(name)) {
    auto body = file->readAllBytes();
    KJ_REQUIRE(body.size() > 1 && (body[0] == '0' || body[0] == '1'), "damaged owner roster");
    if (body[0] == '0') {
      body[0] = '1';
      auto next = directory.replaceFile(name, kj::WriteMode::MODIFY);
      next->get().writeAll(body);
      next->get().sync();
      next->commit();
    }
    directory.sync();
  }
}

OwnerEvidence OwnerFiles::append(const Commit& entry, bool flush) {
  KJ_REQUIRE(entry.database == db && entry.term == epoch && entry.shard == shard && entry.number,
      "wrong owner append");
  auto saved = journal.saved();
  auto n = entry.number;
  KJ_REQUIRE(saved.registered && !saved.settled && n > saved.published &&
      (n - 1 <= std::max(saved.exposed, saved.published) || directory.exists(path(n - 1))),
      "unprepared or discontinuous owner log");
  auto together = flush ? late.together : nullptr;
  late.record(path(n), false);
  bool fresh = journal::install(directory, path(n), entry, {}, n > saved.exposed, flush && !together);
  if (!fresh) late.record(path(n), true);
  if (together) together->written(directory, path(n), fresh);
  else if (!flush) late.written();
  saved.exposed = std::max(saved.exposed, n);
  return saved;
}

RecordReader ownerRecordReader(const std::filesystem::path& stack, Database db, Term term, uint32_t shard) {
  // Opened by the first read, not on the loop that asks for the reader.
  auto directory = std::make_shared<kj::Maybe<kj::Own<const kj::Directory>>>();
  return [path = stack / "owner-records", stem = ownerStem(db, term), directory, db, term, shard](uint64_t number)
      -> std::shared_ptr<const Commit> {
    if (*directory == kj::none) {
      *directory = kj::newDiskDirectory(KJ_SYSCALL_FD(open(path.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
    }
    auto name = kj::Path::parse(kj::str(stem.c_str(), "-", number, ".commit"));
    auto entry = journal::read(*KJ_ASSERT_NONNULL(*directory), name, db, shard, term, number);
    if (!entry) return nullptr;
    return std::make_shared<const Commit>(std::move(*entry));
  };
}

std::optional<Commit> OwnerFiles::read(uint64_t number) const {
  return journal::read(directory, path(number), db, shard, epoch, number);
}

void OwnerFiles::published(const FileKey& accepted, uint64_t previous, bool onlyCopy) {
  // A snapshot or a merge may start long before this stream. Retain
  // the previous endpoint through a partial trim or a lost reply.
  auto& f = accepted.file;
  auto saved = journal.read();
  KJ_REQUIRE(saved.registered && !saved.settled && f.start && f.start - 1 <= previous &&
      previous < f.end &&
      (previous == saved.published || f.end <= saved.published), "outside local owner records");
  journal.published(accepted, onlyCopy);
  for (auto n = previous + 1;; ++n) {
    late.remove(directory, path(n));
    if (n == f.end) break;
  }
  late.written();
}

std::string OwnerFiles::reclaim(const SelectedOwnerCut& proof, const kj::Directory& stack) {
  const auto& expected = proof.receipt();
  expected.requireStream(db, epoch);
  auto last = expected.settled;
  KJ_REQUIRE(last == UINT64_MAX || !directory.exists(path(last + 1)), "later owner admission");
  std::string archived;
  if (!journal.read().settled) {
    KJ_REQUIRE(read(last).has_value(), "missing final owner record");
    // A restart can finish ordinary trim using the receipt alone.
    // The second names must therefore be durable before the receipt.
    SettlementLinks links(stack, SUPERSEDED);
    for (auto n = last; n > expected.published; --n) links.add(directory, path(n));
    archived = links.sync();
  }
  journal.settle(proof);
  for (auto n = last; n > expected.published; --n) directory.tryRemove(path(n));
  directory.tryRemove(kj::Path::parse(kj::str(ownerStem(db, epoch).c_str(), ".ranges")));
  directory.sync();
  return archived;
}

void OwnerFiles::settlePublishedFacet(const FacetKey& mark) {
  KJ_REQUIRE(mark.deleted && mark.database == db && db.number, "foreign facet mark");
  auto saved = journal.read();
  KJ_REQUIRE(saved.exposed <= saved.published &&
      (saved.published == UINT64_MAX || !directory.exists(path(saved.published + 1))),
      "facet still has unpublished records");
  // A cold descendant need never have had a writer in this term.
  // Only a nonempty handover stream has a position to settle.
  if (saved.published) {
    KJ_REQUIRE(saved.registered);
    journal.settle(saved.published, DeletionBasis::FACET);
  }
}

std::optional<uint64_t> OwnerFiles::inspect(const FlushCheck& check) const {
  KJ_REQUIRE(bool(check) && check->database == db && check->term == epoch && check->number &&
      check->recordBytes > OWNER_HEADER + OWNER_DIGEST, "foreign interrupted flush");
  auto saved = journal.read();
  KJ_REQUIRE(saved.registered && !saved.settled && saved.published < check->number,
      "inactive or covered owner position");
  if (auto found = read(check->number)) {
    auto bytes = ownerRecordBytes(found->payload.frames.size());
    KJ_REQUIRE(bytes == check->recordBytes, "different interrupted owner record");
    return bytes;
  }
  // A local miss cannot contradict the durable watermark. A clean
  // miss only authorizes the budget to start a separate suffix proof.
  KJ_REQUIRE(saved.exposed < check->number, "missing possibly exposed record");
  return std::nullopt;
}

OwnerFileReply OwnerFileJob::run(const std::filesystem::path& stack, LateDisk late) const {
  KJ_REQUIRE(!registration.expired() && space.namespaceId == db.object.namespaceId &&
      shardOf(db.object.objectId, space.shards) == shard, "obsolete owner file job");
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
  bool prepare = std::holds_alternative<OwnerBase>(action);
  auto directory = root->openSubdir(kj::Path({"owner-records"}), prepare
      ? kj::WriteMode::CREATE | kj::WriteMode::MODIFY : kj::WriteMode::MODIFY);
  if (prepare) root->sync();
  OwnerFiles records(*directory, db, term, shard, std::move(late));
  if (auto base = std::get_if<OwnerBase>(&action)) {
    KJ_REQUIRE(bool(base->result));
    records.prepare(space, base->cut, base->result->history);
  } else if (auto record = std::get_if<Commit>(&action)) {
    return {records.append(*record, onlyCopy)};
  } else if (auto proof = std::get_if<OwnerCoverage>(&action)) {
    records.published(proof->accepted, proof->previous, onlyCopy);
  } else if (auto cut = std::get_if<SelectedOwnerCut>(&action)) {
    auto archived = records.reclaim(*cut, *root);
    return {records.evidence(), {}, {}, {}, std::move(archived)};
  } else if (auto mark = std::get_if<FacetKey>(&action)) {
    records.settlePublishedFacet(*mark);
  } else if (auto get = std::get_if<RetainedCommit>(&action)) {
    auto state = records.evidence();
    KJ_REQUIRE(state.registered && !state.settled && get->number > state.published &&
        get->number - 1 <= std::max(state.published, state.exposed), "unavailable owner record");
    auto entry = records.read(get->number);
    KJ_REQUIRE(entry.has_value(), "missing retained commit");
    if (get->expose) records.append(*entry);
    return {records.evidence(), {}, {}, std::move(entry)};
  } else {
    auto& check = std::get<FlushCheck>(action);
    auto bytes = records.inspect(check);
    return {records.evidence(), check, bytes};
  }
  return {records.evidence()};
}

namespace {
// The file worker and recovery adapter must agree on what constitutes
// a clean miss. In particular a possibly exposed hole cannot initiate
// suffix retirement, even when the ticket and record size are correct.
void verifyInspection(const FlushCheck& check, const OwnerFileReply& answer) {
  auto& receipt = answer.evidence;
  receipt.requireStream(check->database, check->term);
  KJ_REQUIRE(answer.checked == check && !answer.retained &&
      receipt.registered && !receipt.settled && receipt.deletion == DeletionBasis::NONE &&
      check->number > receipt.published &&
      (answer.bytes ? *answer.bytes == check->recordBytes : check->number > receipt.exposed),
      "different owner inspection");
}
}  // namespace

void OwnerFileJob::verify(const OwnerFileReply& answer) const {
  if (auto check = std::get_if<FlushCheck>(&action)) {
    KJ_REQUIRE(bool(*check) && (*check)->database == db && (*check)->term == term,
        "foreign owner inspection");
    return verifyInspection(*check, answer);
  }
  auto& receipt = answer.evidence;
  receipt.requireStream(db, term);
  if (auto cut = std::get_if<SelectedOwnerCut>(&action)) {
    KJ_REQUIRE(receipt == cut->receipt() && !answer.checked && !answer.bytes && !answer.retained,
        "different selected owner settlement");
    return;
  }
  if (auto mark = std::get_if<FacetKey>(&action)) {
    KJ_REQUIRE(mark->deleted && mark->database == db && db.number &&
        !answer.checked && !answer.bytes && !answer.retained &&
        receipt.exposed <= receipt.published && receipt.published == receipt.settled &&
        (receipt.settled ? receipt.registered && receipt.deletion == DeletionBasis::FACET
                         : receipt.deletion == DeletionBasis::NONE), "unsettled published facet");
    return;
  }
  KJ_REQUIRE(receipt.registered && !receipt.settled, "inactive owner journal");
  if (auto get = std::get_if<RetainedCommit>(&action)) {
    auto& entry = answer.retained;
    KJ_REQUIRE(entry.has_value() && !answer.checked && !answer.bytes &&
        entry->database == db && entry->term == term && entry->shard == shard &&
        entry->number == get->number && entry->number > receipt.published &&
        (!get->expose || receipt.exposed >= get->number), "different retained owner record");
    return;
  }
  KJ_REQUIRE(!answer.retained, "unexpected retained commit");
  KJ_REQUIRE(!answer.checked && !answer.bytes, "unexpected inspection");
  if (auto commit = std::get_if<Commit>(&action)) {
    KJ_REQUIRE(receipt.exposed >= commit->number, "unrecorded owner exposure");
  } else if (auto covered = std::get_if<OwnerCoverage>(&action)) {
    KJ_REQUIRE(receipt.published >= covered->accepted.file.end, "unsaved publication");
  } else {
    auto& base = std::get<OwnerBase>(action);
    KJ_REQUIRE(bool(base.result) && receipt.published == base.result->history.plan().through,
        "different owner prefix");
  }
}

namespace {

class InterruptedOwner final: public FlushRecovery {
public:
  InterruptedOwner(FlushCheck original, SubmitOwnerFile submit, std::function<bool()> stopped)
      : original(std::move(original)), submit(std::move(submit)), stopped(std::move(stopped)) {}

  kj::Promise<void> settle(FlushCheck check) override {
    KJ_REQUIRE(bool(original) && original == check && stopped(), "active or unrelated owner flush");
    // The mailbox dispatches each job directly to the FIFO file worker.
    // Once the stream is destroyed no new write can be submitted. This
    // read therefore also waits out cancelled jobs still on the worker.
    auto result = co_await submit(check);
    KJ_REQUIRE(stopped() && result, "stale owner inspection");
    verifyInspection(check, *result);
    observation = std::move(result);
  }

  kj::Promise<std::optional<uint64_t>> inspect(FlushCheck check) override {
    KJ_REQUIRE(bool(observation) && observation->checked == check && stopped(), "owner flush not settled");
    return observation->bytes;
  }

private:
  FlushCheck original;
  SubmitOwnerFile submit;
  std::function<bool()> stopped;
  std::shared_ptr<const OwnerFileReply> observation;
};

}  // namespace

kj::Promise<void> reconcileOwnerFlush(std::shared_ptr<NodeUploadBudget> budget,
    FlushCheck check, SuffixRecovery& retirement, SubmitOwnerFile submit, std::function<bool()> stopped) {
  KJ_REQUIRE(bool(budget) && check && submit && stopped, "incomplete owner recovery");
  // A new interruption can reuse every field of an old ticket. Do not
  // submit work for a stale caller. The budget checks again after I/O.
  KJ_REQUIRE(budget->interrupted(check->database, check->term, check->number) == check,
      "stale interrupted flush");
  InterruptedOwner disk(check, std::move(submit), std::move(stopped));
  co_await budget->reconcile(std::move(check), disk, retirement);
}

}  // namespace coworkerd::data
