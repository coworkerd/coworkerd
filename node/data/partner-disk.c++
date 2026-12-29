#include "partner-disk.h"

namespace coworkerd::data {

PartnerWorker::PartnerWorker(kj::Own<const kj::Directory> stack, kj::Own<const kj::Directory> directory,
    std::shared_ptr<PartnerFileIndex> view, LateDisk late)
    : stack(kj::mv(stack)), directory(kj::mv(directory)), files(*this->directory, std::move(late)),
      view(std::move(view)) {
  this->view->install(files);
  usable = true;
}

void PartnerWorker::restore() {
  usable = false;
  view->invalidate();
  files.reload();
  view->install(files);
  usable = true;
}

PartnerResult PartnerWorker::run(PartnerMutation mutation) {
  // One FIFO owns the files. A barrier waits out all earlier copies,
  // including writes whose waiters disconnected before the worker ran.
  if (!usable) restore();
  if (std::holds_alternative<PartnerReopen>(mutation)) return {};
  if (auto* page = std::get_if<PartnerRoster>(&mutation)) {
    return files.uploadedFor(page->shard, page->term, std::move(page->cursor), page->limit);
  }
  if (auto* barrier = std::get_if<PartnerBarrier>(&mutation)) {
    (void)files.lookup(barrier->position);
    return {};
  }
  if (auto* write = std::get_if<PartnerWrite>(&mutation)) {
    // It was admitted before the later term came, and is late.
    const auto& c = write->entry;
    KJ_REQUIRE(!files.gone({c.database, c.shard, c.term, c.number}), "a later term of the shard has begun");
  }
  try {
    if (auto* write = std::get_if<PartnerWrite>(&mutation)) {
      const auto& c = write->entry;
      auto gone = files.append(c, write->prefix, write->now);
      view->publish(files, {c.database, c.shard, c.term, c.number}, gone);
    } else if (auto* trim = std::get_if<PartnerTrim>(&mutation)) {
      std::vector<std::string> gone;
      auto row = files.trim(trim->position, trim->notice, trim->now, &gone);
      view->publish(files, trim->position, gone);
      return row;
    } else if (auto* closure = std::get_if<PartnerClosure>(&mutation)) {
      files.closeDeleted(closure->position);
      view->publish(files, closure->position);
    } else if (auto* settlement = std::get_if<PartnerSettlement>(&mutation)) {
      files.settleDeleted(settlement->position);
      view->publish(files, settlement->position);
    } else if (auto* settled = std::get_if<PartnerSupersession>(&mutation)) {
      auto archive = files.supersede(settled->position, *stack);
      view->publish(files, settled->position);
      return archive;
    } else if (auto* discard = std::get_if<PartnerDiscard>(&mutation)) {
      files.discard(discard->position, discard->status);
      view->publish(files, discard->position);
    } else if (auto* refusal = std::get_if<PartnerScope>(&mutation)) {
      view->publish(*refusal, files.fence(refusal->first, refusal->second));
    } else {
      KJ_REQUIRE(std::holds_alternative<PartnerClose>(mutation));
      files.closeAdmission();
      view->close();
    }
    return {};
  } catch (...) {
    // A missing receipt says nothing about the disk. Expose any durable
    // result before rejecting. An inconclusive reload blocks every reader.
    restore();
    throw;
  }
}

PartnerDisk::PartnerDisk(PartnerQueue queue, uint64_t recordLimit): queue(std::move(queue)) {
  KJ_REQUIRE(bool(this->queue.view) && this->queue.submit && recordLimit > ownerRecordBytes(0));
  frameLimit = recordLimit - ownerRecordBytes(0);
}

bool PartnerDisk::acceptsRecord(rpc::Append::Reader part) const {
  return part.getTotalBytes() <= frameLimit;
}

kj::Promise<void> PartnerDisk::appendAndFlush(const Commit& commit, bool prefix, uint64_t now) {
  KJ_REQUIRE(commit.payload.frames.size() <= frameLimit, "partner record over limit");
  // Copy before returning. Never keep a reference into the RPC or the
  // assembly after cancellation. run() destroys the copy before delivery.
  return queue.submit(PartnerWrite{commit, prefix, now}).ignoreResult();
}

kj::Promise<void> PartnerDisk::settleFailedAppend(PartnerPosition pos) {
  return queue.submit(PartnerBarrier{std::move(pos)}).ignoreResult();
}

kj::Promise<void> PartnerDisk::closeDeleted(PartnerPosition pos) {
  return queue.submit(PartnerClosure{std::move(pos)}).ignoreResult();
}

kj::Promise<void> PartnerDisk::settleDeleted(PartnerPosition pos) {
  return queue.submit(PartnerSettlement{std::move(pos)}).ignoreResult();
}

kj::Promise<std::string> PartnerDisk::supersede(PartnerPosition pos) {
  return queue.submit(PartnerSupersession{std::move(pos)}).then([](PartnerResult reply) {
    return std::get<std::string>(std::move(reply));
  });
}

kj::Promise<void> PartnerDisk::discardDeleted(PartnerPosition pos) {
  auto status = namespaceState(pos.database.object.namespaceId).status;
  KJ_REQUIRE(status == PartnerNamespace::REMOVED || status == PartnerNamespace::MARKED_DELETED,
      "partner discard requires permanent namespace deletion");
  return queue.submit(PartnerDiscard{std::move(pos), status}).ignoreResult();
}

kj::Promise<PartnerRecovery> PartnerDisk::trim(PartnerPosition pos, bool notice, uint64_t now) {
  return queue.submit(PartnerTrim{std::move(pos), notice, now}).then([](PartnerResult reply) {
    return std::get<PartnerRecovery>(std::move(reply));
  });
}

kj::Promise<void> PartnerDisk::fenceAndFlush(Shard shard, Term term) {
  return queue.submit(PartnerScope{std::move(shard), term}).ignoreResult();
}

kj::Promise<void> PartnerDisk::closeAdmissionAndFlush() {
  return queue.submit(PartnerClose{}).ignoreResult();
}

kj::Promise<PartnerPage> PartnerDisk::uploadedFor(Shard shard, Term term, std::string cursor, uint32_t limit) {
  return queue.submit(PartnerRoster{std::move(shard), term, std::move(cursor), limit}).then(
      [](PartnerResult reply) { return std::get<PartnerPage>(std::move(reply)); });
}

bool PartnerDisk::fenced(const Shard& shard, Term term) const {
  return queue.view->fenced(shard, term);
}
bool PartnerDisk::admissionClosed() const {
  return queue.view->admissionClosed();
}
std::optional<PartnerRecovery> PartnerDisk::lookup(const PartnerPosition& pos) const {
  return queue.view->lookup(pos);
}
RecoveryPage PartnerDisk::recover(const std::optional<PartnerScope>& scope,
    std::string cursor, uint32_t limit) const {
  auto page = queue.view->recover(scope, std::move(cursor), limit);
  selectPartnerWork(*this, scope, page);
  return page;
}
Commit PartnerDisk::readCommit(const PartnerPosition& pos) const {
  return queue.view->read(pos);
}

}  // namespace coworkerd::data
