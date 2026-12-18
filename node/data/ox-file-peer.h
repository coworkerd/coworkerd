#pragma once

#include "partner-files.h"

namespace coworkerd::data::probe {

// Only the isolated peer process and the journal tests run their own
// disk work inline. All operations use the same serialized journal.
class FilePeer: public PartnerIO {
public:
  explicit FilePeer(const kj::Directory& journal): files(journal) {}
  std::optional<PartnerRecovery> lookup(const PartnerPosition& pos) const override {
    return files.lookup(pos);
  }
  RecoveryPage recover(const std::optional<PartnerScope>& scope, std::string cursor, uint32_t limit) const override {
    auto page = files.recover(scope, std::move(cursor), limit);
    selectPartnerWork(*this, scope, page);
    return page;
  }
  bool admissionClosed() const override { return files.admissionClosed(); }
  bool fenced(const Shard& shard, Term term) const override { return files.fenced(shard, term); }
  kj::Promise<bool> facetDeleted(Database) override { KJ_UNREACHABLE; }
  kj::Promise<void> closeDeleted(PartnerPosition pos) override {
    files.closeDeleted(pos);
    return kj::READY_NOW;
  }
  kj::Promise<void> settleDeleted(PartnerPosition pos) override {
    files.settleDeleted(pos);
    return kj::READY_NOW;
  }
  kj::Promise<PartnerListingPage> listDatabase(Database, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<PartnerImage>> verifyChain(PartnerPosition, std::vector<PartnerListedFile>) override {
    KJ_UNREACHABLE;
  }
  kj::Promise<void> discardDeleted(PartnerPosition) override { KJ_UNREACHABLE; }
  kj::Promise<void> settleFailedAppend(PartnerPosition) override {
    files.reload();
    return kj::READY_NOW;
  }
  kj::Promise<void> closeAdmissionAndFlush() override {
    files.closeAdmission();
    return kj::READY_NOW;
  }
  kj::Promise<void> fenceAndFlush(Shard shard, Term term) override {
    files.fence(shard, term);
    return kj::READY_NOW;
  }
  Commit readCommit(const PartnerPosition& pos) const override { return files.read(pos); }
  kj::Promise<void> ensureHint(AlarmHint) override { KJ_UNREACHABLE; }
  kj::Promise<void> createSmallLog(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<PartnerPage> uploadedFor(Shard shard, Term term, std::string cursor, uint32_t limit) override {
    return files.uploadedFor(std::move(shard), term, std::move(cursor), limit);
  }

  PartnerFiles& journalFiles() { return files; }

protected:
  PartnerFiles files;
};

}  // namespace coworkerd::data::probe
