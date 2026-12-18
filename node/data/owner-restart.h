#pragma once

#include "departure.h"
#include "leaving.h"
#include "owner-files.h"
#include "node-finish.h"
#include "node-grant.h"
#include "uploader.h"

namespace coworkerd::data {

// The old journal is read independently of the process writer. Both
// protected return and departure verify the frozen index after upload.
struct RetainedPublisher {
  NodeGrant& grant;
  const TermRecord& old;
  const Handover& frozen;
  UploadPolicy policy;
  PublicationSend send;
  std::function<kj::Promise<void>(FileKey)> afterPut = {};

  kj::Promise<void> publishRoots(const OwnerInventory&);

private:
  kj::Promise<void> publishRoot(Handover::Stream, const OwnerInventory::Retained&, bool onlyTerm);
};

// Keep the attempt on CONTROL across uncertain creates. The directory,
// registration lease, departure controller and retained log stay with the
// same process for the lifetime of the attempt.
class OwnerRestart final: private LeavingIO {
public:
  using Store = BucketTerms<ObjectStore, TermCodecs>;
  using Holder = SoleHolder<Store>;
  struct Work {
    std::function<void(const TermRecord&)> stop;
    // The file worker can freeze the index only after every previously
    // admitted write has settled or can no longer reach disk.
    std::function<kj::Promise<void>(TermRecord)> settle;
    // publishRoots() already writes each root hint before its conditional
    // log PUT. An additional producer must provide both passes or neither.
    // The retained producer uses Holder::dispatch at each actual send.
    // Hints precede publication. Successful return alone proves nothing.
    using Publish = std::function<kj::Promise<void>(Holder&, const Handover&, TermRecord)>;
    Publish hints;
    Publish upload;
    // The same policy that authorized the original one-commit writes.
    UploadPolicy policy{};
    // Isolated integration fixtures can drop the response before
    // the publisher sees it. No effect on selection or authorization.
    std::function<kj::Promise<void>(FileKey)> afterPut = {};
  };

  OwnerRestart(NodeGrant&, BucketMembers&, NodeClaim, NodeFinish, state::NodeDirectory&,
      state::NodeRegistration, const VoluntaryDepartureController&, TermRecord old,
      std::optional<TermRecord> proposal, Work, PartnerPolicy = {});
  KJ_DISALLOW_COPY_AND_MOVE(OwnerRestart);

  // A successful release to a successor yields no local acquisition.
  kj::Promise<std::optional<Takeover>> run();

private:
  NodeGrant& grant;
  BucketMembers& members;
  NodeClaim claim;
  NodeFinish transport;
  state::NodeDirectory& directory;
  state::NodeRegistration current;
  const VoluntaryDepartureController& admission;
  TermRecord old;
  NamespaceRevocations::Proof previousWriter;
  // No local proposal when the successor was already in the bucket.
  std::optional<TermRecord> proposal;
  Work work;
  PartnerPolicy policy;
  std::weak_ptr<const Member> epoch;
  Store store;
  std::optional<Handover> frozen;
  std::optional<Holder> holder;
  bool running = false, stopped = false, proven = false, releasing = false;

  std::optional<Member> selfMember() const override;
  bool leaseValid() const override;
  kj::Promise<bool> isRetired(std::string id) override;
  kj::Promise<bool> namespaceActive(std::string id) override;
  void stopConfirming(const TermRecord&) override;
  kj::Promise<void> publishHintsBeforeUpload(TermRecord) override;
  kj::Promise<void> uploadAll(TermRecord) override;
  kj::Promise<std::optional<TermRecord>> latest(Shard) override;
  kj::Promise<void> releasePrevious(Release) override;
  kj::Promise<Takeover> acquire();

  // Only recoverSoleHolder receives this interface.
  kj::Promise<void> notify(Member, rpc::Stopping::Reader) override { KJ_UNREACHABLE; }
  kj::Promise<void> markRestart(Member, uint64_t) override { KJ_UNREACHABLE; }
  kj::Promise<bool> releaseIfHighest(Release) override { KJ_UNREACHABLE; }
  kj::Promise<void> uploadPartnerRecords() override { KJ_UNREACHABLE; }
  kj::Promise<void> retire(Member) override { KJ_UNREACHABLE; }
};

}  // namespace coworkerd::data
