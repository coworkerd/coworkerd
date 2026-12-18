#pragma once

#include "lazy-open.h"
#include "restore-source.h"
#include "uploader.h"

namespace coworkerd::data {

// One reservation on one owner. The holder keeps this across attempts,
// including an interrupted upload. No grant or scratch goes in the bucket.
class RestoreDestination {
public:
  RestoreDestination(RestoreCall, RestoreIO::Reservation, Term, uint64_t ownerEpoch,
      std::unique_ptr<UploadStore>);
  KJ_DISALLOW_COPY_AND_MOVE(RestoreDestination);

  // A fresh non-serving open takes the cut and measures the selected
  // position before each copy. The owner keeps the job alive if the RPC
  // disappears. No second writer may advance a grant while it settles.
  struct Lease {
    LocalPosition position;
    std::function<bool()> current;
    std::function<kj::Promise<void>()> confirm;
    std::function<kj::Promise<void>()> release;
  };
  std::unique_ptr<RestoreCopy> open(const RestoreCall&, const RestoreIO::Reservation&,
      RestoreWorkers&, Lease);

  // One sample per term, even if the same owner has to reopen the
  // reservation with a fresh grant before publication is settled.
  int64_t firstFileTime(const std::function<int64_t()>& now);

private:
  class Port;
  RestoreCall call;
  RestoreIO::Reservation reservation;
  Term term;
  uint64_t epoch;
  std::unique_ptr<UploadStore> store;
  RestoreUploader uploader;
  RestoreTarget::Head head;
  std::optional<int64_t> sampledMs;
  RestoreSelection staged;
  bool busy = false;
};

}  // namespace coworkerd::data
