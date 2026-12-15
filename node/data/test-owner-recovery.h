#pragma once

#include "owner-log.h"

#include <kj/debug.h>

namespace coworkerd::data::probe {

// A local miss must never be enough to invoke invalidation. This fixture
// has no proof of a permanently lost predecessor or a conflicting facet.
struct UnknownSuffix final: SuffixRecovery {
  unsigned fences = 0, probes = 0;
  kj::Promise<void> fence(UnpublishedSuffix) override {
    ++fences;
    return kj::READY_NOW;
  }
  kj::Promise<SuffixProof> prove(UnpublishedSuffix) override {
    ++probes;
    return SuffixProof::UNKNOWN;
  }
  kj::Promise<PrefixEvidence> retainedPrefix(UnpublishedSuffix) override { KJ_UNREACHABLE; }
  kj::Promise<void> invalidate(UnpublishedSuffix) override { KJ_UNREACHABLE; }
  kj::Promise<bool> verifyPrefix(UnpublishedSuffix) override { KJ_UNREACHABLE; }
};

}  // namespace coworkerd::data::probe
