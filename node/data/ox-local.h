#pragma once

#include "lazy-open.h"
#include <kj/debug.h>

namespace coworkerd::data {

// Test-only local slot. The fixture owns the actual file and publication.
struct ProbeSlot final: LocalDatabase {
  Term term{};
  std::optional<File> intent, answered;
  std::optional<LocalPosition> position;
  bool served = false;
  bool openAndLeased(Term expected) const override { return expected == term; }
  std::optional<File> sentCut(Term expected) const override {
    KJ_REQUIRE(expected == term);
    return intent;
  }
  void rememberCut(File file) override {
    KJ_REQUIRE(!intent || *intent == file);
    intent = file;
  }
  void acknowledgeCut(File file) override {
    KJ_REQUIRE(intent == file);
    answered = file;
  }
  std::optional<File> answeredCut() const override { return answered; }
  std::optional<LocalCheckpoint> checkpointed;
  std::optional<LocalCheckpoint> recorded() override { return checkpointed; }
  std::function<kj::Promise<std::optional<PinnedImage>>(LocalPosition)> reopen = {};
  kj::Promise<std::optional<PinnedImage>> truncateAndVerify(LocalPosition point) override {
    if (reopen) return reopen(point);
    return std::optional<PinnedImage>{};
  }
  void reset() override { KJ_FAIL_REQUIRE("worker stages the private image"); }
  void stagePage(uint32_t, std::string_view) override { KJ_FAIL_REQUIRE("worker stages pages"); }
  void finishFile(uint32_t, uint32_t) override { KJ_FAIL_REQUIRE("worker finishes files"); }
  kj::Promise<void> checkpoint() override { KJ_FAIL_REQUIRE("worker checkpoints"); }
  void save(LocalCheckpoint value, ltx::Sidecar sums) override {
    KJ_REQUIRE(value.position.through == 0 ? !value.endpoint && sums.checksums.empty() :
        value.endpoint && value.endpoint->pageSize == sums.pageSize &&
        value.endpoint->pageCount == sums.checksums.size() &&
        value.endpoint->checksum == value.position.checksum &&
        ltx::databaseChecksum(sums.pageSize, sums.checksums) == value.position.checksum);
    position = value.position;
    if (position->through) checkpointed = std::move(value);
    else checkpointed.reset();
  }
  void evict() override {
    checkpointed.reset();
    position.reset();
    served = false;
  }
  void save(LocalPosition value) { position = value; }
  void serve() override {
    KJ_REQUIRE(position.has_value() && position->term <= term && answered && !served);
    KJ_REQUIRE(position->through ? position->term.number != 0 : position->term == Term{});
    served = true;
  }
};

struct FinishProbe {
  enum Fault { NONE, CHANGED, UNKNOWN };
  Fault fault = NONE;
  std::function<kj::Promise<void>()> beforeMarker;
};

}  // namespace coworkerd::data
