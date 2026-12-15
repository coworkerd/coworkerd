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
  bool continuousSinceCut() const override { return answered.has_value(); }
  std::optional<LocalPosition> recorded() override {
    if (!position || !position->through) return {};
    return position;
  }
  bool truncateAndVerify(LocalPosition) override { return false; }
  void reset() override { KJ_FAIL_REQUIRE("unexpected prior image"); }
  kj::Promise<Verification> apply(FileKey, const ltx::Codec&) override {
    KJ_FAIL_REQUIRE("the staged worker owns certificate and page verification");
  }
  void save(LocalPosition value) override { position = value; }
  void serve() override {
    KJ_REQUIRE(position.has_value() && position->term <= term && answered && !served);
    KJ_REQUIRE(position->through ? position->term.number != 0 : position->term == Term{});
    served = true;
  }
};

}  // namespace coworkerd::data
