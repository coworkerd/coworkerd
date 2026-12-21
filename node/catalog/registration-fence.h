#pragma once

#include "epoch-publisher.h"

#include <kj/io.h>

#include <filesystem>

namespace coworkerd::catalog {

// Construct on CONTROL after NodeBucket binds the directory. The launcher
// owns exclusion of other producers, setup and feature registration for
// this node. A directory lock alone cannot establish that exclusion.
// Pass owns() to both nodeAdmission and usage. Keep this instance and
// the grant alive until their last operation has finished or been cancelled.
class RegistrationFence final: public RegistrationWindow<ObjectStore> {
public:
  RegistrationFence(const std::filesystem::path& directory, state::Bucket expected,
      state::MemberFeatures local, std::string instance, std::function<bool()> exclusive);
  ~RegistrationFence() override;
  KJ_DISALLOW_COPY_AND_MOVE(RegistrationFence);

  bool owns() const;
  bool settledForExit() const { return owns() && !outstanding; }
  // Share this open file description with the departure store. Close the
  // duplicate normally: unlocking it would release the registration lock.
  kj::AutoCloseFd duplicateDirectory() const;
  std::optional<std::string> prepare(const ObjectStore&, int directory,
      const state::Bucket&, const state::MemberFeatures&, const MemberRecord&,
      std::span<const state::NodeRegistration>) override;
  bool heldFor(const ObjectStore&, const state::Bucket&, const state::MemberFeatures&,
      const state::NodeRegistration&) const override;
  bool begin() override;
  void settled() override;

private:
  struct Files;
  std::unique_ptr<Files> files;
  const state::Bucket expected;
  const state::MemberFeatures local;
  const std::string instance;
  std::function<bool()> exclusive;
  mutable bool lost = false;
  const ObjectStore* objects = nullptr;
  std::optional<state::NodeRegistration> candidate;
  std::string bytes;
  bool outstanding = false, begun = false;
};

}  // namespace coworkerd::catalog
