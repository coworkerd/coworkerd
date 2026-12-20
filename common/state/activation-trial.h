#pragma once

#include "manifest.h"
#include "record-json.h"
#include "tenancy.h"

#include <capnp/message.h>
#include <kj/debug.h>

namespace coworkerd::state {

// The first line identifies the base and target. Keep the manifest in
// its own record so none of its numbers pass through a double or a
// second JSON encoder. It is a proposal, never a publishable revision.
struct ActivationTrial {
  VersionPin target;
  uint32_t timeoutMs;
  bool routed;
  Manifest edit;

  static constexpr size_t HEADER_BYTES = 8192;
  static constexpr const char* MEDIA_TYPE = "application/x-ndjson";

  static std::string encode(const VersionPin& pin, uint32_t timeoutMs, Manifest edit, ManifestLimits limits) {
    auto target = checkedTarget(pin.workerId, pin.contentHash, timeoutMs, edit);
    KJ_REQUIRE(pin == target, "trial pointer changed");
    auto header = "{\"workerId\":" + json::quote(pin.workerId) + ",\"contentHash\":" + json::quote(pin.contentHash) +
        ",\"revision\":" + std::to_string(edit.revision) + ",\"timeoutMs\":" + std::to_string(timeoutMs) + "}";
    KJ_REQUIRE(header.size() < HEADER_BYTES, "trial header too large");
    ++edit.revision;
    return header + "\n" + encodeManifest(edit, limits);
  }

  static ActivationTrial decode(std::string_view bytes, uint64_t readBudget) {
    auto split = bytes.find('\n');
    KJ_REQUIRE(split < HEADER_BYTES && bytes.size() - split - 1 <= readBudget, "invalid trial framing");
    auto proposal = bytes.substr(split + 1);
    KJ_REQUIRE(proposal.find('\n') == proposal.npos, "extra trial record");
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    auto tokens = decodeRecordJson(bytes.substr(0, split), root);
    KJ_REQUIRE(tokens.has_value() && root.getObject().size() == 4, "invalid trial header");
    auto string = [&](const char* name) {
      auto value = json::field(root, name);
      KJ_REQUIRE(value.isString(), "missing trial string");
      auto text = value.getString();
      return std::string(text.begin(), text.size());
    };
    auto number = [&](const char* name) {
      auto value = json::field(root, name);
      KJ_REQUIRE(value.isNumber(), "missing trial number");
      auto exact = exactInteger((*tokens)(value));
      KJ_REQUIRE(exact.has_value(), "invalid trial number");
      return *exact;
    };
    auto worker = string("workerId");
    auto base = number("revision");
    auto timeout = number("timeoutMs");
    KJ_REQUIRE(base && base < MAX_COUNTER && workerFullName(worker), "invalid trial identity");
    auto edit = decodeManifest(proposal, tenantOf(worker), base + 1, readBudget);
    // Never attach the compared manifest bytes to an exception.
    const bool canonical = encodeManifest(edit, {readBudget}) == proposal;
    KJ_REQUIRE(canonical, "noncanonical trial proposal");
    --edit.revision;
    auto target = checkedTarget(worker, string("contentHash"), timeout, edit);
    bool routed = !edit.workers.at(workerNameOf(worker)).routes.empty();
    return {std::move(target), static_cast<uint32_t>(timeout), routed, std::move(edit)};
  }

private:
  static VersionPin checkedTarget(const std::string& worker, const std::string& contentHash,
      uint64_t timeout, const Manifest& edit) {
    KJ_REQUIRE(workerFullName(worker) && tenantOf(worker) == edit.tenantId && edit.status == "active" &&
        !edit.readOnly && edit.revision && edit.revision < MAX_COUNTER, "invalid trial base");
    KJ_REQUIRE(timeout >= 1 && timeout <= 60000, "invalid trial timeout");
    KJ_REQUIRE(contentHash.size() == 64 && contentHash.find_first_not_of("0123456789abcdef") == std::string::npos,
        "invalid trial package hash");
    auto it = edit.workers.find(workerNameOf(worker));
    KJ_REQUIRE(it != edit.workers.end() && it->second.active.has_value(), "missing trial pointer");
    const auto& active = *it->second.active;
    return {worker, active.versionId, contentHash, active.definitionHash};
  }
};

}  // namespace coworkerd::state
