#pragma once

#include "manifest.h"

#include <kj/async.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

// docs/bucket-format.md §§5, 6.1–6.2, 7.1. Only the last claim and its named
// tenant's current manifest can establish ownership. A removed number is
// never listed again. Giving up a name removes just the manifest entry.
namespace coworkerd::state {

struct Claim {
  std::string hostname, tenantId, number;
  uint64_t sequence;
};
std::string freshClaimNumber();
std::string encodeClaim(const Claim&);
std::optional<Claim> decodeClaim(const HostnameKey&, std::string_view);
bool ownsHostname(const Claim& latest, const Manifest& current);

// Shared by readers and by ClaimStore::largest. A missing hint or claim
// is nullopt. Corrupt facts and failed requests reject the promise.
// startAfter applies only to the first page. Continue even past empty pages.
class ClaimDirectory {
public:
  virtual ~ClaimDirectory() = default;
  virtual kj::Promise<std::optional<uint64_t>> hint(std::string hostname) = 0;
  virtual kj::Promise<ObjectListingPage> listPage(std::string prefix, std::string startAfter,
      std::string token) = 0;
  virtual kj::Promise<std::optional<Claim>> readClaim(std::string hostname, uint64_t sequence) = 0;
};
kj::Promise<std::optional<Claim>> largestClaim(ClaimDirectory&, std::string hostname);

enum class ClaimResult { CLAIMED, TAKEN, RELEASED, PENDING };
class ClaimStore {
public:
  virtual ~ClaimStore() = default;
  // Never issue a previous number, even after a restart, withdrawal or
  // lost reply. Use freshClaimNumber() for each draw. A local counter or
  // small pool is insufficient. The module also mixes in an independent
  // draw to protect against a provider that restarts with its old state.
  virtual std::string randomNumber() = 0;
  // Compare the canonical hostname to the configured host. The system
  // tenant id has no role in that comparison.
  virtual bool isDefaultHostname(std::string_view hostname) const = 0;
  virtual void sequenceExhausted() {}
  // List to the end after the hinted claim, including that claim in the
  // maximum. If the hint or its target is missing, list the full directory.
  // Ignore current and all non-sequences. Never probe successive numbers.
  // Immutable claims need no second listing after reading the winner (§5).
  virtual kj::Promise<std::optional<Claim>> largest(std::string hostname) = 0;
  // After a lost reply read exactly k+1 and compare tenant and random number.
  // Absence can race a late create. Keep this attempt on the same sequence.
  virtual kj::Promise<std::optional<Claim>> readClaim(std::string hostname, uint64_t sequence) = 0;
  virtual kj::Promise<std::optional<Manifest>> current(std::string tenantId) = 0;
  // Insert only if absent. Replacement and removal compare the stored
  // hostname, tenant, random number and sequence on every revision retry.
  // A changed pair returns false without touching its successor.
  virtual kj::Promise<bool> listPair(Claim) = 0;
  // One conditional manifest edit of the same tenant and hostname. A
  // different claim won the original slot. Use a fresh number and later
  // sequence. Never implement replacement as removal followed by addition.
  virtual kj::Promise<bool> replacePair(Claim expected, Claim replacement) = 0;
  virtual kj::Promise<bool> removePair(Claim) = 0;
  virtual kj::Promise<bool> createOnce(Claim) = 0;
  // Each call starts a fresh publication, even for the same claim. Write
  // the hint and announce at a new change-list position. The adapter
  // retries an outstanding announcement at its original position (§7.1).
  virtual kj::Promise<void> publishHints(Claim) = 0;
};

// A verified claim may be reused while its pair is still present. Invalidate
// a miss on the post-claim change even if the manifest revision is unchanged.
kj::Promise<std::optional<Claim>> resolveHostname(ClaimStore&, std::string hostname);

// Reject the default hostname. Read largest then its manifest. Adding a
// name the tenant holds repeats publication without changing its pair or
// revision. Otherwise list a fresh pair and create k+1. An existing claim
// with that tenant and number succeeds. A different number is a conflict.
// A lost create removes only its own pair. A successful claim publishes a
// change even if a reader already saw the revision. Repair first reads the
// stored sequence. Retry an absent claim with the original number there.
// On a different claim, check ownership again before replacing or removing
// the pair. Never carry its number to a later slot.
// A historical success does not establish present ownership. Recheck largest
// and its pair. A foreign owner rules out all attempts through its slot.
// Recheck replacements against that boundary. An explicit release still
// removes only its original pair. Never roll back current.
kj::Promise<ClaimResult> addHostname(ClaimStore&, std::string tenantId, std::string hostname);
kj::Promise<ClaimResult> repairHostname(ClaimStore&, std::string tenantId, std::string hostname);
kj::Promise<ClaimResult> releaseHostname(ClaimStore&, Claim);

}  // namespace coworkerd::state
