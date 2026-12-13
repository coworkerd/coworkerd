#include "hostname-claims.h"

#include "json.h"
#include "tenancy.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>

namespace coworkerd::state {
namespace {

bool valid(const Claim& claim) {
  return hostnameValid(claim.hostname) && claim.sequence != 0 && validTenantId(claim.tenantId) &&
      !claim.number.empty() && claim.number.find('\0') == std::string::npos;
}

bool same(const Claim& a, const Claim& b) {
  return a.hostname == b.hostname && a.sequence == b.sequence &&
      a.tenantId == b.tenantId && a.number == b.number;
}

kj::Promise<std::optional<Claim>> readSlot(ClaimStore& store, const Claim& expected) {
  auto record = co_await store.readClaim(expected.hostname, expected.sequence);
  requireStorage(!record || (valid(*record) && record->hostname == expected.hostname &&
      record->sequence == expected.sequence), "invalid hostname claim at requested position");
  co_return record;
}

// Keep the position even when the latest claim has no owner. The next
// writer must advance past it, including after a release.
struct Head {
  std::optional<Claim> last;
  bool owned = false;
};

kj::Promise<Head> inspect(ClaimStore& store, const std::string& hostname) {
  Head head{co_await store.largest(hostname)};
  if (head.last) {
    requireStorage(valid(*head.last) && head.last->hostname == hostname, "invalid latest hostname claim");
    auto manifest = co_await store.current(head.last->tenantId);
    head.owned = manifest && ownsHostname(*head.last, *manifest);
  }
  co_return head;
}

Claim next(ClaimStore& store, const std::string& tenant, const std::string& hostname, const Head& head) {
  auto previous = head.last ? head.last->sequence : 0;
  KJ_REQUIRE(previous != UINT64_MAX, "hostname sequence exhausted");
  Claim claim{hostname, tenant, store.randomNumber(), previous + 1};
  KJ_REQUIRE(valid(claim) && (!head.last || claim.number != head.last->number), "invalid new claim number");
  return claim;
}

kj::Promise<ClaimResult> confirm(ClaimStore& store, const Claim& claim) {
  // Another writer may have finished this attempt, released the hostname
  // and acquired it again before the original response arrived.
  auto owner = co_await resolveHostname(store, claim.hostname);
  if (!owner) co_return ClaimResult::RELEASED;
  if (!same(*owner, claim)) co_return ClaimResult::TAKEN;
  co_await store.publishHints(claim);
  co_return ClaimResult::CLAIMED;
}

kj::Promise<ClaimResult> create(ClaimStore& store, const Claim& claim) {
  bool created = false;
  try {
    created = co_await store.createOnce(claim);
  } catch (const kj::Exception& error) {
    if (!isWriteOutcomeUnknown(error)) throw;
  }
  if (!created) {
    auto record = co_await readSlot(store, claim);
    // An unanswered create can still arrive. Leave the original pair for
    // the next retry, even if the store has no evidence of it yet.
    if (!record) co_return ClaimResult::PENDING;
    if (!same(*record, claim)) {
      co_await releaseHostname(store, claim);
      co_return ClaimResult::TAKEN;
    }
  }
  co_return co_await confirm(store, claim);
}

}  // namespace

std::string encodeClaim(const Claim& claim) {
  KJ_REQUIRE(valid(claim), "invalid hostname claim");
  return "{\"format\":1,\"tenantId\":" + json::quote(claim.tenantId) +
      ",\"number\":" + json::quote(claim.number) + "}";
}

std::optional<Claim> decodeClaim(const HostnameKey& name, std::string_view bytes) {
  if (!name.sequence) return std::nullopt;
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
    if (!root.isObject()) return std::nullopt;
    Claim result{name.hostname, {}, {}, *name.sequence};
    bool format = false;
    for (auto field: root.asReader().getObject()) {
      auto value = field.getValue();
      auto key = field.getName();
      if (key == "format") {
        if (format || !value.isNumber() || value.getNumber() != 1) return std::nullopt;
        format = true;
      } else if (key == "tenantId" || key == "number") {
        auto& part = key == "tenantId" ? result.tenantId : result.number;
        if (!part.empty() || !value.isString() || value.getString().size() == 0) return std::nullopt;
        auto text = value.getString();
        part.assign(text.begin(), text.size());
      }
    }
    if (format && valid(result)) return result;
  } catch (const kj::Exception&) {
    return std::nullopt;
  }
  return std::nullopt;
}

kj::Promise<std::optional<Claim>> largestClaim(ClaimDirectory& directory, std::string hostname) {
  auto prefix = hostnamePrefix(hostname);
  auto hint = co_await directory.hint(hostname);
  std::optional<Claim> base;
  std::string after, token;
  if (hint && *hint > 0) {
    base = co_await directory.readClaim(hostname, *hint);
    if (base) {
      requireStorage(valid(*base) && base->hostname == hostname && base->sequence == *hint,
          "invalid hinted hostname claim");
      after = key(HostnameKey{hostname, *hint});
    }
  }
  uint64_t highest = base ? base->sequence : 0;
  do {
    auto page = co_await directory.listPage(prefix, after, token);
    for (auto& item: page.objects) {
      auto parsed = parseKey(item.key);
      auto name = parsed ? std::get_if<HostnameKey>(&*parsed) : nullptr;
      if (name && name->hostname == hostname && name->sequence)
        highest = std::max(highest, *name->sequence);
    }
    after.clear();
    requireStorage(page.nextToken.empty() || page.nextToken != token, "hostname listing did not advance");
    token = kj::mv(page.nextToken);
  } while (!token.empty());
  if (!highest || (base && highest == base->sequence)) co_return base;
  auto last = co_await directory.readClaim(hostname, highest);
  requireStorage(last && valid(*last) && last->hostname == hostname && last->sequence == highest,
      "missing or invalid listed hostname claim");
  co_return last;
}

bool ownsHostname(const Claim& latest, const Manifest& current) {
  if (current.status != "active" || current.tenantId != latest.tenantId || !valid(latest)) return false;
  auto it = current.hostnames.find(latest.hostname);
  return it != current.hostnames.end() && it->second.number == latest.number &&
      it->second.sequence == latest.sequence;
}

kj::Promise<std::optional<Claim>> resolveHostname(ClaimStore& store, std::string hostname) {
  if (!hostnameValid(hostname) || store.isDefaultHostname(hostname)) co_return std::nullopt;
  auto head = co_await inspect(store, hostname);
  if (!head.owned) co_return std::nullopt;
  co_return kj::mv(head.last);
}

kj::Promise<ClaimResult> addHostname(ClaimStore& store, std::string tenantId, std::string hostname) {
  if (store.isDefaultHostname(hostname)) co_return ClaimResult::TAKEN;
  KJ_REQUIRE(hostnameValid(hostname) && validTenantId(tenantId), "invalid hostname or tenant");
  auto head = co_await inspect(store, hostname);
  if (head.owned) co_return head.last->tenantId == tenantId ? ClaimResult::CLAIMED : ClaimResult::TAKEN;

  auto claim = next(store, tenantId, hostname, head);
  if (co_await store.listPair(claim)) co_return co_await create(store, claim);
  // An earlier request may have reached the manifest but lost its reply.
  // Never overwrite it with the candidate we just drew.
  co_return co_await repairHostname(store, tenantId, hostname);
}

kj::Promise<ClaimResult> releaseHostname(ClaimStore& store, Claim claim) {
  KJ_REQUIRE(valid(claim), "invalid hostname claim");
  while (!(co_await store.removePair(claim))) {
    auto manifest = co_await store.current(claim.tenantId);
    if (!manifest || !ownsHostname(claim, *manifest)) break;
  }
  co_return ClaimResult::RELEASED;
}

kj::Promise<ClaimResult> repairHostname(ClaimStore& store, std::string tenantId, std::string hostname) {
  if (store.isDefaultHostname(hostname)) co_return ClaimResult::TAKEN;
  KJ_REQUIRE(hostnameValid(hostname) && validTenantId(tenantId), "invalid hostname or tenant");
  auto manifest = co_await store.current(tenantId);
  if (!manifest || manifest->status != "active") co_return ClaimResult::RELEASED;
  requireStorage(manifest->tenantId == tenantId, "wrong tenant for hostname repair");
  auto it = manifest->hostnames.find(hostname);
  if (it == manifest->hostnames.end()) co_return ClaimResult::RELEASED;
  Claim pending{hostname, tenantId, it->second.number, it->second.sequence};
  requireStorage(valid(pending), "invalid pending hostname pair");
  auto record = co_await readSlot(store, pending);
  if (!record) co_return co_await create(store, pending);
  if (same(*record, pending)) co_return co_await confirm(store, pending);

  // Only a different immutable fact at the original position permits
  // moving forward. A competing edit may itself have repaired this pair.
  for (;;) {
    auto head = co_await inspect(store, hostname);
    requireStorage(head.last && head.last->sequence >= pending.sequence, "hostname claim disappeared");
    if (head.owned) {
      if (head.last->tenantId != tenantId) co_await releaseHostname(store, pending);
      co_return ClaimResult::TAKEN;
    }
    auto replacement = next(store, tenantId, hostname, head);
    KJ_REQUIRE(replacement.number != pending.number, "reused pending claim number");
    if (co_await store.replacePair(pending, replacement)) co_return co_await create(store, replacement);
    manifest = co_await store.current(tenantId);
    if (!manifest || !ownsHostname(pending, *manifest)) co_return ClaimResult::RELEASED;
  }
}

}  // namespace coworkerd::state
