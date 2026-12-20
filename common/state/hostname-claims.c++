#include "hostname-claims.h"

#include "json.h"
#include "tenancy.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <kj/encoding.h>
#include <openssl/rand.h>

#include <algorithm>
#include <charconv>
#include <vector>

namespace coworkerd::state {
namespace {

bool utf8(std::string_view bytes) {
  return !kj::encodeUtf16(kj::arrayPtr(bytes.data(), bytes.size())).hadErrors;
}

// The only numeric field we consume is the version. Compare the decimal
// literal to one before JsonValue rounds it to binary64. The mantissa must
// have just one nonzero digit and the exponent must move it to the units place.
bool exactlyTwo(std::string_view token) {
  auto e = token.find_first_of("eE");
  auto mantissa = token.substr(0, e);
  auto dot = mantissa.find('.');
  auto whole = mantissa.substr(0, dot);
  if (whole.empty() || (whole.size() > 1 && whole.front() == '0')) return false;
  std::string digits(whole);
  if (dot != mantissa.npos) {
    if (dot + 1 == mantissa.size()) return false;
    digits += mantissa.substr(dot + 1);
  }
  auto one = digits.find_first_not_of('0');
  if (one == digits.npos || digits[one] != '2' || digits.find_first_not_of('0', one + 1) != digits.npos)
    return false;
  auto shift = static_cast<int64_t>(one + 1) - static_cast<int64_t>(whole.size());
  if (e == token.npos) return shift == 0;
  auto exponent = token.substr(e + 1);
  if (exponent.starts_with('+')) {
    exponent.remove_prefix(1);
    if (exponent.starts_with('-')) return false;
  }
  int64_t value;
  auto end = exponent.data() + exponent.size();
  auto [last, error] = std::from_chars(exponent.data(), end, value);
  return error == std::errc{} && last == end && value == shift;
}

// Keep the pinned JSON decoder for structure, field names and ordinary
// escapes. It decodes UTF-16 escapes one unit at a time, so join surrogate
// pairs first. Skip both bytes of a quoted backslash.
std::string claimJson(std::string_view bytes, std::vector<std::string_view>& numbers) {
  KJ_REQUIRE(utf8(bytes) && bytes.find('\0') == bytes.npos, "invalid claim JSON");
  auto unit = [](std::string_view input) {
    KJ_REQUIRE(input.starts_with("\\u") && input.size() >= 6, "incomplete Unicode escape");
    uint16_t value;
    auto end = input.data() + 6;
    auto [last, error] = std::from_chars(input.data() + 2, end, value, 16);
    KJ_REQUIRE(error == std::errc{} && last == end, "invalid Unicode escape");
    return static_cast<char16_t>(value);
  };
  std::string out;
  bool quoted = false;
  size_t depth = 0;
  while (!bytes.empty()) {
    char c = bytes.front();
    if (quoted) {
      KJ_REQUIRE(static_cast<unsigned char>(c) >= 0x20, "control character in claim string");
      if (c == '\\') {
        if (bytes.starts_with("\\u")) {
          auto high = unit(bytes);
          if (high >= 0xd800 && high <= 0xdfff) {
            auto low = unit(bytes.substr(6));
            KJ_REQUIRE(high <= 0xdbff && low >= 0xdc00 && low <= 0xdfff, "invalid surrogate pair");
            char16_t pair[] = {high, low};
            auto scalar = kj::decodeUtf16(kj::arrayPtr(pair, 2));
            out.append(scalar.begin(), scalar.size());
            bytes.remove_prefix(12);
            continue;
          }
        }
        KJ_REQUIRE(bytes.size() >= 2, "incomplete escape");
        out += bytes.substr(0, 2);
        bytes.remove_prefix(2);
        continue;
      }
    } else if (c == '{' || c == '[') {
      ++depth;
    } else if (c == '}' || c == ']') {
      KJ_REQUIRE(depth, "unbalanced claim JSON");
      --depth;
    } else if (depth == 1 && (c == '-' || (c >= '0' && c <= '9'))) {
      // Preserve the top-level numeric tokens in the decoder's field
      // order. An escaped field name can also spell "format".
      auto n = std::min(bytes.size(), bytes.find_first_not_of("-+0123456789.eE"));
      numbers.push_back(bytes.substr(0, n));
      out += numbers.back();
      bytes.remove_prefix(n);
      continue;
    }
    if (c == '"') quoted = !quoted;
    out += c;
    bytes.remove_prefix(1);
  }
  return out;
}

bool valid(const Claim& claim) {
  return hostnameValid(claim.hostname) && claim.sequence != 0 && claim.sequence <= MAX_COUNTER && validTenantId(claim.tenantId) &&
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

kj::Promise<std::optional<Claim>> listedPair(ClaimStore& store, const std::string& tenantId,
    const std::string& hostname) {
  auto manifest = co_await store.current(tenantId);
  if (!manifest || manifest->status != "active") co_return std::nullopt;
  requireStorage(manifest->tenantId == tenantId, "wrong tenant for hostname repair");
  auto it = manifest->hostnames.find(hostname);
  if (it == manifest->hostnames.end()) co_return std::nullopt;
  Claim pending{hostname, tenantId, it->second.number, it->second.sequence};
  requireStorage(valid(pending), "invalid pending hostname pair");
  co_return pending;
}

// An observed foreign owner proves all positions through its own are
// occupied. On each revision conflict a helper may have installed a new
// pair that has already lost as well. Never remove a later attempt.
kj::Promise<ClaimResult> rejectThrough(ClaimStore& store, const std::string& tenantId,
    const std::string& hostname, uint64_t winner) {
  for (;;) {
    auto pending = co_await listedPair(store, tenantId, hostname);
    if (!pending || pending->sequence > winner) break;
    if (co_await store.removePair(*pending)) break;
  }
  co_return ClaimResult::TAKEN;
}

Claim next(ClaimStore& store, const std::string& tenant, const std::string& hostname, const Head& head) {
  auto previous = head.last ? head.last->sequence : 0;
  if (previous >= MAX_COUNTER) {
    store.sequenceExhausted();
    KJ_FAIL_REQUIRE("hostname sequence exhausted");
  }
  // A withdrawn attempt may never reach the bucket. No history lookup
  // can detect a replay of its number by a restarted provider.
  auto number = objectSha256(freshClaimNumber() + store.randomNumber());
  Claim claim{hostname, tenant, kj::mv(number), previous + 1};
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

std::string freshClaimNumber() {
  unsigned char bytes[32];
  KJ_REQUIRE(RAND_bytes(bytes, sizeof(bytes)) == 1, "cannot draw hostname claim number");
  return kj::encodeHex(kj::arrayPtr(bytes, sizeof(bytes))).cStr();
}

std::string encodeClaim(const Claim& claim) {
  KJ_REQUIRE(valid(claim) && utf8(claim.number), "invalid hostname claim");
  return "{\"format\":2,\"tenantId\":" + json::quote(claim.tenantId) +
      ",\"number\":" + json::quote(claim.number) + "}";
}

std::optional<Claim> decodeClaim(const HostnameKey& name, std::string_view bytes) {
  if (!name.sequence) return std::nullopt;
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    std::vector<std::string_view> numbers;
    auto input = claimJson(bytes, numbers);
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(input.data(), input.size()), root);
    auto token = numbers.begin();
    if (!root.isObject()) return std::nullopt;
    Claim result{name.hostname, {}, {}, *name.sequence};
    bool format = false;
    for (auto field: root.asReader().getObject()) {
      auto value = field.getValue();
      auto key = field.getName();
      std::string_view literal;
      if (value.isNumber()) {
        if (token == numbers.end()) return std::nullopt;
        literal = *token++;
      }
      if (key == "format") {
        if (format || !exactlyTwo(literal)) return std::nullopt;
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
  ListingProgress progress;
  do {
    auto page = co_await directory.listPage(prefix, after, token);
    progress.advance(page.nextToken);
    for (auto& item: page.objects) {
      auto parsed = parseKey(item.key);
      auto name = parsed ? std::get_if<HostnameKey>(&*parsed) : nullptr;
      if (name && name->hostname == hostname && name->sequence)
        highest = std::max(highest, *name->sequence);
    }
    after.clear();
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
  if (head.owned) {
    if (head.last->tenantId == tenantId) {
      // A restart cannot tell whether the post-claim change was sent.
      // Repeat the hints without writing a revision or another claim.
      co_await store.publishHints(*head.last);
      co_return ClaimResult::CLAIMED;
    }
    co_return co_await rejectThrough(store, tenantId, hostname, head.last->sequence);
  }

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
  auto listed = co_await listedPair(store, tenantId, hostname);
  if (!listed) co_return ClaimResult::RELEASED;
  auto& pending = *listed;
  auto record = co_await readSlot(store, pending);
  if (!record) co_return co_await create(store, pending);
  if (same(*record, pending)) co_return co_await confirm(store, pending);

  // Only a different immutable fact at the original position permits
  // moving forward. A competing edit may itself have repaired this pair.
  for (;;) {
    auto head = co_await inspect(store, hostname);
    requireStorage(head.last && head.last->sequence >= pending.sequence, "hostname claim disappeared");
    if (head.owned) {
      if (head.last->tenantId == tenantId) co_return ClaimResult::TAKEN;
      co_return co_await rejectThrough(store, tenantId, hostname, head.last->sequence);
    }
    auto replacement = next(store, tenantId, hostname, head);
    KJ_REQUIRE(replacement.number != pending.number, "reused pending claim number");
    if (co_await store.replacePair(pending, replacement)) co_return co_await create(store, replacement);
    auto manifest = co_await store.current(tenantId);
    if (!manifest || !ownsHostname(pending, *manifest)) co_return ClaimResult::RELEASED;
  }
}

}  // namespace coworkerd::state
