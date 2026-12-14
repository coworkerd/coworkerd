#include "shard-state.h"

#include "json.h"
#include "object-store.h"
#include "state/keys.h"

#include <kj/debug.h>

#include <algorithm>
#include <charconv>
#include <set>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace coworkerd::data {
namespace {

void requireArg(bool condition, const char* message) {
  if (!condition) throw std::invalid_argument(message);
}

void validateNodeId(const std::string& nodeId) {
  (void)state::key(state::RetiredNodeKey{nodeId});
}

void validateShard(const Shard& shard) {
  (void)namespacePrefix(shard.namespaceId);
}

bool validUtf8(std::string_view bytes) {
  size_t i = 0;
  while (i < bytes.size()) {
    unsigned char b0 = static_cast<unsigned char>(bytes[i]);
    if (b0 < 0x80) {
      ++i;
      continue;
    }
    if ((b0 & 0xE0) == 0xC0) {
      if (i + 1 >= bytes.size()) return false;
      unsigned char b1 = static_cast<unsigned char>(bytes[i + 1]);
      if ((b1 & 0xC0) != 0x80) return false;
      uint32_t cp = ((b0 & 0x1Fu) << 6) | (b1 & 0x3Fu);
      if (cp < 0x80) return false;
      i += 2;
    } else if ((b0 & 0xF0) == 0xE0) {
      if (i + 2 >= bytes.size()) return false;
      unsigned char b1 = static_cast<unsigned char>(bytes[i + 1]);
      unsigned char b2 = static_cast<unsigned char>(bytes[i + 2]);
      if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80) return false;
      uint32_t cp = ((b0 & 0x0Fu) << 12) | ((b1 & 0x3Fu) << 6) | (b2 & 0x3Fu);
      if (cp < 0x800 || (cp >= 0xD800 && cp <= 0xDFFF)) return false;
      i += 3;
    } else if ((b0 & 0xF8) == 0xF0) {
      if (i + 3 >= bytes.size()) return false;
      unsigned char b1 = static_cast<unsigned char>(bytes[i + 1]);
      unsigned char b2 = static_cast<unsigned char>(bytes[i + 2]);
      unsigned char b3 = static_cast<unsigned char>(bytes[i + 3]);
      if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) return false;
      uint32_t cp = ((b0 & 0x07u) << 18) | ((b1 & 0x3Fu) << 12) | ((b2 & 0x3Fu) << 6) | (b3 & 0x3Fu);
      if (cp < 0x10000 || cp > 0x10FFFF) return false;
      i += 4;
    } else {
      return false;
    }
  }
  return true;
}

void appendUtf8(std::string& out, uint32_t cp) {
  if (cp <= 0x7F) {
    out.push_back(static_cast<char>(cp));
  } else if (cp <= 0x7FF) {
    out.push_back(static_cast<char>(0xC0 | (cp >> 6)));
    out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  } else if (cp <= 0xFFFF) {
    out.push_back(static_cast<char>(0xE0 | (cp >> 12)));
    out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
    out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  } else {
    out.push_back(static_cast<char>(0xF0 | (cp >> 18)));
    out.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
    out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
    out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  }
}

bool validTextField(std::string_view text) {
  return !text.empty() && text.size() <= MAX_RETIREMENT_TEXT_BYTES &&
      text.find('\0') == std::string_view::npos && validUtf8(text);
}

void validateRetirement(const Retirement& record) {
  validateNodeId(record.nodeId);
  requireArg(validTextField(record.reason), "invalid retirement reason");
  requireArg(validTextField(record.requestedBy), "invalid retirement requester");
}

void validatePreviousTerm(const TermRecord& previous) {
  validateShard(previous.shard);
  requireArg(previous.number > 0, "previous term number must be positive");
  validateNodeId(previous.owner.nodeId);
  if (previous.partners.empty()) {
    requireArg(previous.confirmations == 0, "partnerless term must have zero confirmations");
    return;
  }
  requireArg(previous.confirmations >= 1 && previous.confirmations <= previous.partners.size(),
      "invalid confirmation count for partner term");
  std::set<std::string> seen{previous.owner.nodeId};
  for (const auto& partner : previous.partners) {
    validateNodeId(partner);
    requireArg(seen.insert(partner).second, "duplicate or owner partner id in term record");
  }
}

uint32_t requiredAnswersFor(const TermRecord& previous) {
  if (previous.partners.empty()) return 1;
  return static_cast<uint32_t>(previous.partners.size() - previous.confirmations + 1);
}

std::vector<std::string> expectedHoldersFor(const TermRecord& previous) {
  if (previous.partners.empty()) return {previous.owner.nodeId};
  return previous.partners;
}

void validateWaitingShard(const WaitingShard& wait) {
  validateShard(wait.shard);
  requireArg(wait.lastOpen > 0, "lastOpen term must be positive");
  requireArg(wait.candidate > wait.lastOpen, "candidate term must exceed lastOpen term");
  requireArg(wait.required > 0, "required answers must be positive");
  requireArg(wait.received >= wait.required || !wait.missing.empty(),
      "waiting shard below required answers must list missing partners");
  std::set<std::string> seen;
  for (const auto& id : wait.missing) {
    validateNodeId(id);
    requireArg(seen.insert(id).second, "duplicate missing partner id");
  }
}

bool parseExactUint64(std::string_view digits, uint64_t& out) {
  if (digits.empty()) return false;
  if (digits.size() > 1 && digits.front() == '0') return false;
  for (char c : digits) {
    if (c < '0' || c > '9') return false;
  }
  auto end = digits.data() + digits.size();
  auto parsed = std::from_chars(digits.data(), end, out);
  return parsed.ec == std::errc{} && parsed.ptr == end;
}

class RetirementJsonReader {
public:
  explicit RetirementJsonReader(std::string_view input) : rest(input) {}

  std::optional<Retirement> parse(uint64_t expectedFormat) {
    if (expectedFormat == 0) return std::nullopt;
    if (rest.find('\0') != std::string_view::npos || !validUtf8(rest)) return std::nullopt;

    skipWs();
    if (!consume('{')) return std::nullopt;

    std::set<std::string> topKeys;
    std::optional<uint64_t> format;
    std::optional<std::string> nodeId;
    std::optional<uint64_t> unixMs;
    std::optional<std::string> reason;
    std::optional<std::string> requestedBy;

    skipWs();
    if (!consume('}')) {
      for (;;) {
        skipWs();
        std::string key;
        if (!parseString(key)) return std::nullopt;
        if (!topKeys.insert(key).second) return std::nullopt;
        skipWs();
        if (!consume(':')) return std::nullopt;
        skipWs();

        if (key == "format") {
          uint64_t value = 0;
          if (!parsePositiveUint64Token(value)) return std::nullopt;
          format = value;
        } else if (key == "nodeId") {
          std::string value;
          if (!parseString(value)) return std::nullopt;
          nodeId = std::move(value);
        } else if (key == "unixMs") {
          std::string value;
          uint64_t parsed = 0;
          if (!parseString(value) || !parseExactUint64(value, parsed)) return std::nullopt;
          unixMs = parsed;
        } else if (key == "reason") {
          std::string value;
          if (!parseString(value)) return std::nullopt;
          reason = std::move(value);
        } else if (key == "requestedBy") {
          std::string value;
          if (!parseString(value)) return std::nullopt;
          requestedBy = std::move(value);
        } else {
          if (!skipValue(1)) return std::nullopt;
        }

        skipWs();
        if (consume(',')) continue;
        if (consume('}')) break;
        return std::nullopt;
      }
    }

    skipWs();
    if (!rest.empty()) return std::nullopt;
    if (!format || *format != expectedFormat || !nodeId || !unixMs || !reason || !requestedBy) {
      return std::nullopt;
    }
    Retirement result{std::move(*nodeId), std::move(*reason), std::move(*requestedBy), *unixMs};
    try {
      validateRetirement(result);
    } catch (const std::invalid_argument&) {
      return std::nullopt;
    }
    return result;
  }

private:
  std::string_view rest;

  void skipWs() {
    auto pos = rest.find_first_not_of(" \t\n\r");
    rest.remove_prefix(pos == std::string_view::npos ? rest.size() : pos);
  }

  bool consume(char c) {
    if (rest.empty() || rest.front() != c) return false;
    rest.remove_prefix(1);
    return true;
  }

  bool parseHex4(uint32_t& out) {
    if (rest.size() < 4) return false;
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
      char c = rest[static_cast<size_t>(i)];
      v <<= 4;
      if (c >= '0' && c <= '9') v |= static_cast<uint32_t>(c - '0');
      else if (c >= 'a' && c <= 'f') v |= static_cast<uint32_t>(10 + c - 'a');
      else if (c >= 'A' && c <= 'F') v |= static_cast<uint32_t>(10 + c - 'A');
      else return false;
    }
    rest.remove_prefix(4);
    out = v;
    return true;
  }

  bool parseString(std::string& out) {
    if (!consume('"')) return false;
    out.clear();
    while (!rest.empty()) {
      unsigned char c = static_cast<unsigned char>(rest.front());
      if (c == '"') {
        rest.remove_prefix(1);
        return true;
      }
      if (c < 0x20) return false;
      if (c != '\\') {
        out.push_back(static_cast<char>(c));
        rest.remove_prefix(1);
        continue;
      }
      rest.remove_prefix(1);
      if (rest.empty()) return false;
      char esc = rest.front();
      rest.remove_prefix(1);
      switch (esc) {
        case '"': out.push_back('"'); break;
        case '\\': out.push_back('\\'); break;
        case '/': out.push_back('/'); break;
        case 'b': out.push_back('\b'); break;
        case 'f': out.push_back('\f'); break;
        case 'n': out.push_back('\n'); break;
        case 'r': out.push_back('\r'); break;
        case 't': out.push_back('\t'); break;
        case 'u': {
          uint32_t code = 0;
          if (!parseHex4(code)) return false;
          if (code >= 0xDC00 && code <= 0xDFFF) return false;  // lone low surrogate
          if (code >= 0xD800 && code <= 0xDBFF) {
            if (rest.size() < 2 || rest[0] != '\\' || rest[1] != 'u') return false;
            rest.remove_prefix(2);
            uint32_t low = 0;
            if (!parseHex4(low) || low < 0xDC00 || low > 0xDFFF) return false;
            code = 0x10000 + (((code - 0xD800) << 10) | (low - 0xDC00));
          }
          appendUtf8(out, code);
          break;
        }
        default:
          return false;
      }
    }
    return false;
  }

  bool parsePositiveUint64Token(uint64_t& out) {
    size_t len = 0;
    while (len < rest.size() && rest[len] >= '0' && rest[len] <= '9') ++len;
    if (len == 0) return false;
    if (len < rest.size() && (rest[len] == '.' || rest[len] == 'e' || rest[len] == 'E')) return false;
    auto token = rest.substr(0, len);
    uint64_t parsed = 0;
    if (!parseExactUint64(token, parsed) || parsed == 0) return false;
    rest.remove_prefix(len);
    out = parsed;
    return true;
  }

  bool skipNumber() {
    consume('-');
    if (rest.empty()) return false;
    if (rest.front() == '0') {
      rest.remove_prefix(1);
      if (!rest.empty() && rest.front() >= '0' && rest.front() <= '9') return false;
    } else {
      if (rest.front() < '1' || rest.front() > '9') return false;
      while (!rest.empty() && rest.front() >= '0' && rest.front() <= '9') rest.remove_prefix(1);
    }
    if (consume('.')) {
      if (rest.empty() || rest.front() < '0' || rest.front() > '9') return false;
      while (!rest.empty() && rest.front() >= '0' && rest.front() <= '9') rest.remove_prefix(1);
    }
    if (consume('e') || consume('E')) {
      if (!consume('+')) consume('-');
      if (rest.empty() || rest.front() < '0' || rest.front() > '9') return false;
      while (!rest.empty() && rest.front() >= '0' && rest.front() <= '9') rest.remove_prefix(1);
    }
    return true;
  }

  struct Frame {
    bool isObject;
    std::set<std::string> keys;
  };

  bool skipValue(uint32_t baseDepth) {
    std::vector<Frame> stack;
    std::string scratch;
    for (;;) {
      skipWs();
      if (rest.empty()) return false;
      char c = rest.front();
      if (c == '{' || c == '[') {
        if (baseDepth + stack.size() + 1 > MAX_RETIREMENT_JSON_DEPTH) return false;
        bool isObj = (c == '{');
        rest.remove_prefix(1);
        skipWs();
        if (consume(isObj ? '}' : ']')) {
          // Empty container parsed as a complete value.
        } else {
          stack.push_back(Frame{isObj, {}});
          if (isObj) {
            if (!parseString(scratch)) return false;
            if (!stack.back().keys.insert(scratch).second) return false;
            skipWs();
            if (!consume(':')) return false;
          }
          continue;
        }
      } else if (c == '"') {
        if (!parseString(scratch)) return false;
      } else if (rest.starts_with("true")) {
        rest.remove_prefix(4);
      } else if (rest.starts_with("false")) {
        rest.remove_prefix(5);
      } else if (rest.starts_with("null")) {
        rest.remove_prefix(4);
      } else if (!skipNumber()) {
        return false;
      }

      for (;;) {
        if (stack.empty()) return true;
        skipWs();
        auto& top = stack.back();
        if (consume(top.isObject ? '}' : ']')) {
          stack.pop_back();
          continue;
        }
        if (!consume(',')) return false;
        skipWs();
        if (top.isObject) {
          if (!parseString(scratch)) return false;
          if (!top.keys.insert(scratch).second) return false;
          skipWs();
          if (!consume(':')) return false;
        }
        break;
      }
    }
  }
};

class ObjectStoreRetirementStore final : public RetirementStore {
public:
  ObjectStoreRetirementStore(ObjectStore& store, uint64_t format)
      : store(store), format(format) {
    requireArg(format > 0, "bucket format must be positive");
  }

  kj::Promise<Retirement> createOnce(Retirement request) override {
    validateRetirement(request);
    auto encoded = encodeRetirement(request, format);
    auto key = state::key(state::RetiredNodeKey{request.nodeId});
    auto created = co_await store.createOnce(key, std::move(encoded));
    if (created.created) co_return request;

    auto existing = co_await store.get(key);
    KJ_REQUIRE(existing.status == 200, "retirement record read-back failed", key.c_str(), existing.status);
    auto decoded = decodeRetirement(existing.bytes, format);
    KJ_REQUIRE(decoded.has_value() && decoded->nodeId == request.nodeId,
        "existing retirement record is invalid or mismatched", key.c_str());
    co_return *decoded;
  }

  kj::Promise<bool> retired(std::string nodeId) override {
    auto key = state::key(state::RetiredNodeKey{nodeId});
    co_return co_await store.exists(std::move(key));
  }

  kj::Promise<void> removeMembership(std::string nodeId) override {
    const auto prefix = state::memberPrefix(nodeId);
    std::string continuation;
    ListingProgress progress;
    for (;;) {
      auto page = co_await store.listPage(prefix, 1000, continuation);
      progress.advance(page.nextToken);
      for (const auto& entry : page.objects) {
        KJ_REQUIRE(entry.key.starts_with(prefix),
            "membership listing returned key outside node member prefix",
            prefix.c_str(), entry.key.c_str());
        co_await store.remove(entry.key);
      }
      if (page.nextToken.empty()) co_return;
      continuation = std::move(page.nextToken);
    }
  }

  kj::Promise<void> removeDurableUsage(std::string nodeId) override {
    auto key = state::key(state::DurableUsageKey{nodeId});
    co_await store.remove(std::move(key));
  }

private:
  ObjectStore& store;
  uint64_t format;
};

}  // namespace

bool placedOn(const Object& object, const Shard& shard, uint32_t shardCount) {
  if (shardCount == 0 || shard.number >= shardCount || object.namespaceId != shard.namespaceId) {
    return false;
  }
  try {
    (void)namespacePrefix(object.namespaceId);
    return shardOf(object.objectId, shardCount) == shard.number;
  } catch (const std::invalid_argument&) {
    return false;
  }
}

std::optional<WaitingShard> waiting(const TermRecord& previous, const Takeover& takeover) {
  if (takeover.status != Takeover::WAITING) return std::nullopt;
  validatePreviousTerm(previous);
  requireArg(takeover.lastOpen == previous.number, "takeover lastOpen does not match previous term");
  requireArg(takeover.candidate > previous.number, "takeover candidate term must exceed lastOpen");

  const uint32_t required = requiredAnswersFor(previous);
  requireArg(takeover.required == 0 || takeover.required == required,
      "takeover required answer count disagrees with previous term");

  const auto holders = expectedHoldersFor(previous);
  std::set<std::string_view> waitingSet;
  for (const auto& id : takeover.waitingFor) waitingSet.insert(id);

  std::vector<std::string> missing;
  for (const auto& holder : holders) {
    if (waitingSet.contains(holder)) missing.push_back(holder);
  }

  if (previous.partners.empty()) {
    // Sole holder (§6.3): never waive the sole holder's release on empty or unrelated waitingFor.
    requireArg(takeover.received == 0, "waiting takeover for sole holder cannot already have received an answer");
    if (missing.empty()) missing.push_back(previous.owner.nodeId);
    return WaitingShard{previous.shard, takeover.candidate, previous.number, required, 0, std::move(missing)};
  }

  const uint32_t answered = static_cast<uint32_t>(holders.size() - missing.size());
  requireArg(answered < required, "waiting takeover lacks enough missing partners from previous term");
  requireArg(takeover.received >= answered, "takeover waitingFor omitted missing partners from previous term");
  // Never credit unrelated partner answers above recorded holders who answered.
  return WaitingShard{previous.shard, takeover.candidate, previous.number, required, answered, std::move(missing)};
}

std::string waitingStatus(const WaitingShard& wait) {
  validateWaitingShard(wait);
  std::ostringstream out;
  out << "{\"namespaceId\":" << json::quote(wait.shard.namespaceId)
      << ",\"shard\":" << wait.shard.number
      << ",\"candidateTerm\":\"" << wait.candidate
      << "\",\"lastOpenTerm\":\"" << wait.lastOpen
      << "\",\"requiredAnswers\":" << wait.required
      << ",\"receivedAnswers\":" << wait.received
      << ",\"missingPartners\":[";
  for (size_t i = 0; i < wait.missing.size(); ++i) {
    if (i > 0) out << ',';
    out << json::quote(wait.missing[i]);
  }
  out << "]}";
  return out.str();
}

std::string waitingError(const WaitingShard& wait) {
  validateWaitingShard(wait);
  std::ostringstream reason;
  reason << "shard " << wait.shard.namespaceId << ':' << wait.shard.number
         << " candidate term " << wait.candidate << " (last open term " << wait.lastOpen << ") ";
  if (wait.received < wait.required) {
    reason << "is waiting for " << wait.required << " partner answer(s), received " << wait.received
           << "; missing:";
    for (size_t i = 0; i < wait.missing.size(); ++i) {
      reason << (i == 0 ? " " : ", ") << wait.missing[i];
    }
  } else {
    reason << "has " << wait.received << "/" << wait.required
           << " partner answer(s) and is waiting for OPEN";
  }

  std::ostringstream out;
  out << "{\"error\":\"execution rejected before start\""
      << ",\"code\":" << json::quote(std::string(SHARD_WAITING_ERROR_CODE))
      << ",\"status\":" << SHARD_WAITING_HTTP_STATUS
      << ",\"dispatched\":false"
      << ",\"retryable\":true"
      << ",\"reason\":" << json::quote(reason.str())
      << ",\"namespaceId\":" << json::quote(wait.shard.namespaceId)
      << ",\"shard\":" << wait.shard.number
      << ",\"candidateTerm\":\"" << wait.candidate
      << "\",\"lastOpenTerm\":\"" << wait.lastOpen
      << "\",\"requiredAnswers\":" << wait.required
      << ",\"receivedAnswers\":" << wait.received
      << ",\"missingPartners\":[";
  for (size_t i = 0; i < wait.missing.size(); ++i) {
    if (i > 0) out << ',';
    out << json::quote(wait.missing[i]);
  }
  out << "]}";
  return out.str();
}

std::string encodeRetirement(const Retirement& record, uint64_t format) {
  requireArg(format > 0, "bucket format must be positive");
  validateRetirement(record);
  std::ostringstream out;
  out << "{\"format\":" << format
      << ",\"nodeId\":" << json::quote(record.nodeId)
      << ",\"unixMs\":\"" << record.unixMs
      << "\",\"reason\":" << json::quote(record.reason)
      << ",\"requestedBy\":" << json::quote(record.requestedBy)
      << '}';
  return out.str();
}

std::optional<Retirement> decodeRetirement(std::string_view bytes, uint64_t format) {
  RetirementJsonReader reader(bytes);
  return reader.parse(format);
}

std::unique_ptr<RetirementStore> makeRetirementStore(ObjectStore& store, uint64_t format) {
  return std::make_unique<ObjectStoreRetirementStore>(store, format);
}

kj::Promise<std::optional<Retirement>> readRetirement(
    ObjectStore& store, std::string nodeId, uint64_t format) {
  requireArg(format > 0, "bucket format must be positive");
  auto key = state::key(state::RetiredNodeKey{nodeId});
  auto response = co_await store.get(key);
  if (response.status == 404) co_return std::nullopt;
  KJ_REQUIRE(response.status == 200, "retirement record read failed", key.c_str(), response.status);
  auto decoded = decodeRetirement(response.bytes, format);
  KJ_REQUIRE(decoded.has_value() && decoded->nodeId == nodeId,
      "retirement record is invalid or mismatched", key.c_str());
  co_return decoded;
}

kj::Promise<Retirement> retireNode(RetirementStore& store, Retirement request) {
  validateRetirement(request);
  // Create the immutable retirement record first; never remove membership or
  // durable usage until the record is durably present in the bucket (§12).
  auto recorded = co_await store.createOnce(request);
  validateRetirement(recorded);
  KJ_REQUIRE(recorded.nodeId == request.nodeId,
      "retirement store returned record for a different node id",
      request.nodeId.c_str(), recorded.nodeId.c_str());
  co_await store.removeMembership(recorded.nodeId);
  co_await store.removeDurableUsage(recorded.nodeId);
  co_return recorded;
}

kj::Promise<bool> mayRegister(RetirementStore& store, std::string nodeId) {
  validateNodeId(nodeId);
  co_return !(co_await store.retired(std::move(nodeId)));
}

std::string retirementPrompt(const RetirementPromptOptions& options) {
  validateNodeId(options.nodeId);
  std::ostringstream out;
  out << "Declare node \"" << options.nodeId << "\" permanently lost?\n"
      << "WARNING: Declaring node \"" << options.nodeId << "\" permanently lost can lose "
      << "confirmed writes held only on that node.\n";
  if (options.twoNodeSoleSurvivingOwner) {
    out << "TWO-NODE WARNING: Node \"" << options.nodeId << "\" is the sole surviving owner; "
        << "declaring it permanently lost can lose everything confirmed since its last upload.\n";
  } else {
    out << "Note (two-node cluster): Permanently losing the sole surviving owner after losing its "
        << "partner can lose everything confirmed since its last upload.\n";
  }
  out << "Required before recording permanent loss for \"" << options.nodeId << "\":\n"
      << "  1. Nothing may run or restart under node id \"" << options.nodeId
      << "\" (keep this exclusion in force through any uncertain retry).\n"
      << "  2. All membership leases for node id \"" << options.nodeId
      << "\" must have expired after exclusion took effect.\n"
      << "Confirm both conditions to record permanent loss for \"" << options.nodeId << "\".";
  return out.str();
}

std::string formatRetirementDecision(const Retirement& recorded) {
  validateRetirement(recorded);
  std::ostringstream out;
  out << "Recorded permanent retirement for node \"" << recorded.nodeId
      << "\" at unixMs=" << recorded.unixMs
      << " (requestedBy=" << recorded.requestedBy
      << ", reason=" << recorded.reason << ")";
  return out.str();
}

kj::Promise<Retirement> retireUnreachableNode(RetirementStore& store, NodeExclusion& exclusion,
    Retirement request, OperatorConfirmation confirmation) {
  validateRetirement(request);
  KJ_REQUIRE(confirmation.confirmed(),
      "operator must confirm both exclusion and lease expiry before retiring node",
      request.nodeId.c_str());

  const auto excludedBefore = exclusion.excludedSinceMs(request.nodeId);
  KJ_REQUIRE(excludedBefore.has_value(),
      "refusing retirement without active exclusion preventing node activity or restart",
      request.nodeId.c_str());

  // Always recheck current bucket membership on every attempt; peer silence alone
  // is never sufficient and a stale expiry check must never be reused (§6.4).
  const auto view = co_await exclusion.currentMembership(request.nodeId);
  const auto excludedAfter = exclusion.excludedSinceMs(request.nodeId);
  KJ_REQUIRE(excludedAfter.has_value() && *excludedAfter == *excludedBefore,
      "exclusion did not remain continuously active across membership check",
      request.nodeId.c_str());
  KJ_REQUIRE(view.observedAtMs >= *excludedAfter,
      "membership check predates node exclusion",
      request.nodeId.c_str(), view.observedAtMs, *excludedAfter);

  for (const auto& lease : view.leases) {
    KJ_REQUIRE(lease.epoch > 0 && lease.expiresAtMs > 0,
        "invalid membership lease metadata", request.nodeId.c_str(), lease.epoch, lease.expiresAtMs);
    KJ_REQUIRE(!lease.active(view.observedAtMs),
        "refusing retirement while a membership lease has not expired",
        request.nodeId.c_str(), lease.epoch, lease.expiresAtMs, view.observedAtMs);
  }

  // Keep exclusion active across createOnce and any uncertain reply or retry.
  // Only notify exclusion once retirement is durably present and startup rejects the id.
  const std::string targetNodeId = request.nodeId;
  auto recorded = co_await retireNode(store, std::move(request));
  KJ_REQUIRE(!(co_await mayRegister(store, targetNodeId)),
      "retirement record is not visible to registration checks", targetNodeId.c_str());
  exclusion.noteRetirementDurable(targetNodeId);
  co_return recorded;
}

kj::Promise<Retirement> retireVoluntaryNode(RetirementStore& store, Retirement request,
    const VoluntaryDeparturePreconditions& preconditions) {
  validateRetirement(request);
  KJ_REQUIRE(preconditions.partnerAppendsClosedDurably,
      "voluntary retirement requires durable closure of partner appends first",
      request.nodeId.c_str());
  KJ_REQUIRE(preconditions.admittedAppendsSettled,
      "voluntary retirement requires settling all admitted appends first",
      request.nodeId.c_str());
  KJ_REQUIRE(preconditions.allHeldRecordsUploaded,
      "voluntary retirement requires uploading all held records first",
      request.nodeId.c_str());
  KJ_REQUIRE(preconditions.ownedShardsReleased,
      "voluntary retirement requires releasing owned shards under O13 first",
      request.nodeId.c_str());
  co_return co_await retireNode(store, std::move(request));
}

NodeRegistrationGate::NodeRegistrationGate(std::string nodeId, RetirementStore& store,
    const NodeExclusion* exclusion)
    : id(std::move(nodeId)), store(store), exclusion(exclusion) {
  validateNodeId(id);
}

const std::string& NodeRegistrationGate::nodeId() const { return id; }
bool NodeRegistrationGate::stoppedForGood() const { return permanentlyStopped; }
std::optional<uint64_t> NodeRegistrationGate::activeEpoch() const { return active; }

kj::Promise<bool> NodeRegistrationGate::registerAndActivateEpoch(
    uint64_t epoch, std::function<kj::Promise<void>(uint64_t)> publishEpoch) {
  requireArg(epoch > 0, "membership epoch must be positive");
  requireArg(static_cast<bool>(publishEpoch), "publishEpoch callback is required");

  if (permanentlyStopped) {
    active = std::nullopt;
    co_return false;
  }
  if (active && epoch <= *active) co_return false;
  if (exclusion && exclusion->excludedSinceMs(id).has_value()) {
    active = std::nullopt;
    co_return false;
  }

  if (!(co_await mayRegister(store, id))) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }

  if (permanentlyStopped || (exclusion && exclusion->excludedSinceMs(id).has_value())) {
    active = std::nullopt;
    co_return false;
  }

  co_await publishEpoch(epoch);

  // Check retirement (and exclusion) AFTER registration before using any new epoch (§12).
  if (co_await store.retired(id)) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  if (permanentlyStopped || (exclusion && exclusion->excludedSinceMs(id).has_value())) {
    active = std::nullopt;
    co_return false;
  }
  if (active && epoch <= *active) co_return false;

  active = epoch;
  co_return true;
}

kj::Promise<bool> NodeRegistrationGate::verifyStillActive() {
  if (permanentlyStopped) {
    active = std::nullopt;
    co_return false;
  }
  if (co_await store.retired(id)) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  if (exclusion && exclusion->excludedSinceMs(id).has_value()) {
    active = std::nullopt;
    co_return false;
  }
  co_return active.has_value();
}

kj::Promise<std::vector<Member>> filterActiveMembers(
    RetirementStore& store, std::vector<Member> members) {
  std::map<std::string, bool> retiredCache;
  std::vector<Member> result;
  result.reserve(members.size());
  for (auto& member : members) {
    validateNodeId(member.nodeId);
    auto it = retiredCache.find(member.nodeId);
    bool isRetired = false;
    if (it != retiredCache.end()) {
      isRetired = it->second;
    } else {
      isRetired = co_await store.retired(member.nodeId);
      retiredCache.emplace(member.nodeId, isRetired);
    }
    if (!isRetired) result.push_back(std::move(member));
  }
  co_return result;
}

ShardWaitTracker::ShardWaitTracker(std::string localNodeId)
    : localId(std::move(localNodeId)) {
  if (!localId.empty()) validateNodeId(localId);
}

bool ShardWaitTracker::selfRetired() const { return retiredSelf; }

WaitingShard ShardWaitTracker::Entry::snapshot() const {
  std::vector<std::string> missing;
  for (const auto& holder : holders) {
    if (std::find(answered.begin(), answered.end(), holder) == answered.end()) {
      missing.push_back(holder);
    }
  }
  return WaitingShard{
      previous.shard,
      candidate,
      previous.number,
      required,
      static_cast<uint32_t>(answered.size()),
      std::move(missing),
  };
}

bool ShardWaitTracker::Entry::isHolder(std::string_view nodeId) const {
  return std::find(holders.begin(), holders.end(), nodeId) != holders.end();
}

bool ShardWaitTracker::Entry::countOnce(const std::string& nodeId) {
  if (!isHolder(nodeId)) return false;
  if (std::find(answered.begin(), answered.end(), nodeId) != answered.end()) return false;
  answered.push_back(nodeId);
  return true;
}

std::optional<WaitingShard> ShardWaitTracker::observeTakeover(
    const TermRecord& previous, const Takeover& takeover) {
  validatePreviousTerm(previous);
  const auto& shard = previous.shard;
  if (retiredSelf) {
    pending.erase(shard);
    opened.erase(shard);
    return std::nullopt;
  }

  auto clearedIt = clearedThrough.find(shard);
  if (takeover.candidate > 0 && clearedIt != clearedThrough.end() &&
      takeover.candidate <= clearedIt->second) {
    // Ignore stale takeover results for an already superseded or cleared term.
    return waitingFor(shard);
  }
  auto highIt = highestTerm.find(shard);
  if (takeover.candidate > 0 && highIt != highestTerm.end() && takeover.candidate < highIt->second) {
    // Ignore stale lower-term notifications so they cannot resurrect a cleared wait.
    return waitingFor(shard);
  }
  if (takeover.candidate > 0) {
    highestTerm[shard] = highIt == highestTerm.end()
        ? takeover.candidate
        : std::max(highIt->second, takeover.candidate);
  }

  if (takeover.status == Takeover::WAITING) {
    auto wait = waiting(previous, takeover);
    if (auto openIt = opened.find(shard); openIt != opened.end() && openIt->second >= wait->candidate) {
      return std::nullopt;
    }
    opened.erase(shard);
    if (auto cur = pending.find(shard); cur != pending.end() && cur->second.candidate == wait->candidate &&
        cur->second.previous.number == previous.number) {
      // Preserve monotonic progress for answers already observed on this candidate term.
      for (const auto& holder : cur->second.holders) {
        if (std::find(wait->missing.begin(), wait->missing.end(), holder) == wait->missing.end()) {
          (void)cur->second.countOnce(holder);
        }
      }
      return cur->second.snapshot();
    }
    Entry entry;
    entry.previous = previous;
    entry.candidate = wait->candidate;
    entry.required = wait->required;
    entry.soleHolder = previous.partners.empty();
    entry.holders = expectedHoldersFor(previous);
    for (const auto& holder : entry.holders) {
      if (std::find(wait->missing.begin(), wait->missing.end(), holder) == wait->missing.end()) {
        entry.answered.push_back(holder);
      }
    }
    pending[shard] = std::move(entry);
    return pending[shard].snapshot();
  }

  if (takeover.status == Takeover::OPEN) {
    requireArg(takeover.candidate > previous.number, "opened candidate term must exceed previous term");
    requireArg(takeover.lastOpen == 0 || takeover.lastOpen == previous.number,
        "opened takeover lastOpen does not match previous term");
    pending.erase(shard);
    opened[shard] = takeover.candidate;
    return std::nullopt;
  }

  // SUPERSEDED, INELIGIBLE, or NAMESPACE_GONE clears the wait and closes writes.
  if (auto it = pending.find(shard); it != pending.end()) {
    clearedThrough[shard] = std::max(clearedThrough[shard], it->second.candidate);
  }
  if (takeover.candidate > 0) {
    clearedThrough[shard] = std::max(clearedThrough[shard], takeover.candidate);
  }
  pending.erase(shard);
  opened.erase(shard);
  return std::nullopt;
}

bool ShardWaitTracker::recordPartnerAnswer(const Shard& shard, uint64_t candidateTerm,
    const std::string& partnerNodeId, bool uploadComplete) {
  if (retiredSelf || !uploadComplete) return false;
  auto it = pending.find(shard);
  if (it == pending.end() || it->second.candidate != candidateTerm || it->second.soleHolder) {
    return false;
  }
  return it->second.countOnce(partnerNodeId);
}

bool ShardWaitTracker::recordSoleHolderRelease(const Shard& shard, uint64_t candidateTerm,
    const std::string& holderNodeId) {
  if (retiredSelf) return false;
  auto it = pending.find(shard);
  if (it == pending.end() || it->second.candidate != candidateTerm || !it->second.soleHolder) {
    return false;
  }
  return it->second.countOnce(holderNodeId);
}

void ShardWaitTracker::notePeerTimeoutOrLeaseExpiry(const Shard&, const std::string&) {
  // Intentionally a no-op: peer timeout or membership expiry alone can never
  // waive a required partner answer or declare permanent node loss (§6.3).
}

kj::Promise<bool> ShardWaitTracker::applyVerifiedRetirement(
    RetirementStore& store, std::string nodeId) {
  validateNodeId(nodeId);
  if (!(co_await store.retired(nodeId))) co_return false;

  if (!localId.empty() && nodeId == localId) {
    retiredSelf = true;
    pending.clear();
    opened.clear();
    co_return true;
  }
  if (retiredSelf) co_return true;

  for (auto& [shard, entry] : pending) {
    (void)entry.countOnce(nodeId);
  }
  co_return true;
}

bool ShardWaitTracker::readyToOpen(const Shard& shard, uint64_t candidateTerm) const {
  if (retiredSelf) return false;
  auto it = pending.find(shard);
  return it != pending.end() && it->second.candidate == candidateTerm &&
      it->second.answered.size() >= it->second.required;
}

bool ShardWaitTracker::markOpened(const Shard& shard, uint64_t candidateTerm) {
  if (!readyToOpen(shard, candidateTerm)) return false;
  pending.erase(shard);
  opened[shard] = candidateTerm;
  highestTerm[shard] = std::max(highestTerm[shard], candidateTerm);
  return true;
}

void ShardWaitTracker::markReplaced(const Shard& shard, uint64_t supersedingTerm) {
  if (auto it = pending.find(shard); it != pending.end()) {
    clearedThrough[shard] = std::max(clearedThrough[shard], it->second.candidate);
  }
  if (auto it = opened.find(shard); it != opened.end()) {
    clearedThrough[shard] = std::max(clearedThrough[shard], it->second);
  }
  pending.erase(shard);
  opened.erase(shard);
  if (supersedingTerm > 0) {
    highestTerm[shard] = std::max(highestTerm[shard], supersedingTerm);
    clearedThrough[shard] = std::max(clearedThrough[shard], supersedingTerm);
  }
}

std::optional<WaitingShard> ShardWaitTracker::waitingFor(const Shard& shard) const {
  auto it = pending.find(shard);
  if (it == pending.end()) return std::nullopt;
  return it->second.snapshot();
}

std::vector<WaitingShard> ShardWaitTracker::allWaiting() const {
  std::vector<WaitingShard> result;
  result.reserve(pending.size());
  for (const auto& [shard, entry] : pending) {
    result.push_back(entry.snapshot());
  }
  return result;
}

std::string ShardWaitTracker::statusJson() const {
  std::ostringstream out;
  out << '[';
  bool first = true;
  for (const auto& [shard, entry] : pending) {
    if (!first) out << ',';
    first = false;
    out << waitingStatus(entry.snapshot());
  }
  out << ']';
  return out.str();
}

ShardRequestDecision ShardWaitTracker::checkRequest(const Shard& shard) const {
  if (retiredSelf) return ShardRequestDecision{};
  if (auto it = pending.find(shard); it != pending.end()) {
    auto snap = it->second.snapshot();
    auto err = waitingError(snap);
    return ShardRequestDecision{
        ShardRequestAction::WAIT_ERROR,
        std::move(snap),
        std::move(err),
        SHARD_WAITING_HTTP_STATUS,
        false,
    };
  }
  if (opened.contains(shard)) {
    return ShardRequestDecision{
        ShardRequestAction::SERVE,
        std::nullopt,
        {},
        0,
        true,
    };
  }
  return ShardRequestDecision{};
}

}  // namespace coworkerd::data
