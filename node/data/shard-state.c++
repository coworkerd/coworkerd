#include "shard-state.h"

#include "json.h"
#include "object-store.h"
#include "state/keys.h"

#include <kj/debug.h>

#include <algorithm>
#include <charconv>
#include <deque>
#include <exception>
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

uint32_t requiredAnswersFor(const TermRecord& previous, size_t remaining) {
  if (previous.partners.empty()) return 1;
  return answersNeeded({static_cast<uint32_t>(previous.partners.size()), previous.confirmations},
      static_cast<uint32_t>(previous.partners.size() - remaining));
}

std::vector<std::string> expectedHoldersFor(const TermRecord& previous) {
  if (previous.partners.empty()) return {previous.owner.nodeId};
  return previous.partners;
}

void validateWaitingShard(const WaitingShard& wait) {
  validateShard(wait.shard);
  requireArg(wait.lastOpen > 0, "lastOpen term must be positive");
  requireArg(wait.candidate > wait.lastOpen, "candidate term must exceed lastOpen term");
  requireArg(wait.required > 0 || (wait.received == 0 && wait.missing.empty()),
      "zero required answers must have no remaining partners");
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

// Confirm that a 404 answer actually means the key is absent in an existing
// bucket (and not 404 NoSuchBucket or another store failure). All store errors
// carry STORAGE_FAILURE_DETAIL via requireStorage (common/object-store.h:102-110).
kj::Promise<void> confirmKeyAbsent(
    ObjectStore& store, const std::string& key, const ObjectResponse& response) {
  auto code = objectErrorCode(response.bytes);
  if (code == "NoSuchKey") co_return;
  requireStorage(code.empty(),
      "object store returned non-NoSuchKey 404 error (" + code + ") for " + key);
  // Bare 404 or non-S3 error body (e.g. proxy 404 or malformed nested XML):
  // confirm absence via an exact-prefix listing (common/object-store.c++:1040-1046).
  auto page = co_await store.listPage(key, 1);
  const bool absent = page.objects.empty() ? page.nextToken.empty() : page.objects.front().key != key;
  requireStorage(absent, "object appeared while confirming 404 absence for " + key);
}

kj::Promise<void> removeConfirmed(ObjectStore& store, std::string key) {
  auto response = co_await store.remove(key);
  if (response.status == 404) {
    co_await confirmKeyAbsent(store, key, response);
    co_return;
  }
  requireStorage(response.status == 200 || response.status == 204,
      "object DELETE failed with HTTP " + std::to_string(response.status) + " for " + key);
  auto errCode = objectErrorCode(response.bytes);
  requireStorage(errCode.empty(),
      "object DELETE returned S3 error (" + errCode + ") for " + key);
}

class RetirementJsonReader {
public:
  explicit RetirementJsonReader(std::string_view input) : rest(input) {}

  std::optional<Retirement> parse(uint64_t expectedFormat) {
    if (rest.find('\0') != std::string_view::npos || !validUtf8(rest)) return std::nullopt;

    skipWs();
    if (!consume('{')) return std::nullopt;

    std::set<std::string> knownKeys;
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
        skipWs();
        if (!consume(':')) return std::nullopt;
        skipWs();

        if (key == "format") {
          if (!knownKeys.insert(key).second) return std::nullopt;
          uint64_t value = 0;
          if (!parseUint64Token(value)) return std::nullopt;
          format = value;
        } else if (key == "nodeId") {
          if (!knownKeys.insert(key).second) return std::nullopt;
          std::string value;
          if (!parseString(value)) return std::nullopt;
          nodeId = std::move(value);
        } else if (key == "unixMs") {
          if (!knownKeys.insert(key).second) return std::nullopt;
          std::string value;
          uint64_t parsed = 0;
          if (!parseString(value) || !parseExactUint64(value, parsed)) return std::nullopt;
          unixMs = parsed;
        } else if (key == "reason") {
          if (!knownKeys.insert(key).second) return std::nullopt;
          std::string value;
          if (!parseString(value)) return std::nullopt;
          reason = std::move(value);
        } else if (key == "requestedBy") {
          if (!knownKeys.insert(key).second) return std::nullopt;
          std::string value;
          if (!parseString(value)) return std::nullopt;
          requestedBy = std::move(value);
        } else {
          // Unknown fields are ignored, even when repeated (bucket-format.md §5).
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

  bool parseUint64Token(uint64_t& out) {
    size_t len = 0;
    while (len < rest.size() && rest[len] >= '0' && rest[len] <= '9') ++len;
    if (len == 0) return false;
    if (len < rest.size() && (rest[len] == '.' || rest[len] == 'e' || rest[len] == 'E')) return false;
    auto token = rest.substr(0, len);
    uint64_t parsed = 0;
    if (!parseExactUint64(token, parsed)) return false;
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

  bool skipValue(uint32_t baseDepth) {
    std::vector<bool> stack;  // true = object, false = array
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
          stack.push_back(isObj);
          if (isObj) {
            if (!parseString(scratch)) return false;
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
        bool isObj = stack.back();
        if (consume(isObj ? '}' : ']')) {
          stack.pop_back();
          continue;
        }
        if (!consume(',')) return false;
        skipWs();
        if (isObj) {
          if (!parseString(scratch)) return false;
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
      : store(store), format(format) {}

  kj::Promise<bool> retired(std::string nodeId) override {
    // Read and validate the full record (format and nodeId) and confirm 404
    // absence, rejecting 404 NoSuchBucket and mismatched/corrupt records (§12).
    auto record = co_await readRetirement(store, std::move(nodeId), format);
    co_return record.has_value();
  }

protected:
  kj::Promise<Retirement> createOnce(const WriteToken&, Retirement request) override {
    validateRetirement(request);
    auto encoded = encodeRetirement(request, format);
    auto key = state::key(state::RetiredNodeKey{request.nodeId});
    auto created = co_await store.createOnce(key, std::move(encoded));
    if (created.created) co_return request;

    auto existing = co_await readRetirement(store, request.nodeId, format);
    requireStorage(existing.has_value(),
        "retirement record absent after create conflict for " + key);
    co_return *existing;
  }

  kj::Promise<void> removeMembership(const WriteToken&, std::string nodeId) override {
    const auto prefix = state::memberPrefix(nodeId);
    std::string continuation;
    ListingProgress progress;
    for (;;) {
      auto page = co_await store.listPage(prefix, MEMBERSHIP_CLEANUP_PAGE_SIZE, continuation);
      progress.advance(page.nextToken);
      for (const auto& entry : page.objects) {
        requireStorage(entry.key.starts_with(prefix),
            "membership listing returned key outside node member prefix " + prefix);
        // Remove only recognized membership records for this node; leave probes
        // and unknown extension names untouched (bucket-format.md §§4, 12).
        auto parsed = state::parseKey(entry.key);
        if (!parsed || !std::holds_alternative<state::MemberKey>(*parsed)) continue;
        if (std::get<state::MemberKey>(*parsed).nodeId != nodeId) continue;
        co_await removeConfirmed(store, entry.key);
      }
      if (page.nextToken.empty()) co_return;
      continuation = std::move(page.nextToken);
    }
  }

  kj::Promise<void> removeDurableUsage(const WriteToken&, std::string nodeId) override {
    auto key = state::key(state::DurableUsageKey{nodeId});
    co_await removeConfirmed(store, std::move(key));
  }

private:
  ObjectStore& store;
  uint64_t format;
};

}  // namespace

kj::Promise<Retirement> RetirementStore::WriteToken::persistAndCleanup(
    RetirementStore& store, Retirement request) {
  validateRetirement(request);
  const WriteToken token;
  // Create the immutable retirement record first; never remove membership or
  // durable usage until the record is durably present in the bucket (§12).
  auto recorded = co_await store.createOnce(token, request);
  validateRetirement(recorded);
  requireStorage(recorded.nodeId == request.nodeId,
      "retirement store returned record for a different node id: expected " +
          request.nodeId + ", got " + recorded.nodeId);
  co_await store.removeMembership(token, recorded.nodeId);
  co_await store.removeDurableUsage(token, recorded.nodeId);
  co_return recorded;
}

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

  auto holders = expectedHoldersFor(previous);
  auto removed = std::erase_if(holders, [&](const auto& id) { return takeover.retiredPartners.contains(id); });
  requireArg(removed == takeover.retiredPartners.size() && removed <= previous.partners.size(),
      "retired partner not in previous term");
  const uint32_t required = requiredAnswersFor(previous, holders.size());
  requireArg(takeover.required == 0 || takeover.required == required,
      "takeover required answer count disagrees with previous term");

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
  // A retirement during the last read can satisfy the threshold while
  // OPEN is still absent. In that case require an exact live view.
  requireArg(answered < required || (takeover.received == answered && missing.size() == waitingSet.size()),
      "waiting at quorum requires exact missing partners");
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
  auto key = state::key(state::RetiredNodeKey{nodeId});
  auto response = co_await store.get(key);
  if (response.status == 404) {
    co_await confirmKeyAbsent(store, key, response);
    co_return std::nullopt;
  }
  requireStorage(response.status == 200,
      "retirement record read failed with HTTP " + std::to_string(response.status) + " for " + key);
  auto decoded = decodeRetirement(response.bytes, format);
  requireStorage(decoded.has_value() && decoded->nodeId == nodeId,
      "retirement record is invalid or mismatched for " + key);
  co_return decoded;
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

struct VoluntaryDepartureController::State {
  class AsyncMutex {
  public:
    struct Guard {
      AsyncMutex* mutex = nullptr;
      Guard() = default;
      explicit Guard(AsyncMutex* m) : mutex(m) {}
      Guard(Guard&& other) noexcept : mutex(other.mutex) { other.mutex = nullptr; }
      Guard& operator=(Guard&& other) noexcept {
        if (this != &other) {
          release();
          mutex = other.mutex;
          other.mutex = nullptr;
        }
        return *this;
      }
      Guard(const Guard&) = delete;
      Guard& operator=(const Guard&) = delete;
      ~Guard() { release(); }
      void release() {
        if (mutex) {
          auto* m = mutex;
          mutex = nullptr;
          m->unlock();
        }
      }
    };

    ~AsyncMutex() noexcept {
      try { waiters.clear(); } catch (...) {}
    }

    kj::Promise<Guard> lock() {
      while (locked) {
        auto paf = kj::newPromiseAndFulfiller<void>();
        waiters.push_back(kj::mv(paf.fulfiller));
        co_await kj::mv(paf.promise);
      }
      locked = true;
      co_return Guard(this);
    }

  private:
    bool locked = false;
    std::deque<kj::Own<kj::PromiseFulfiller<void>>> waiters;

    void unlock() {
      locked = false;
      while (!waiters.empty()) {
        auto next = kj::mv(waiters.front());
        waiters.pop_front();
        if (next->isWaiting()) {
          next->fulfill();
          return;
        }
      }
    }
  };

  std::string id;
  VoluntaryDepartureStore& localStore;
  std::shared_ptr<VoluntaryDepartureStore::Coordination> coord;
  AsyncMutex mutex;
  bool loaded = false;
  bool admissionClosedLocally = false;
  VoluntaryDepartureState current;

  State(std::string nodeId, VoluntaryDepartureStore& store,
      std::shared_ptr<VoluntaryDepartureStore::Coordination> coordination)
      : id(std::move(nodeId)), localStore(store), coord(std::move(coordination)) {}
};

struct VoluntaryDepartureStore::Coordination {
  struct NodeSlot {
    size_t activeDispatchFences = 0;
    size_t pendingMutationCallbacks = 0;
    uint64_t failedMutationCallbackCount = 0;
    std::deque<kj::Own<kj::PromiseFulfiller<void>>> mutationDrainedWaiters;
    std::vector<std::weak_ptr<VoluntaryDepartureController::State>> controllers;

    ~NodeSlot() noexcept {
      try { mutationDrainedWaiters.clear(); } catch (...) {}
    }

    void notifyMutationDrained() {
      auto waiters = std::move(mutationDrainedWaiters);
      mutationDrainedWaiters.clear();
      for (auto& w : waiters) {
        if (w->isWaiting()) w->fulfill();
      }
    }
  };

  std::map<std::string, NodeSlot> nodes;

  bool isFenced(const std::string& nodeId) const {
    auto it = nodes.find(nodeId);
    return it != nodes.end() && it->second.activeDispatchFences > 0;
  }

  void pruneIfIdle(const std::string& nodeId) {
    auto it = nodes.find(nodeId);
    if (it == nodes.end()) return;
    auto& slot = it->second;
    slot.controllers.erase(std::remove_if(slot.controllers.begin(), slot.controllers.end(),
        [](const std::weak_ptr<VoluntaryDepartureController::State>& wp) { return wp.expired(); }),
        slot.controllers.end());
    if (slot.controllers.empty() && slot.activeDispatchFences == 0 &&
        slot.pendingMutationCallbacks == 0 && slot.mutationDrainedWaiters.empty()) {
      nodes.erase(it);
    }
  }

  std::vector<std::shared_ptr<VoluntaryDepartureController::State>> liveControllers(
      const std::string& nodeId) {
    std::vector<std::shared_ptr<VoluntaryDepartureController::State>> live;
    auto it = nodes.find(nodeId);
    if (it == nodes.end()) return live;
    auto& vec = it->second.controllers;
    std::vector<std::weak_ptr<VoluntaryDepartureController::State>> kept;
    kept.reserve(vec.size());
    for (auto& wp : vec) {
      if (auto sp = wp.lock()) {
        kept.push_back(wp);
        live.push_back(std::move(sp));
      }
    }
    vec = std::move(kept);
    // Deterministic pointer order prevents deadlock when locking multiple controllers.
    std::sort(live.begin(), live.end(),
        [](const auto& a, const auto& b) { return a.get() < b.get(); });
    live.erase(std::unique(live.begin(), live.end(),
        [](const auto& a, const auto& b) { return a.get() == b.get(); }), live.end());
    return live;
  }

  struct PendingMutationGuard {
    std::shared_ptr<Coordination> coord;
    std::string nodeId;
    bool active = false;
    bool completed = false;

    PendingMutationGuard(std::shared_ptr<Coordination> c, std::string id, bool enabled)
        : coord(std::move(c)), nodeId(std::move(id)), active(enabled) {
      if (active) {
        ++coord->nodes[nodeId].pendingMutationCallbacks;
      }
    }
    PendingMutationGuard(const PendingMutationGuard&) = delete;
    PendingMutationGuard& operator=(const PendingMutationGuard&) = delete;

    void markCompleted() { completed = true; }

    ~PendingMutationGuard() {
      if (!active) return;
      auto it = coord->nodes.find(nodeId);
      if (it == coord->nodes.end()) return;
      auto& slot = it->second;
      if (!completed) ++slot.failedMutationCallbackCount;
      if (slot.pendingMutationCallbacks > 0) --slot.pendingMutationCallbacks;
      if (slot.pendingMutationCallbacks == 0) slot.notifyMutationDrained();
      coord->pruneIfIdle(nodeId);
    }
  };

  struct DispatchFenceGuard {
    std::shared_ptr<Coordination> coord;
    std::string nodeId;

    DispatchFenceGuard(std::shared_ptr<Coordination> c, std::string id)
        : coord(std::move(c)), nodeId(std::move(id)) {
      ++coord->nodes[nodeId].activeDispatchFences;
    }
    DispatchFenceGuard(const DispatchFenceGuard&) = delete;
    DispatchFenceGuard& operator=(const DispatchFenceGuard&) = delete;

    ~DispatchFenceGuard() {
      auto it = coord->nodes.find(nodeId);
      if (it == coord->nodes.end()) return;
      if (it->second.activeDispatchFences > 0) --it->second.activeDispatchFences;
      coord->pruneIfIdle(nodeId);
    }
  };

  static kj::Promise<void> waitForPendingCallbacksDrained(
      std::shared_ptr<Coordination> coord, std::string nodeId) {
    for (;;) {
      auto it = coord->nodes.find(nodeId);
      if (it == coord->nodes.end() || it->second.pendingMutationCallbacks == 0) co_return;
      auto paf = kj::newPromiseAndFulfiller<void>();
      it->second.mutationDrainedWaiters.push_back(kj::mv(paf.fulfiller));
      co_await kj::mv(paf.promise);
    }
  }
};

std::shared_ptr<VoluntaryDepartureStore::Coordination> VoluntaryDepartureStore::coordination() {
  if (!coordinationPtr) {
    coordinationPtr = std::make_shared<Coordination>();
  }
  return coordinationPtr;
}

VoluntaryDepartureController::VoluntaryDepartureController(
    std::string nodeId, VoluntaryDepartureStore& localStore) {
  validateNodeId(nodeId);
  auto coord = localStore.coordination();
  st = std::make_shared<State>(std::move(nodeId), localStore, coord);
  coord->nodes[st->id].controllers.push_back(st);
}

VoluntaryDepartureController::~VoluntaryDepartureController() {
  if (!st || !st->coord) return;
  auto it = st->coord->nodes.find(st->id);
  if (it == st->coord->nodes.end()) return;
  auto& vec = it->second.controllers;
  vec.erase(std::remove_if(vec.begin(), vec.end(),
      [raw = st.get()](const std::weak_ptr<State>& wp) {
        auto sp = wp.lock();
        return !sp || sp.get() == raw;
      }), vec.end());
  st->coord->pruneIfIdle(st->id);
}

kj::Promise<void> VoluntaryDepartureController::recover() {
  auto state = st;
  auto guard = co_await state->mutex.lock();
  auto persisted = co_await state->localStore.load(state->id);
  VoluntaryDepartureState reloaded = persisted.value_or(VoluntaryDepartureState{});
  // Monotonically preserve any closure/dispatch already active so a delayed
  // recovery can never reopen admission.
  if (reloaded.departureActive()) state->admissionClosedLocally = true;
  if (state->admissionClosedLocally) {
    reloaded.partnerAppendsClosed = true;
    reloaded.ownerAdmissionClosed = true;
  }
  reloaded.departureIntentPersisted =
      reloaded.departureIntentPersisted || state->current.departureIntentPersisted;
  reloaded.retirementDispatched =
      reloaded.retirementDispatched || state->current.retirementDispatched;
  state->current = std::move(reloaded);
  state->loaded = true;
  co_return;
}

bool VoluntaryDepartureController::recovered() const { return st->loaded; }

bool VoluntaryDepartureController::mayAcceptPartnerAppend() const {
  return st->loaded && !st->admissionClosedLocally && !st->current.departureActive();
}

bool VoluntaryDepartureController::mayOpenOrOwnShard() const {
  return st->loaded && !st->admissionClosedLocally && !st->current.departureActive();
}

bool VoluntaryDepartureController::mayConfirmLocalWrite() const {
  return st->loaded && !st->admissionClosedLocally && !st->current.departureActive();
}

const VoluntaryDepartureState& VoluntaryDepartureController::state() const { return st->current; }

kj::Promise<void> VoluntaryDepartureController::beginDeparture(
    std::set<std::string> unsettledAdmittedAppends,
    std::set<std::string> pendingLiveUploads,
    std::set<std::string> retainedDeletedDatabases,
    std::set<Shard, ShardLess> liveOwnedShards) {
  auto state = st;
  for (const auto& a : unsettledAdmittedAppends) {
    requireArg(!a.empty(), "admitted append id must be non-empty");
  }
  for (const auto& u : pendingLiveUploads) {
    requireArg(!u.empty(), "pending live upload id must be non-empty");
  }
  for (const auto& d : retainedDeletedDatabases) {
    requireArg(!d.empty(), "retained deleted database id must be non-empty");
  }
  for (const auto& shard : liveOwnedShards) validateShard(shard);

  const bool addsWork = !unsettledAdmittedAppends.empty() || !pendingLiveUploads.empty() ||
      !retainedDeletedDatabases.empty() || !liveOwnedShards.empty();
  if (addsWork) {
    KJ_REQUIRE(!state->coord->isFenced(state->id) && !state->current.retirementDispatched,
        "cannot add voluntary departure work once retirement dispatch has begun",
        state->id.c_str());
  }

  // Irrevocably close local admission immediately BEFORE awaiting serialization
  // so a concurrent delayed recover() can never reopen admission.
  state->admissionClosedLocally = true;
  state->current.partnerAppendsClosed = true;
  state->current.ownerAdmissionClosed = true;

  VoluntaryDepartureStore::Coordination::PendingMutationGuard pendingGuard(
      state->coord, state->id, addsWork);
  auto guard = co_await state->mutex.lock();
  state->current = co_await state->localStore.update(state->id, [&](VoluntaryDepartureState& s) {
    if (addsWork) {
      KJ_REQUIRE(!s.retirementDispatched,
          "cannot add voluntary departure work after retirement dispatch",
          state->id.c_str());
    }
    s.departureIntentPersisted = true;
    s.partnerAppendsClosed = true;
    s.ownerAdmissionClosed = true;
    s.unsettledAdmittedAppends.insert(
        unsettledAdmittedAppends.begin(), unsettledAdmittedAppends.end());
    s.pendingLiveUploads.insert(pendingLiveUploads.begin(), pendingLiveUploads.end());
    s.retainedDeletedDatabases.insert(
        retainedDeletedDatabases.begin(), retainedDeletedDatabases.end());
    s.liveOwnedShards.insert(liveOwnedShards.begin(), liveOwnedShards.end());
  });
  state->loaded = true;
  pendingGuard.markCompleted();
  co_return;
}

kj::Promise<void> VoluntaryDepartureController::recordRetainedDeletedDatabase(std::string databaseId) {
  auto state = st;
  requireArg(state->loaded, "voluntary departure state must be recovered before updating");
  requireArg(!databaseId.empty(), "retained deleted database id must be non-empty");
  // Prevent new deletion callbacks once retirement dispatch fencing or dispatch
  // has begun; callbacks entered earlier are tracked and drained before dispatch.
  KJ_REQUIRE(!state->coord->isFenced(state->id) && !state->current.retirementDispatched,
      "cannot record retained deleted database once retirement dispatch has begun",
      state->id.c_str(), databaseId.c_str());

  VoluntaryDepartureStore::Coordination::PendingMutationGuard pendingGuard(
      state->coord, state->id, true);
  auto guard = co_await state->mutex.lock();
  KJ_REQUIRE(!state->current.retirementDispatched,
      "cannot record retained deleted database after retirement dispatch",
      state->id.c_str(), databaseId.c_str());
  state->current = co_await state->localStore.update(state->id, [&](VoluntaryDepartureState& s) {
    KJ_REQUIRE(!s.retirementDispatched,
        "cannot record retained deleted database after retirement dispatch",
        state->id.c_str(), databaseId.c_str());
    s.retainedDeletedDatabases.insert(databaseId);
  });
  if (state->current.departureActive()) state->admissionClosedLocally = true;
  pendingGuard.markCompleted();
  co_return;
}

kj::Promise<void> VoluntaryDepartureController::settleAdmittedAppend(SettledAppend settled) {
  auto state = st;
  requireArg(state->loaded, "voluntary departure state must be recovered before settling appends");
  requireArg(!settled.appendId.empty(), "admitted append id must be non-empty");
  if (settled.outcome == SettledAppend::Outcome::REJECTED_BEFORE_FLUSH) {
    requireArg(settled.resultingId.empty(),
        "rejected unflushed append must not name a flushed record or database");
  } else {
    requireArg(!settled.resultingId.empty(),
        "flushed append settlement must record its resulting upload or deleted database id");
  }

  auto guard = co_await state->mutex.lock();
  state->current = co_await state->localStore.update(state->id, [&](VoluntaryDepartureState& s) {
    requireArg(s.unsettledAdmittedAppends.contains(settled.appendId),
        "unknown unsettled admitted append id");
    s.unsettledAdmittedAppends.erase(settled.appendId);
    if (settled.outcome == SettledAppend::Outcome::FLUSHED_LIVE_RECORD) {
      s.pendingLiveUploads.insert(settled.resultingId);
    } else if (settled.outcome == SettledAppend::Outcome::FLUSHED_DELETED_DATABASE) {
      s.retainedDeletedDatabases.insert(settled.resultingId);
    }
  });
  if (state->current.departureActive()) state->admissionClosedLocally = true;
  co_return;
}

kj::Promise<void> VoluntaryDepartureController::uploadPendingLiveRecord(
    VoluntaryDepartureIO& io, std::string recordId) {
  auto state = st;
  requireArg(state->loaded, "voluntary departure state must be recovered before uploading");
  requireArg(!recordId.empty(), "live record id must be non-empty");
  // Perform external upload outside the persistence lock so concurrent local
  // deletion callbacks can persist immediately, then apply a serialized delta.
  co_await io.uploadLiveRecord(recordId);
  auto guard = co_await state->mutex.lock();
  state->current = co_await state->localStore.update(state->id, [&](VoluntaryDepartureState& s) {
    s.pendingLiveUploads.erase(recordId);
  });
  if (state->current.departureActive()) state->admissionClosedLocally = true;
  co_return;
}

kj::Promise<void> VoluntaryDepartureController::settleAndReclaimDeletedDatabase(
    VoluntaryDepartureIO& io, std::string databaseId) {
  auto state = st;
  requireArg(state->loaded, "voluntary departure state must be recovered before reclaiming");
  requireArg(!databaseId.empty(), "deleted database id must be non-empty");
  // Permanently deleted databases are settled locally and NEVER uploaded.
  co_await io.reclaimDeletedDatabase(databaseId);
  auto guard = co_await state->mutex.lock();
  state->current = co_await state->localStore.update(state->id, [&](VoluntaryDepartureState& s) {
    s.retainedDeletedDatabases.erase(databaseId);
  });
  if (state->current.departureActive()) state->admissionClosedLocally = true;
  co_return;
}

kj::Promise<void> VoluntaryDepartureController::releaseOwnedShard(
    VoluntaryDepartureIO& io, const Shard& shard) {
  auto state = st;
  requireArg(state->loaded, "voluntary departure state must be recovered before releasing shard");
  validateShard(shard);
  co_await io.releaseOwnedShard(shard);
  auto guard = co_await state->mutex.lock();
  state->current = co_await state->localStore.update(state->id, [&](VoluntaryDepartureState& s) {
    s.liveOwnedShards.erase(shard);
  });
  if (state->current.departureActive()) state->admissionClosedLocally = true;
  co_return;
}

kj::Promise<void> VoluntaryDepartureController::drain(VoluntaryDepartureIO& io) {
  auto state = st;
  requireArg(state->loaded, "voluntary departure state must be recovered before draining");
  for (;;) {
    std::optional<std::string> nextUpload;
    std::optional<std::string> nextDeletedDb;
    std::optional<Shard> nextShard;
    {
      auto guard = co_await state->mutex.lock();
      if (auto persisted = co_await state->localStore.load(state->id)) {
        state->current = std::move(*persisted);
        if (state->current.departureActive()) state->admissionClosedLocally = true;
      }
      KJ_REQUIRE(state->current.departureIntentPersisted,
          "voluntary drain requires persisted departure intent first", state->id.c_str());
      KJ_REQUIRE(state->current.unsettledAdmittedAppends.empty(),
          "voluntary drain requires settling admitted appends first", state->id.c_str());
      if (!state->current.pendingLiveUploads.empty()) {
        nextUpload = *state->current.pendingLiveUploads.begin();
      } else if (!state->current.retainedDeletedDatabases.empty()) {
        nextDeletedDb = *state->current.retainedDeletedDatabases.begin();
      } else if (!state->current.liveOwnedShards.empty()) {
        nextShard = *state->current.liveOwnedShards.begin();
      } else {
        co_return;
      }
    }
    if (nextUpload) {
      co_await uploadPendingLiveRecord(io, std::move(*nextUpload));
    } else if (nextDeletedDb) {
      co_await settleAndReclaimDeletedDatabase(io, std::move(*nextDeletedDb));
    } else if (nextShard) {
      co_await releaseOwnedShard(io, *nextShard);
    }
  }
}

kj::Promise<Retirement> VoluntaryDepartureController::retire(RetirementStore& store, Retirement request) {
  auto state = st;
  requireArg(request.nodeId == state->id, "retirement nodeId does not match departure controller nodeId");
  co_return co_await retireNode(store, std::move(request), VoluntaryDepartureProof{&state->localStore});
}

kj::Promise<Retirement> retireNode(
    RetirementStore& store, Retirement request, RetirementAuthorization authorization) {
  if (auto* unreachable = std::get_if<UnreachableProof>(&authorization)) {
    KJ_REQUIRE(unreachable->exclusion != nullptr,
        "unreachable retirement requires a NodeExclusion handle", request.nodeId.c_str());
    co_return co_await retireUnreachableNode(
        store, *unreachable->exclusion, std::move(request), unreachable->confirmation);
  }
  const auto& voluntary = std::get<VoluntaryDepartureProof>(authorization);
  KJ_REQUIRE(voluntary.localState != nullptr,
      "voluntary retirement requires a VoluntaryDepartureStore handle", request.nodeId.c_str());
  co_return co_await retireVoluntaryNode(store, *voluntary.localState, std::move(request));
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
  auto recorded = co_await RetirementStore::WriteToken::persistAndCleanup(store, std::move(request));
  requireStorage(!(co_await mayRegister(store, targetNodeId)),
      "retirement record is not visible to registration checks for " + targetNodeId);
  exclusion.noteRetirementDurable(targetNodeId);
  co_return recorded;
}

kj::Promise<Retirement> retireVoluntaryNode(
    RetirementStore& store, VoluntaryDepartureStore& localStore, Retirement request) {
  validateRetirement(request);
  // Prevent any new deletion/work callbacks immediately, drain all already-queued
  // callbacks, and serialize with every live controller for this node before
  // checking durable preconditions and dispatching cluster/retired-nodes/<id> (§6.4, §12).
  auto coord = localStore.coordination();
  VoluntaryDepartureStore::Coordination::DispatchFenceGuard dispatchFence(coord, request.nodeId);
  const uint64_t failuresBefore = coord->nodes[request.nodeId].failedMutationCallbackCount;

  std::vector<std::shared_ptr<VoluntaryDepartureController::State>> lockedControllers;
  std::vector<VoluntaryDepartureController::State::AsyncMutex::Guard> controllerGuards;
  for (;;) {
    if (coord->nodes[request.nodeId].pendingMutationCallbacks > 0) {
      co_await VoluntaryDepartureStore::Coordination::waitForPendingCallbacksDrained(
          coord, request.nodeId);
      continue;
    }
    lockedControllers = coord->liveControllers(request.nodeId);
    controllerGuards.clear();
    controllerGuards.reserve(lockedControllers.size());
    for (auto& c : lockedControllers) {
      controllerGuards.push_back(co_await c->mutex.lock());
    }
    if (coord->nodes[request.nodeId].pendingMutationCallbacks > 0 ||
        coord->liveControllers(request.nodeId) != lockedControllers) {
      controllerGuards.clear();
      lockedControllers.clear();
      continue;
    }
    break;
  }

  KJ_REQUIRE(coord->nodes[request.nodeId].failedMutationCallbackCount == failuresBefore,
      "pending voluntary departure callback failed before retirement dispatch",
      request.nodeId.c_str());

  // Atomically check every voluntary precondition against the latest serialized
  // durable state and persist retirementDispatched = true BEFORE creating
  // cluster/retired-nodes/<id> (§6.4, §12).
  auto persisted = co_await localStore.update(request.nodeId, [&](VoluntaryDepartureState& st) {
    KJ_REQUIRE(st.departureIntentPersisted,
        "voluntary retirement requires persisted departure intent before dispatch",
        request.nodeId.c_str());
    KJ_REQUIRE(st.partnerAppendsClosed,
        "voluntary retirement requires durable closure of partner appends first",
        request.nodeId.c_str());
    KJ_REQUIRE(st.ownerAdmissionClosed,
        "voluntary retirement requires durable closure of owner admission first",
        request.nodeId.c_str());
    KJ_REQUIRE(st.unsettledAdmittedAppends.empty(),
        "voluntary retirement requires settling all admitted appends first",
        request.nodeId.c_str());
    KJ_REQUIRE(st.pendingLiveUploads.empty(),
        "voluntary retirement requires uploading all outstanding live records first",
        request.nodeId.c_str());
    KJ_REQUIRE(st.retainedDeletedDatabases.empty(),
        "voluntary retirement requires durable settlement for permanently deleted facets and namespaces first",
        request.nodeId.c_str());
    KJ_REQUIRE(st.liveOwnedShards.empty(),
        "voluntary retirement requires releasing live owned shards under O13 first",
        request.nodeId.c_str());
    st.retirementDispatched = true;
  });

  // Update every live controller's cached state before releasing controller
  // locks and before starting bucket I/O so retirementDispatched == true is
  // visible immediately (including across create timeouts and later saves).
  for (auto& c : lockedControllers) {
    c->current = persisted;
    c->loaded = true;
    if (c->current.departureActive()) c->admissionClosedLocally = true;
  }
  controllerGuards.clear();
  lockedControllers.clear();

  co_return co_await RetirementStore::WriteToken::persistAndCleanup(store, std::move(request));
}

NodeRegistrationGate::NodeRegistrationGate(std::string nodeId, std::string instance,
    RetirementStore& store, state::NodeDirectory& directory,
    VoluntaryDepartureStore& departureStore, const NodeExclusion* exclusion)
    : id(std::move(nodeId)), inst(std::move(instance)), store(store), directory(directory),
      departureStore(departureStore), exclusion(exclusion) {
  validateNodeId(id);
  requireArg(!inst.empty() && inst.find('\0') == std::string::npos, "invalid registration instance");
}

const std::string& NodeRegistrationGate::nodeId() const { return id; }
const std::string& NodeRegistrationGate::instance() const { return inst; }
bool NodeRegistrationGate::stoppedForGood() const { return permanentlyStopped; }
std::optional<uint64_t> NodeRegistrationGate::activeEpoch() const { return active; }

kj::Promise<bool> NodeRegistrationGate::registerAndActivateEpoch(
    uint64_t epoch, EpochPublisher& publisher) {
  requireArg(epoch > 0, "membership epoch must be positive");

  auto clearOnlyIfThisEpoch = [&]() {
    if (active == epoch) active = std::nullopt;
  };

  if (permanentlyStopped) {
    active = std::nullopt;
    co_return false;
  }
  if (active && epoch <= *active) co_return false;
  if (exclusion && exclusion->excludedSinceMs(id).has_value()) {
    active = std::nullopt;
    co_return false;
  }
  if (auto dep = co_await departureStore.load(id); dep && dep->retirementDispatched) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }

  const state::NodeRegistration reg{id, inst, epoch};
  if (!publisher.fenceHeld(reg)) {
    clearOnlyIfThisEpoch();
    if (co_await store.retired(id)) {
      permanentlyStopped = true;
      active = std::nullopt;
    }
    co_return false;
  }
  if (!(co_await state::prepareRegistration(directory, reg))) {
    clearOnlyIfThisEpoch();
    if (co_await store.retired(id)) {
      permanentlyStopped = true;
      active = std::nullopt;
    }
    co_return false;
  }
  if (!(co_await mayRegister(store, id))) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  if (permanentlyStopped) {
    active = std::nullopt;
    co_return false;
  }
  if (exclusion && exclusion->excludedSinceMs(id).has_value()) {
    active = std::nullopt;
    co_return false;
  }
  if (auto dep = co_await departureStore.load(id); dep && dep->retirementDispatched) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  // Synchronously check the publication fence right before dispatching publish
  // so a delayed negative pre-publication lookup resuming after suspension,
  // exclusion, retirement, cleanup and exclusion release cannot publish a fresh
  // membership record (§12).
  if (directory.boundNodeId() != id || !directory.recorded(reg) || !publisher.fenceHeld(reg)) {
    clearOnlyIfThisEpoch();
    if (co_await store.retired(id)) {
      permanentlyStopped = true;
      active = std::nullopt;
    }
    co_return false;
  }
  if (active && epoch <= *active) co_return false;

  if (!(co_await publisher.publishIfFenced(reg))) {
    clearOnlyIfThisEpoch();
    if (co_await store.retired(id)) {
      permanentlyStopped = true;
      active = std::nullopt;
    }
    co_return false;
  }

  // Check newest bucket registration, voluntary departure dispatch, and
  // retirement AFTER publication before activating any new epoch (§12).
  if ((co_await directory.newest(id)) != reg) {
    clearOnlyIfThisEpoch();
    if (co_await store.retired(id)) {
      permanentlyStopped = true;
      active = std::nullopt;
    }
    co_return false;
  }
  if (auto dep = co_await departureStore.load(id); dep && dep->retirementDispatched) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  if (co_await directory.retired(id)) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  if (co_await store.retired(id)) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  if (permanentlyStopped) {
    active = std::nullopt;
    co_return false;
  }
  if (exclusion && exclusion->excludedSinceMs(id).has_value()) {
    active = std::nullopt;
    co_return false;
  }
  if (active && epoch <= *active) co_return false;

  // Atomic directory activation check (common/state/bucket-marker.h:83-86):
  // synchronously rejects activating a registration fenced by retirement or
  // replacement, even if a negative post-registration lookup resumed after
  // suspension, retirement and exclusion release.
  if (directory.boundNodeId() != id || !directory.recorded(reg) ||
      !directory.activateIfCurrent(reg)) {
    clearOnlyIfThisEpoch();
    if (co_await store.retired(id)) {
      permanentlyStopped = true;
      active = std::nullopt;
    }
    co_return false;
  }

  active = epoch;
  co_return true;
}

kj::Promise<bool> NodeRegistrationGate::verifyStillActive() {
  if (permanentlyStopped) {
    active = std::nullopt;
    co_return false;
  }
  if (!active.has_value()) co_return false;
  const uint64_t checkedEpoch = *active;

  if (co_await store.retired(id)) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  if (permanentlyStopped) {
    active = std::nullopt;
    co_return false;
  }
  if (auto dep = co_await departureStore.load(id); dep && dep->retirementDispatched) {
    permanentlyStopped = true;
    active = std::nullopt;
    co_return false;
  }
  if (exclusion && exclusion->excludedSinceMs(id).has_value()) {
    if (active == checkedEpoch) active = std::nullopt;
    co_return false;
  }
  if (!active.has_value() || *active != checkedEpoch) {
    // A newer epoch already superseded checkedEpoch (or it was cleared); do not disturb it.
    co_return false;
  }
  if (!directory.activateIfCurrent(state::NodeRegistration{id, inst, checkedEpoch})) {
    // Clear ONLY the rejected epoch before awaiting any follow-up lookup so
    // an intervening activation of a newer epoch is never erased.
    if (active == checkedEpoch) active = std::nullopt;
    if (co_await store.retired(id)) {
      permanentlyStopped = true;
      active = std::nullopt;
    }
    co_return false;
  }
  co_return true;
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

ShardWaitTracker::ShardWaitTracker(std::string localNodeId, VoluntaryDepartureStore& departureStore,
    uint64_t localEpoch)
    : localId(std::move(localNodeId)), departureStore(departureStore), localEpoch(localEpoch) {
  validateNodeId(localId);
  requireArg(localEpoch > 0, "missing local membership epoch");
}

ShardWaitTracker::ShardWaitTracker(const VoluntaryDepartureController& controller, uint64_t epoch)
    : ShardWaitTracker(controller.st->id, controller.st->localStore, epoch) {
  requireArg(controller.recovered(), "departure admission has not been recovered");
  recovered = true;
  if (!controller.mayOpenOrOwnShard()) observeDepartureIntent();
}

void ShardWaitTracker::expireLocalEpoch(uint64_t epoch) {
  if (epoch != localEpoch) return;
  expired = true;
  localFences.clear();
  pending.clear();
  opened.clear();
}

void ShardWaitTracker::beginLocalEpoch(uint64_t epoch) {
  requireArg(epoch > localEpoch, "local membership epoch must increase");
  expireLocalEpoch(localEpoch);
  localEpoch = epoch;
  expired = false;
}

bool ShardWaitTracker::selfRetired() const { return retiredSelf; }
bool ShardWaitTracker::admissionRecovered() const { return recovered; }
bool ShardWaitTracker::departureInProgress() const { return departing; }

void ShardWaitTracker::observeDepartureIntent() {
  departing = true;
  pending.clear();
  opened.clear();
}

kj::Promise<void> ShardWaitTracker::recoverAdmissionState() {
  auto persisted = co_await departureStore.load(localId);
  if (persisted && persisted->departureActive()) {
    observeDepartureIntent();
  }
  recovered = true;
  co_return;
}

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

void ShardWaitTracker::Entry::retire(const std::string& nodeId) {
  if (soleHolder) {
    countOnce(nodeId);
  } else if (std::erase(holders, nodeId)) {
    std::erase(answered, nodeId);
    required = requiredAnswersFor(previous, holders.size());
  }
}

void ShardWaitTracker::observeNamespaceDeleted(std::string_view namespaceId) {
  (void)namespacePrefix(namespaceId);
  deletedNamespaces.emplace(namespaceId);
  auto eraseNamespace = [&](auto& map) {
    for (auto it = map.begin(); it != map.end();) {
      if (it->first.namespaceId == namespaceId) it = map.erase(it);
      else ++it;
    }
  };
  eraseNamespace(problems);
  eraseNamespace(pending);
  eraseNamespace(opened);
  eraseNamespace(highestTerm);
  eraseNamespace(clearedThrough);
  eraseNamespace(localFences);
}

void ShardWaitTracker::observeFirstTerm(const Shard& shard, const Takeover& takeover) {
  validateShard(shard);
  TermRecord empty{};
  empty.shard = shard;
  empty.number = 0;
  (void)observeTakeover(empty, takeover);
}

std::optional<WaitingShard> ShardWaitTracker::observeTakeover(
    const TermRecord& previous, const Takeover& takeover) {
  validateShard(previous.shard);
  const auto& shard = previous.shard;

  // Observing namespace deletion cancels all pending and open shards of that
  // namespace immediately, regardless of term number (bucket-format.md §9).
  if (takeover.status == Takeover::NAMESPACE_GONE) {
    observeNamespaceDeleted(shard.namespaceId);
    return std::nullopt;
  }

  if (!recovered || retiredSelf || departing || deletedNamespaces.contains(shard.namespaceId)) {
    pending.erase(shard);
    opened.erase(shard);
    return std::nullopt;
  }

  requireArg(takeover.candidate > 0, "takeover notification requires a positive candidate term");
  requireArg(takeover.localEpoch > 0, "missing attempt epoch");
  auto closeThrough = [&](auto& history, uint64_t number) {
    auto& closed = history[shard];
    closed = std::max(closed, number);
    if (auto it = pending.find(shard); it != pending.end() && it->second.candidate <= closed) pending.erase(it);
    if (auto it = opened.find(shard); it != opened.end() && it->second <= closed) opened.erase(it);
  };
  // The bucket can prove replacement, VOID or release even when the
  // reporting lease has expired. Local authority never crosses epochs.
  if (takeover.closedThrough) closeThrough(clearedThrough, takeover.closedThrough);
  // A delayed result may be stale for this term but its verified
  // retirements still apply to every pending shard on the node.
  auto wait = waiting(previous, takeover);
  if (!takeover.retiredPartners.empty()) {
    requireArg(takeover.lastOpen == previous.number, "retirement for unrelated previous term");
    for (const auto& id : takeover.retiredPartners) {
      requireArg(std::ranges::find(previous.partners, id) != previous.partners.end(),
          "retired partner not in previous term");
    }
    for (const auto& id : takeover.retiredPartners) observeRetirement(id);
    if (retiredSelf) return std::nullopt;
  }

  if (expired || takeover.localEpoch != localEpoch) return waitingFor(shard);
  if (takeover.status == Takeover::UNCHANGED) return waitingFor(shard);
  if (takeover.status == Takeover::INELIGIBLE && takeover.lastOpen == 0) return waitingFor(shard);
  if (takeover.status == Takeover::DRAINING || takeover.status == Takeover::INELIGIBLE) {
    validatePreviousTerm(previous);
    requireArg(takeover.candidate > previous.number && takeover.lastOpen == previous.number,
        "draining candidate must name its fenced predecessor");
    closeThrough(localFences, previous.number);
    return waitingFor(shard);
  }
  if (takeover.status == Takeover::WAITING || previous.number > 0) {
    validatePreviousTerm(previous);
  } else {
    requireArg(takeover.lastOpen == 0, "first-term takeover must have lastOpen == 0");
  }

  if (takeover.status == Takeover::SUPERSEDED) {
    closeThrough(localFences, takeover.candidate);
    return waitingFor(shard);
  }
  if (auto it = localFences.find(shard); it != localFences.end() && takeover.candidate <= it->second) {
    return waitingFor(shard);
  }
  auto clearedIt = clearedThrough.find(shard);
  if (clearedIt != clearedThrough.end() && takeover.candidate <= clearedIt->second) {
    // Ignore stale takeover results for an already superseded or cleared term.
    return waitingFor(shard);
  }
  auto highIt = highestTerm.find(shard);
  if (highIt != highestTerm.end() && takeover.candidate < highIt->second) {
    // Ignore stale lower-term notifications so they cannot resurrect a cleared wait.
    return waitingFor(shard);
  }
  highestTerm[shard] = highIt == highestTerm.end()
      ? takeover.candidate
      : std::max(highIt->second, takeover.candidate);

  if (wait) {
    if (auto openIt = opened.find(shard); openIt != opened.end() && openIt->second >= wait->candidate) {
      return std::nullopt;
    }
    opened.erase(shard);
    auto& entry = pending[shard];
    if (entry.candidate != wait->candidate || entry.previous.number != previous.number) {
      entry = Entry{};
      entry.previous = previous;
      entry.candidate = wait->candidate;
      entry.required = wait->required;
      entry.soleHolder = previous.partners.empty();
      entry.holders = expectedHoldersFor(previous);
      for (const auto& id : takeover.retiredPartners) entry.retire(id);
    }
    // An older update cannot restore a retired partner or discard a live answer.
    for (const auto& holder : entry.holders) {
      if (std::find(wait->missing.begin(), wait->missing.end(), holder) == wait->missing.end()) {
        entry.countOnce(holder);
      }
    }
    return entry.snapshot();
  }

  if (takeover.status == Takeover::OPEN) {
    requireArg(takeover.candidate > previous.number, "opened candidate term must exceed previous term");
    requireArg(takeover.lastOpen == 0 || takeover.lastOpen == previous.number,
        "opened takeover lastOpen does not match previous term");
    pending.erase(shard);
    opened[shard] = takeover.candidate;
    return std::nullopt;
  }

  throw std::invalid_argument("unknown takeover outcome");
}

bool ShardWaitTracker::recordPartnerAnswer(const Shard& shard, uint64_t candidateTerm,
    const std::string& partnerNodeId, bool uploadComplete, uint64_t epoch) {
  if (expired || epoch != localEpoch) return false;
  if (!recovered || retiredSelf || departing || !uploadComplete ||
      deletedNamespaces.contains(shard.namespaceId)) {
    return false;
  }
  auto it = pending.find(shard);
  if (it == pending.end() || it->second.candidate != candidateTerm || it->second.soleHolder) {
    return false;
  }
  return it->second.countOnce(partnerNodeId);
}

bool ShardWaitTracker::recordSoleHolderRelease(const Shard& shard, uint64_t candidateTerm,
    const std::string& holderNodeId, uint64_t epoch) {
  if (expired || epoch != localEpoch) return false;
  if (!recovered || retiredSelf || departing || deletedNamespaces.contains(shard.namespaceId)) {
    return false;
  }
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

  observeRetirement(nodeId);
  co_return true;
}

void ShardWaitTracker::observeRetirement(const std::string& nodeId) {
  if (nodeId == localId) {
    retiredSelf = true;
    pending.clear();
    opened.clear();
    return;
  }
  if (!recovered || retiredSelf || departing) return;
  for (auto& [shard, entry] : pending) entry.retire(nodeId);
}

bool ShardWaitTracker::readyToOpen(const Shard& shard, uint64_t candidateTerm) const {
  if (!recovered || retiredSelf || departing || deletedNamespaces.contains(shard.namespaceId)) {
    return false;
  }
  auto it = pending.find(shard);
  return it != pending.end() && it->second.candidate == candidateTerm &&
      it->second.answered.size() >= it->second.required;
}

bool ShardWaitTracker::markOpened(const Shard& shard, uint64_t candidateTerm, uint64_t epoch) {
  if (expired || epoch != localEpoch) return false;
  if (!readyToOpen(shard, candidateTerm)) return false;
  pending.erase(shard);
  opened[shard] = candidateTerm;
  highestTerm[shard] = std::max(highestTerm[shard], candidateTerm);
  return true;
}

void ShardWaitTracker::markReplaced(const Shard& shard, uint64_t supersedingTerm) {
  validateShard(shard);
  requireArg(supersedingTerm > 0, "replacement notification requires a positive term number");
  // A delayed replacement for a term below the current waiting, opened or
  // highest known term is stale and must leave higher terms intact (§6.3).
  if (auto it = pending.find(shard); it != pending.end() && supersedingTerm < it->second.candidate) {
    return;
  }
  if (auto it = opened.find(shard); it != opened.end() && supersedingTerm < it->second) {
    return;
  }
  if (auto it = highestTerm.find(shard); it != highestTerm.end() && supersedingTerm < it->second) {
    return;
  }
  uint64_t cleared = supersedingTerm;
  if (auto it = pending.find(shard); it != pending.end()) {
    cleared = std::max(cleared, it->second.candidate);
    pending.erase(it);
  }
  if (auto it = opened.find(shard); it != opened.end()) {
    cleared = std::max(cleared, it->second);
    opened.erase(it);
  }
  highestTerm[shard] = std::max(highestTerm[shard], cleared);
  clearedThrough[shard] = std::max(clearedThrough[shard], cleared);
}

void ShardWaitTracker::reclaimShard(const Shard& shard) {
  validateShard(shard);
  if (pending.contains(shard) || opened.contains(shard)) return;
  highestTerm.erase(shard);
  clearedThrough.erase(shard);
  localFences.erase(shard);
}

void ShardWaitTracker::reclaimNamespace(std::string_view namespaceId) {
  (void)namespacePrefix(namespaceId);
  bool hasLiveShard = false;
  for (const auto& [s, _] : pending) {
    if (s.namespaceId == namespaceId) {
      hasLiveShard = true;
      break;
    }
  }
  if (!hasLiveShard) {
    for (const auto& [s, _] : opened) {
      if (s.namespaceId == namespaceId) {
        hasLiveShard = true;
        break;
      }
    }
  }
  for (auto it = highestTerm.begin(); it != highestTerm.end();) {
    if (it->first.namespaceId == namespaceId && !pending.contains(it->first) && !opened.contains(it->first)) {
      it = highestTerm.erase(it);
    } else {
      ++it;
    }
  }
  for (auto it = clearedThrough.begin(); it != clearedThrough.end();) {
    if (it->first.namespaceId == namespaceId && !pending.contains(it->first) && !opened.contains(it->first)) {
      it = clearedThrough.erase(it);
    } else {
      ++it;
    }
  }
  std::erase_if(localFences, [&](const auto& item) {
    return item.first.namespaceId == namespaceId && !pending.contains(item.first) && !opened.contains(item.first);
  });
  if (!hasLiveShard) {
    deletedNamespaces.erase(std::string(namespaceId));
  }
}

size_t ShardWaitTracker::retainedShardHistoryCount() const {
  return highestTerm.size() + clearedThrough.size() + localFences.size();
}

size_t ShardWaitTracker::retainedDeletedNamespaceCount() const {
  return deletedNamespaces.size();
}

std::optional<WaitingShard> ShardWaitTracker::waitingFor(const Shard& shard) const {
  auto it = pending.find(shard);
  if (it == pending.end()) return std::nullopt;
  return it->second.snapshot();
}

void ShardWaitTracker::observeChain(const Shard& shard, Chain state) {
  validateShard(shard);
  if (state == Chain::HEALTHY || deletedNamespaces.contains(shard.namespaceId)) problems.erase(shard);
  else problems[shard] = state;
}

std::vector<Shard> ShardWaitTracker::affected(Chain state) const {
  std::vector<Shard> shards;
  for (const auto& [shard, problem]: problems) {
    if (problem == state) shards.push_back(shard);
  }
  return shards;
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
  if (problems.contains(shard)) return ShardRequestDecision{};
  if (!recovered || retiredSelf || departing || deletedNamespaces.contains(shard.namespaceId)) {
    return ShardRequestDecision{};
  }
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
