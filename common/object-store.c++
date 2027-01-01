#include "object-store.h"
#include "state/keys.h"
#include "support.h"

#include <kj/debug.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fstream>
#include <iostream>
#include <random>
#include <set>
#include <sstream>

namespace coworkerd {
namespace {
// Every instance's connections, on every thread (objectStoreProcessConnections).
std::atomic<uint64_t> processCreated{0}, processReused{0}, processDiscarded{0};
// A kept connection is still open and holds no bytes that no request asked for: a peek that does not block finds
// nothing to read (the store's FIN reads as 0, a reset as an error, unasked bytes as more than 0). No HTTP client reads
// a kept connection (exchange() destroys its client before keeping it), so whatever the store sent is still there.
bool stillOpen(const kj::AsyncIoStream& stream) {
  KJ_IF_SOME(fd, stream.getFd()) {
    char byte;
    while (true) {
      const auto read = ::recv(fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
      if (read < 0 && errno == EINTR) continue;
      return read < 0 && (errno == EAGAIN || errno == EWOULDBLOCK);
    }
  }
  return true;
}
kj::TimePoint clockNow() { return kj::systemPreciseMonotonicClock().now(); }
std::string hex(const unsigned char* bytes, size_t size) {
  constexpr char alphabet[] = "0123456789abcdef";
  std::string result(size * 2, '0');
  for (size_t i = 0; i < size; ++i) {
    result[i * 2] = alphabet[bytes[i] >> 4];
    result[i * 2 + 1] = alphabet[bytes[i] & 15];
  }
  return result;
}
std::string hmac(const std::string& key, const std::string& bytes) {
  unsigned char output[EVP_MAX_MD_SIZE];
  unsigned int size = 0;
  KJ_REQUIRE(HMAC(EVP_sha256(), key.data(), key.size(),
      reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size(), output, &size) != nullptr,
      "S3 signing failed");
  return {reinterpret_cast<const char*>(output), size};
}
std::string env(const char* name) {
  auto value = std::getenv(name);
  return value ? value : "";
}
std::string encode(const std::string& value) {
  constexpr char alphabet[] = "0123456789ABCDEF";
  std::string result;
  for (unsigned char c : value) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') result += c;
    else { result += '%'; result += alphabet[c >> 4]; result += alphabet[c & 15]; }
  }
  return result;
}
bool stateSegment(std::string_view segment) {
  return !segment.empty() && segment != "." && segment != ".." &&
      std::all_of(segment.begin(), segment.end(), [](unsigned char c) {
        return std::isalnum(c) || c == '.' || c == '_' || c == '-';
      });
}
constexpr kj::Exception::DetailTypeId S3_REQUEST_DETAIL = 0x636f776b2d733372ull;

bool expired(kj::Timer& timer, kj::Maybe<kj::TimePoint> deadline) {
  KJ_IF_SOME(limit, deadline) { return timer.now() >= limit; }
  return false;
}

// One phase of a request bounded in time: its timeout counted and named (connect, write, answer, read).
template <typename T>
kj::Promise<T> within(kj::Timer& timer, kj::Maybe<kj::TimePoint> deadline, uint32_t ms, kj::Promise<T> promise,
    uint64_t& timeouts, const char* phase) {
  const auto phaseLimit = timer.now() + ms * kj::MILLISECONDS;
  return timer.timeoutAt(std::min(deadline.orDefault(phaseLimit), phaseLimit), kj::mv(promise))
      .catch_([&timeouts, phase](kj::Exception&& error) -> kj::Promise<T> {
        if (error.getType() != kj::Exception::Type::OVERLOADED) return kj::mv(error);
        ++timeouts;
        // Preserve the category before applying the existing timeout accounting and description to OVERLOADED.
        const auto description = error.getDescription();
        const kj::StringPtr category = description == "operation timed out" || description.contains(std::strerror(ETIMEDOUT))
            ? "timed-out" : "request-failed";
        auto wrapped = kj::Exception(kj::Exception::Type::OVERLOADED, __FILE__, __LINE__,
            kj::str("object store request timeout (", phase, ")"));
        wrapped.setDetail(S3_REQUEST_DETAIL, kj::heapArray(category.asBytes()));
        return wrapped;
      });
}
}  // namespace

// A listing prefix may end with '/' or in the middle of a segment.
bool ObjectStore::stateKey(const std::string& key, bool prefix) {
  if (!key.starts_with("members/") && !key.starts_with("check/") && !key.starts_with("cluster/") &&
      !key.starts_with("tenants/") && !key.starts_with("tenant-ids/") && !key.starts_with("hostnames/") &&
      !key.starts_with("credentials/") && !key.starts_with("namespaces/") && !key.starts_with("nodes/") &&
      !key.starts_with("do/") && !key.starts_with("alarm-wake/"))
    return false;
  const std::string_view rest(key);
  size_t start = 0;
  while (true) {
    const auto end = rest.find('/', start);
    const auto segment = rest.substr(start, end == std::string_view::npos ? std::string_view::npos : end - start);
    if (end == std::string_view::npos) {
      if (segment.empty()) return prefix;
      return prefix ? std::all_of(segment.begin(), segment.end(), [](unsigned char c) {
        return std::isalnum(c) || c == '.' || c == '_' || c == '-';
      }) : stateSegment(segment);
    }
    if (!stateSegment(segment)) return false;
    start = end + 1;
  }
}
bool ObjectStore::safeKey(const std::string& key) {
  return key.empty() || stateKey(key, false);
}

namespace {
// Never leave part of a reference in a key. Leading zeroes in a valid
// numeric reference do not change the code point or impose a digit limit.
std::string unescapeXml(std::string_view text) {
  std::string result;
  for (size_t i = 0; i < text.size(); ++i) {
    // XML 1.0 §2.11 normalizes source line endings before expanding
    // references. In particular, &#13; must still denote a carriage return.
    if (text[i] == '\r') {
      if (i + 1 < text.size() && text[i + 1] == '\n') ++i;
      result += '\n';
      continue;
    }
    if (text[i] != '&') {
      requireStorage(static_cast<unsigned char>(text[i]) >= 0x20 || text[i] == '\n' || text[i] == '\t',
          "invalid literal XML character");
      result += text[i];
      continue;
    }
    const auto end = text.find(';', i);
    requireStorage(end != text.npos, "unfinished XML reference");
    const auto entity = text.substr(i + 1, end - i - 1);
    uint32_t code = 0;
    if (entity == "amp") code = '&';
    else if (entity == "lt") code = '<';
    else if (entity == "gt") code = '>';
    else if (entity == "quot") code = '"';
    else if (entity == "apos") code = '\'';
    else if (entity.size() > 1 && entity[0] == '#') {
      const bool hex = entity[1] == 'x';
      auto digits = entity.substr(hex ? 2 : 1);
      auto parsed = std::from_chars(digits.data(), digits.data() + digits.size(), code, hex ? 16 : 10);
      requireStorage(parsed.ec == std::errc{} && parsed.ptr == digits.data() + digits.size(),
          "invalid XML character reference");
    }
    requireStorage(code == 9 || code == 10 || code == 13 || (code >= 0x20 && code <= 0xd7ff) ||
        (code >= 0xe000 && code <= 0xfffd) || (code >= 0x10000 && code <= 0x10ffff),
        "invalid XML character");
    if (code < 0x80) result += static_cast<char>(code);
    else if (code < 0x800) { result += static_cast<char>(0xc0 | (code >> 6)); result += static_cast<char>(0x80 | (code & 0x3f)); }
    else if (code < 0x10000) {
      result += static_cast<char>(0xe0 | (code >> 12)); result += static_cast<char>(0x80 | ((code >> 6) & 0x3f));
      result += static_cast<char>(0x80 | (code & 0x3f));
    } else {
      result += static_cast<char>(0xf0 | (code >> 18)); result += static_cast<char>(0x80 | ((code >> 12) & 0x3f));
      result += static_cast<char>(0x80 | ((code >> 6) & 0x3f)); result += static_cast<char>(0x80 | (code & 0x3f));
    }
    i = end;
  }
  return result;
}

// Listings and multipart replies have a single result element. Walk balanced elements
// instead of searching for success fragments. Return scalar fields only
// at their specified depth, so a nested Key cannot confirm another upload.
std::string_view trimXml(std::string_view value) {
  constexpr auto space = " \n\r\t";
  const auto first = value.find_first_not_of(space);
  if (first == value.npos) return {};
  return value.substr(first, value.find_last_not_of(space) - first + 1);
}

template <typename Visit>
void readResult(std::string_view xml, std::string_view root, Visit visit) {
  xml = trimXml(xml);
  if (xml.starts_with("<?xml ")) {
    auto end = xml.find("?>");
    requireStorage(end != xml.npos, "incomplete XML declaration");
    xml = trimXml(xml.substr(end + 2));
  }
  auto scalar = [](std::string_view tag) {
    return tag == "Key" || tag == "ETag" || tag == "UploadId" || tag == "Initiated" ||
        tag == "IsTruncated" || tag == "NextKeyMarker" || tag == "NextUploadIdMarker" ||
        tag == "LastModified" || tag == "Size" || tag == "Prefix" || tag == "KeyCount" ||
        tag == "NextContinuationToken" || tag == "EncodingType" || tag == "Code" ||
        tag == "StartAfter" || tag == "ContinuationToken" || tag == "Delimiter" ||
        tag == "KeyMarker" || tag == "UploadIdMarker" || tag == "MaxKeys" ||
        tag == "Marker" || tag == "NextMarker" || tag == "Name" || tag == "Bucket";
  };
  std::vector<std::string_view> path;
  bool done = false;
  while (!xml.empty()) {
    auto start = xml.find('<');
    auto end = xml.find('>', start);
    requireStorage(!done && end != xml.npos, "invalid object store result");
    auto text = xml.substr(0, start);
    auto tag = xml.substr(start + 1, end - start - 1);
    requireStorage(!tag.empty() && tag.find_first_not_of(" \t\r\n") == 0, "invalid result tag");
    tag = trimXml(tag);
    xml.remove_prefix(end + 1);
    if (tag.starts_with('/')) {
      tag.remove_prefix(1);
      requireStorage(!path.empty() && tag == path.back(), "mismatched result element");
      path.pop_back();
      // Keys are read as sent only: SeaweedFS 4.48 answers an empty EncodingType, which names no encoding.
      requireStorage(tag != "EncodingType" || trimXml(text).empty(), "unexpected encoded names");
      if (path.empty()) {
        requireStorage(trimXml(text).empty(), "unexpected result text");
        done = true;
        xml = trimXml(xml);
      } else {
        visit(path.size(), path.back(), tag, text);
      }
    } else {
      requireStorage(trimXml(text).empty(), "unexpected object store result text");
      bool empty = tag.ends_with('/');
      if (empty) tag = trimXml(tag.substr(0, tag.size() - 1));
      auto name = tag.substr(0, tag.find_first_of(" \t\r\n"));
      auto attrs = trimXml(tag.substr(name.size()));
      requireStorage(!name.empty() && std::all_of(name.begin(), name.end(), [](unsigned char c) {
        return std::isalnum(c) || c == '-' || c == '_';
      }) && (path.empty() ? name == root && !empty : name != root && name != "Error"),
          "unexpected result element");
      // The S3 result may carry its default namespace.
      if (!attrs.empty()) {
        requireStorage(attrs.starts_with("xmlns=") && attrs.size() >= 8 &&
            (attrs[6] == '"' || attrs[6] == '\'') && attrs.find(attrs[6], 7) == attrs.size() - 1 &&
            !attrs.contains('<'), "unexpected result attributes");
        unescapeXml(attrs.substr(7, attrs.size() - 8));  // Validate references inside xmlns too.
      }
      requireStorage(path.empty() || !scalar(path.back()), "child inside a scalar result");
      if (name == "Upload" || name == "Contents" || name == "CommonPrefixes" || name == "IsTruncated" ||
          name == "NextContinuationToken" || name == "NextKeyMarker" || name == "NextUploadIdMarker")
        requireStorage(path.size() == 1, "nested listing entry");
      if (empty) visit(path.size(), path.back(), name, std::string_view{});
      else path.push_back(name);
    }
  }
  requireStorage(done, "incomplete object store result");
}

void takeField(std::string& field, std::string_view text) {
  requireStorage(field.empty() && !text.empty(), "duplicate or empty result field");
  field = unescapeXml(text);
}

// Some stores omit request echoes. If supplied, each must identify
// the requested bucket and range, even on an empty last page.
struct ResponseEchoes {
  std::set<std::string_view> seen;

  void check(std::string_view field, std::string_view text, std::string_view expected) {
    requireStorage(seen.insert(field).second && unescapeXml(text) == expected,
        "store response contradicts request");
  }
};

std::string uploadResult(const ObjectResponse& response, std::string_view root,
    const std::string& bucket, const std::string& key, std::string_view field) {
  std::string found, value;
  ResponseEchoes echoes;
  try {
    readResult(response.bytes, root, [&](size_t depth, auto, auto name, auto text) {
      if (depth != 1) return;
      if (name == "Bucket") echoes.check(name, text, bucket);
      if (name == "Key") takeField(found, text);
      if (name == field) takeField(value, text);
    });
    requireStorage(found == key && !trimXml(value).empty(), "missing multipart result fields");
  } catch (kj::Exception& error) {
    markWriteOutcomeUnknown(error);
    throw;
  }
  return value;
}

// The key codec decides which two leading segments identify a data
// namespace. The rest of a listed name can be opaque to this client.
size_t listedNamespace(std::string_view key) {
  auto first = key.find('/');
  auto last = first == key.npos ? key.npos : key.find('/', first + 1);
  KJ_REQUIRE(last != key.npos && state::parseDataPrefix(key.substr(0, last + 1)).has_value(),
      "invalid listed data namespace");
  return last;
}

// Preserve empty segments and literal percent escapes. In particular the
// exact slash-terminated prefix can itself be a zero-byte directory marker.
std::string listedSuffix(std::string_view rest) {
  std::string result;
  for (;;) {
    auto slash = rest.find('/');
    auto part = rest.substr(0, slash);
    // Only the suffix of an already listed key uses this path. Keep
    // dot segments distinct from navigation and from literal "%2E".
    result.push_back('/');
    if (part == ".") result += "%2E";
    else if (part == "..") result += "%2E%2E";
    else result += encode(std::string(part));
    if (slash == std::string_view::npos) return result;
    rest.remove_prefix(slash + 1);
  }
}

// An error answer's code (<Error><Code>NoSuchBucket</Code>...): what a diagnostic may name, never the rest of it
// (a signature mismatch echoes the canonical request, with the access key's id).
std::string errorCode(const std::string& body) {
  std::string code;
  try {
    readResult(body, "Error", [&](size_t depth, auto, auto name, auto text) {
      if (name == "Code") {
        requireStorage(depth == 1, "misplaced error code");
        takeField(code, text);
      } else {
        unescapeXml(text);  // Malformed error answers cannot settle an operation.
      }
    });
  } catch (const kj::Exception&) {
    return {};
  }
  if (code.size() > 64 || !std::all_of(code.begin(), code.end(), [](unsigned char c) { return std::isalnum(c); })) return {};
  return code;
}

constexpr kj::Exception::DetailTypeId S3_HTTP_DETAIL = 0x636f776b2d733368ull;
constexpr kj::Exception::DetailTypeId S3_READ_BACK_DETAIL = 0x636f776b2d733362ull;
constexpr kj::Exception::DetailTypeId S3_WRITE_STARTED_DETAIL = 0x636f776b2d777374ull;
constexpr kj::Exception::DetailTypeId S3_CREATE_RETRIES_DETAIL = 0x636f776b2d733374ull;

void setHttpFailure(kj::Exception& error, uint status, const std::string& code = {}) {
  error.setDetail(S3_HTTP_DETAIL, kj::heapArray(kj::str(status, ' ', code.c_str()).asBytes()));
}

[[noreturn]] void failHttp(const char* prefix, const ObjectResponse& response, bool readBack = false) {
  const auto code = errorCode(response.bytes);
  auto error = storageFailure(kj::Exception::Type::FAILED,
      kj::str(prefix, "HTTP ", response.status, code.empty() ? "" : " ", code.c_str()));
  setHttpFailure(error, response.status, code);
  if (readBack) error.setDetail(S3_READ_BACK_DETAIL, kj::heapArray<kj::byte>(0));
  kj::throwFatalException(kj::mv(error));
}

kj::StringPtr requestFailureCategory(const kj::Exception& error) {
  // KJ groups all disconnected sockets together and does not expose errno. Its connect syscall diagnostic
  // distinguishes ECONNREFUSED. Use it before sanitizing and never emit the diagnostic itself.
  const auto description = error.getDescription();
  if (error.getType() == kj::Exception::Type::DISCONNECTED) {
    if (description.startsWith(kj::str("connect(): ", std::strerror(ECONNREFUSED)))) return "refused";
    if (description.contains(std::strerror(ECONNRESET))) return "reset";
    return "disconnected";
  }
  return "request-failed";
}

bool transientStoreStatus(unsigned status) {
  return status == 500 || status == 502 || status == 503 || status == 504;
}

[[noreturn]] void mutationFailure(const char* prefix, const ObjectResponse& response) {
  try {
    failHttp(prefix, response);
  } catch (kj::Exception& error) {
    if (transientStoreStatus(response.status) || (response.status >= 200 && response.status < 300))
      markWriteOutcomeUnknown(error);
    throw;
  }
}

kj::Exception operationTimeout() {
  auto error = storageFailure(kj::Exception::Type::OVERLOADED, kj::str("object store request timeout (operation)"));
  error.setDetail(S3_REQUEST_DETAIL, kj::heapArray(kj::StringPtr("timed-out").asBytes()));
  return error;
}
}  // namespace

std::string objectErrorCode(const std::string& body) { return errorCode(body); }

kj::Exception storageFailure(kj::Exception::Type type, kj::String description) {
  kj::Exception error(type, __FILE__, __LINE__, kj::mv(description));
  error.setDetail(STORAGE_FAILURE_DETAIL, kj::heapArray<kj::byte>(0));
  return error;
}
void failStorage(const std::string& description) {
  kj::throwFatalException(storageFailure(kj::Exception::Type::FAILED, kj::str(description.c_str())));
}
void failStorage(const std::string& description, unsigned httpStatus) {
  auto error = storageFailure(kj::Exception::Type::FAILED, kj::str(description.c_str()));
  if (httpStatus) setHttpFailure(error, httpStatus);
  kj::throwFatalException(kj::mv(error));
}
bool isStorageFailure(const kj::Exception& error) { return error.getDetail(STORAGE_FAILURE_DETAIL) != kj::none; }
void markWriteOutcomeUnknown(kj::Exception& error) {
  error.setDetail(WRITE_OUTCOME_UNKNOWN_DETAIL, kj::heapArray<kj::byte>(0));
}
bool isWriteOutcomeUnknown(const kj::Exception& error) {
  return error.getDetail(WRITE_OUTCOME_UNKNOWN_DETAIL) != kj::none;
}
ObjectCreateFailure describeObjectCreateFailure(const kj::Exception& error) {
  ObjectCreateFailure failure;
  KJ_IF_SOME(detail, error.getDetail(S3_HTTP_DETAIL)) {
    const auto chars = detail.asChars();
    const std::string_view value(chars.begin(), chars.size());
    const auto space = value.find(' ');
    if (space != std::string_view::npos) {
      std::from_chars(value.data(), value.data() + space, failure.status);
      failure.code = value.substr(space + 1);
    }
  }
  KJ_IF_SOME(detail, error.getDetail(S3_REQUEST_DETAIL)) {
    failure.category.assign(detail.asChars().begin(), detail.size());
  }
  if (failure.status == 0 && failure.category.empty()) failure.category = "request-failed";
  failure.readBack = error.getDetail(S3_READ_BACK_DETAIL) != kj::none;
  KJ_IF_SOME(detail, error.getDetail(S3_CREATE_RETRIES_DETAIL)) {
    const auto chars = detail.asChars();
    std::from_chars(chars.begin(), chars.end(), failure.retries);
  }
  return failure;
}
void failConflict(const std::string& description) {
  kj::Exception error(kj::Exception::Type::FAILED, __FILE__, __LINE__, kj::str(description.c_str()));
  error.setDetail(WRITE_CONFLICT_DETAIL, kj::heapArray<kj::byte>(0));
  kj::throwFatalException(kj::mv(error));
}
bool isWriteConflict(const kj::Exception& error) { return error.getDetail(WRITE_CONFLICT_DETAIL) != kj::none; }

std::string multipartInitiationId(const ObjectResponse& response, const std::string& bucket, const std::string& key) {
  return uploadResult(response, "InitiateMultipartUploadResult", bucket, key, "UploadId");
}

std::string objectSha256(const std::string& bytes) {
  unsigned char digest[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size(), digest);
  return hex(digest, sizeof(digest));
}

void ListingProgress::remember(std::string_view value) {
  // Preserve list()'s bound of 100,000 pages, including the final page.
  // Store one fixed-size digest per continuation, never whole pages or
  // arbitrary-length tokens. A collision fails the scan conservatively.
  std::array<unsigned char, SHA256_DIGEST_LENGTH> digest;
  SHA256(reinterpret_cast<const unsigned char*>(value.data()), value.size(), digest.data());
  // Incremental scans release pages but still retain cycle evidence.
  // Give them a separate 4 MiB digest budget (excluding set overhead).
  auto limit = scope == Scope::BULK ? 99999u : 131072u;
  requireStorage(seen.size() < limit, "object listing does not end");
  requireStorage(seen.insert(digest).second, "object listing repeats a cursor");
}

void ListingProgress::advance(std::string_view nextToken) {
  auto prior = std::exchange(mode, CLOSED);
  requireStorage(prior == START || prior == OBJECTS, "invalid object listing progress");
  if (nextToken.empty()) return;
  remember(nextToken);
  mode = OBJECTS;
}

void ListingProgress::advance(std::string_view nextKeyMarker, std::string_view nextUploadIdMarker) {
  auto prior = std::exchange(mode, CLOSED);
  requireStorage((prior == START || prior == MULTIPART) && nextKeyMarker.empty() == nextUploadIdMarker.empty(),
      "invalid multipart listing progress");
  if (nextKeyMarker.empty()) return;
  // The pair is an opaque cursor (durable-data-format.md section 12): only a pair seen before stops the scan, whatever
  // order the pairs come in.
  auto marker = std::to_string(nextKeyMarker.size()) + ":" + std::string(nextKeyMarker);
  marker += nextUploadIdMarker;
  remember(marker);
  mode = MULTIPART;
}

double StoreTimeGauge::aheadMs() const {
  std::lock_guard lock(mutex);
  return ahead;
}

void StoreTimeGauge::answered(double receivedRawMs, uint64_t dateUnixMs) {
  // What to log is decided under the lock and written after it: the lease is judged under this lock (NodeLease::read),
  // and a blocked standard output must not hold that up.
  bool warn = false;
  double step = 0, aheadNow = 0;
  {
    std::lock_guard lock(mutex);
    ++counts.answers;
    if (!dateUnixMs || !(receivedRawMs >= 0)) {
      ++counts.undated;
      warn = !std::exchange(warned, true);
    } else {
      const double lower = double(dateUnixMs) - receivedRawMs;
      if (!started) {
        started = true;
        high = lower;
        lastRawMs = receivedRawMs;
      } else {
        if (receivedRawMs > lastRawMs) {
          high -= DECAY * (receivedRawMs - lastRawMs);
          lastRawMs = receivedRawMs;
        }
        if (lower > high) {
          step = lower - high;
          high = lower;
          ahead += step;
          ++counts.steps;
          counts.lastStepMs = step;
          aheadNow = ahead;
        }
      }
    }
  }
  if (warn) {
    std::cout << "[lease-clock] {\"event\":\"lease-clock\",\"warning\":\"an answer of the object store carries no "
                 "usable Date header: the lease clock is not checked against the store's time for such answers (the "
                 "local clock alone judges the lease)\"}" << std::endl;
  }
  if (step >= 1000) {
    std::cout << "[lease-clock] {\"event\":\"lease-clock-forward\",\"stepMs\":" << uint64_t(step) << ",\"aheadMs\":"
              << uint64_t(aheadNow) << ",\"reason\":\"the store's clock advanced by that much more than this machine's "
                 "clocks since the earlier answers\"}" << std::endl;
  }
}

StoreTimeGauge::Summary StoreTimeGauge::summary() const {
  std::lock_guard lock(mutex);
  auto copy = counts;
  copy.aheadMs = ahead;
  return copy;
}

uint64_t httpDateUnixMs(std::string_view text) {
  if (text.size() < 29) return 0;
  const std::string date(text.substr(0, 29));
  char weekday[4] = {}, month[4] = {}, zone[4] = {};
  int day = 0, year = 0, hour = 0, minute = 0, second = 0;
  if (std::sscanf(date.c_str(), "%3c, %2d %3c %4d %2d:%2d:%2d %3c", weekday, &day, month, &year, &hour, &minute,
      &second, zone) != 8 || std::string_view(zone) != "GMT") return 0;
  constexpr std::string_view MONTHS = "JanFebMarAprMayJunJulAugSepOctNovDec";
  const auto index = MONTHS.find(month);
  if (index == std::string_view::npos || index % 3 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 60 ||
      year < 1970) return 0;
  std::tm parts{};
  parts.tm_year = year - 1900;
  parts.tm_mon = static_cast<int>(index / 3);
  parts.tm_mday = day;
  parts.tm_hour = hour;
  parts.tm_min = minute;
  parts.tm_sec = second;
  const auto seconds = timegm(&parts);
  return seconds <= 0 ? 0 : static_cast<uint64_t>(seconds) * 1000;
}

uint64_t isoTimeUnixMs(std::string_view text) {
  const std::string value(text);
  int year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0, consumed = 0;
  if (std::sscanf(value.c_str(), "%4d-%2d-%2dT%2d:%2d:%2d%n", &year, &month, &day, &hour, &minute, &second,
      &consumed) != 6 || year < 1970 || month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 ||
      second > 60) return 0;
  size_t at = static_cast<size_t>(consumed);
  uint64_t millis = 0;
  if (at < value.size() && value[at] == '.') {
    uint64_t scale = 100;
    for (++at; at < value.size() && std::isdigit(static_cast<unsigned char>(value[at])); ++at) {
      millis += (value[at] - '0') * scale;
      scale /= 10;
    }
  }
  if (at + 1 != value.size() || value[at] != 'Z') return 0;
  std::tm parts{};
  parts.tm_year = year - 1900;
  parts.tm_mon = month - 1;
  parts.tm_mday = day;
  parts.tm_hour = hour;
  parts.tm_min = minute;
  parts.tm_sec = second;
  const auto seconds = timegm(&parts);
  return seconds <= 0 ? 0 : static_cast<uint64_t>(seconds) * 1000 + millis;
}

ObjectStoreProcessConnections objectStoreProcessConnections() {
  return {processCreated.load(std::memory_order_relaxed), processReused.load(std::memory_order_relaxed),
      processDiscarded.load(std::memory_order_relaxed)};
}
std::string ObjectStoreProcessConnections::json() const {
  return "{\"created\":" + std::to_string(created) + ",\"reused\":" + std::to_string(reused) + ",\"discardedOnError\":" +
      std::to_string(discardedOnError) + "}";
}
std::string ObjectStoreConnections::json() const {
  return "{\"inUse\":" + std::to_string(inUse) + ",\"idle\":" + std::to_string(idle) + ",\"created\":" +
      std::to_string(created) + ",\"reused\":" + std::to_string(reused) + ",\"discardedOnError\":" +
      std::to_string(discardedOnError) + ",\"closedByPeer\":" + std::to_string(closedByPeer) + ",\"closedByAnswer\":" +
      std::to_string(closedByAnswer) + ",\"closedIdle\":" + std::to_string(closedIdle) + ",\"closedOverCap\":" +
      std::to_string(closedOverCap) + ",\"reusedReadFailures\":" + std::to_string(reusedReadFailures) +
      ",\"reusedWriteFailures\":" + std::to_string(reusedWriteFailures) + "}";
}

void ObjectStoreConfig::validateRetries() const {
  const auto minimumMs = uint64_t{connectTimeoutMs} + std::max(readTimeoutMs, createTimeoutMs);
  KJ_REQUIRE(operationTimeoutMs == 0 || (operationTimeoutMs >= minimumMs && operationTimeoutMs <= 900000),
      "storage.operationTimeoutMs must be 0 or between connectTimeoutMs plus the larger reply timeout and 900000",
      minimumMs);
  KJ_REQUIRE(max503Retries <= 10, "storage.max503Retries must be at most 10");
  KJ_REQUIRE(retryInitialBackoffMs > 0 && retryMaxBackoffMs >= retryInitialBackoffMs && retryMaxBackoffMs <= 60000,
      "storage retry backoff must satisfy 1 <= retryInitialBackoffMs <= retryMaxBackoffMs <= 60000");
}

ObjectStore::ObjectStore(ObjectStoreConfig config, kj::Network& network, kj::Timer& timer)
    : settings(std::move(config)), network(network), timer(timer) {
  lanes[0].counts = &statistics.connections;
  lanes[0].keep = settings.idleConnections;
  // Two heartbeats may be in flight (membership: heartbeats()).
  lanes[1].counts = &statistics.heartbeatConnections;
  lanes[1].keep = 2;
  kj::HttpHeaderTable::Builder builder;
  dateHeader = builder.add("x-amz-date");
  hashHeader = builder.add("x-amz-content-sha256");
  authorizationHeader = builder.add("authorization");
  ifNoneMatchHeader = builder.add("If-None-Match");
  ifMatchHeader = builder.add("If-Match");
  etagHeader = builder.add("ETag");
  lastModifiedHeader = builder.add("Last-Modified");
  contentMd5Header = builder.add("Content-MD5");
  table = builder.build();
  KJ_REQUIRE(settings.timeoutMs > 0 && settings.connectTimeoutMs > 0 && settings.readTimeoutMs > 0 && settings.createTimeoutMs > 0,
      "object store timeouts must be positive");
  settings.validateRetries();
  KJ_REQUIRE(settings.writeIdleConnectionMs <= settings.idleConnectionMs, "an overwrite's connections are a read's");
  if (settings.backend == "directory") {
    KJ_REQUIRE(!settings.directory.empty(), "object directory is required");
    return;
  }
  KJ_REQUIRE(settings.backend == "s3", "unknown object store backend");
  KJ_REQUIRE(settings.endpoint.starts_with("http://") &&
      settings.endpoint.find('/', 7) == std::string::npos &&
      settings.endpoint.find('@') == std::string::npos &&
      settings.endpoint.find('?') == std::string::npos, "S3 endpoint must be an HTTP origin");
  KJ_REQUIRE(!settings.bucket.empty() && std::all_of(settings.bucket.begin(), settings.bucket.end(),
      [](unsigned char c) { return std::isalnum(c) || c == '-' || c == '.'; }), "invalid S3 bucket");
  if (settings.accessKey.empty()) settings.accessKey = env("AWS_ACCESS_KEY_ID");
  if (settings.secretKey.empty()) settings.secretKey = env("AWS_SECRET_ACCESS_KEY");
  KJ_REQUIRE(!settings.accessKey.empty() && !settings.secretKey.empty(), "S3 credentials are required");
}

ObjectStore::~ObjectStore() noexcept(false) {}

kj::Promise<ObjectResponse> ObjectStore::request(kj::HttpMethod method, std::string key,
    std::string bytes, bool sign) {
  return send({method, std::move(key), std::move(bytes), sign});
}

std::string ObjectStoreStats::json() const {
  return "{\"requests\":" + std::to_string(requests) + ",\"retries\":" + std::to_string(retries) +
      ",\"retries503\":" + std::to_string(retries503) + ",\"connectTimeouts\":" + std::to_string(connectTimeouts) +
      ",\"readTimeouts\":" + std::to_string(readTimeouts) + ",\"failures\":" + std::to_string(failures) +
      ",\"createsReadBack\":" + std::to_string(createsReadBack) + ",\"createsConfirmed\":" + std::to_string(createsConfirmed) + ",\"createsFoundOther\":" + std::to_string(createsFoundOther) +
      ",\"createsUnknown\":" + std::to_string(createsUnknown) + ",\"connections\":" + connections.json() +
      ",\"heartbeatConnections\":" + heartbeatConnections.json() + "}";
}

kj::Exception ObjectStore::sanitized(const kj::Exception& error) {
  // Presigned URLs contain an access-key identifier. Never propagate a KJ HTTP diagnostic containing that URL into logs
  // or status endpoints: only this client's own words.
  const bool overloaded = error.getType() == kj::Exception::Type::OVERLOADED;
  const auto description = error.getDescription();
  kj::StringPtr message = overloaded ? "object store request timeout" : "object store request failed";
  if (overloaded && description.startsWith("object store request timeout (")) message = description;
  auto result = storageFailure(overloaded ? kj::Exception::Type::OVERLOADED : kj::Exception::Type::FAILED,
      kj::str(message));
  KJ_IF_SOME(detail, error.getDetail(S3_REQUEST_DETAIL)) {
    result.setDetail(S3_REQUEST_DETAIL, kj::heapArray(detail));
  } else {
    result.setDetail(S3_REQUEST_DETAIL, kj::heapArray(requestFailureCategory(error).asBytes()));
  }
  KJ_IF_SOME(detail, error.getDetail(S3_HTTP_DETAIL)) {
    result.setDetail(S3_HTTP_DETAIL, kj::heapArray(detail));
  }
  return result;
}

kj::TimePoint ObjectStore::recoveryDeadline(bool create) const {
  const auto now = timer.now();
  if (settings.operationTimeoutMs != 0) return now + settings.operationTimeoutMs * kj::MILLISECONDS;
  // Leave room for read-back and at least one replay, including a full create answer wait and the backoff.
  const auto connectionAndAnswer = int64_t{settings.connectTimeoutMs} +
      (create ? settings.createTimeoutMs : settings.readTimeoutMs);
  const auto backoff = int64_t{settings.max503Retries} * settings.retryMaxBackoffMs;
  return now + std::max(int64_t{30000}, 2 * connectionAndAnswer + backoff) * kj::MILLISECONDS;
}

kj::Promise<bool> ObjectStore::waitToRetryTransient(uint32_t retries, kj::TimePoint deadline) {
  if (retries >= settings.max503Retries) co_return false;
  const auto capMs = std::min(settings.retryMaxBackoffMs, settings.retryInitialBackoffMs << retries);
  thread_local std::mt19937 random(std::random_device{}());
  const auto delay = std::uniform_int_distribution<uint32_t>((capMs + 1) / 2, capMs)(random) * kj::MILLISECONDS;
  const auto wake = timer.now() + delay;
  if (wake >= deadline) co_return false;
  co_await timer.atTime(wake);
  co_return timer.now() < deadline;
}

kj::Promise<ObjectResponse> ObjectStore::send(Call call, kj::Maybe<kj::TimePoint> deadline) {
  KJ_REQUIRE(safeKey(call.key), "invalid object key");
  if (settings.backend == "directory") co_return co_await exchange(call, deadline);
  const bool read = call.method == kj::HttpMethod::GET || call.method == kj::HttpMethod::HEAD;
  bool fresh = false, retriedTransport = false;
  uint32_t transientRetries = 0;
  std::optional<ObjectResponse> lastTransient;
  while (true) {
    ++statistics.requests;
    kj::Maybe<kj::Exception> failure;
    ObjectResponse response{};
    try {
      response = co_await exchange(call, deadline, fresh);
    } catch (...) {
      failure = kj::getCaughtExceptionAsKj();
    }
    KJ_IF_SOME(error, failure) {
      if (error.getType() != kj::Exception::Type::OVERLOADED) ++statistics.failures;
      if (expired(timer, deadline) && lastTransient && error.getDetail(S3_HTTP_DETAIL) == kj::none)
        co_return std::move(*lastTransient);
      if (!read || retriedTransport || expired(timer, deadline)) {
        auto clean = sanitized(error);
        if ((!call.query.empty() || !call.encodedSuffix.empty()) && error.getDetail(S3_WRITE_STARTED_DETAIL) != kj::none)
          markWriteOutcomeUnknown(clean);
        kj::throwFatalException(kj::mv(clean));
      }
      retriedTransport = true;
      fresh = true;
      ++statistics.retries;
      continue;
    }
    // Only reads can be replayed here. Conditional creates reconcile their
    // own outcome, and the writer decides whether to issue a new write.
    if (!read || !transientStoreStatus(response.status)) co_return response;
    if (deadline == kj::none) deadline = recoveryDeadline();
    if (!(co_await waitToRetryTransient(transientRetries, KJ_ASSERT_NONNULL(deadline)))) co_return response;
    if (response.status == 503) ++statistics.retries503;
    lastTransient = std::move(response);
    fresh = false;
    ++transientRetries;
    ++statistics.retries;
  }
}

kj::Maybe<kj::Own<ObjectStore::Connection>> ObjectStore::takeKept(Lane& lane, uint32_t maxIdleMs) {
  closeExpired(lane);
  auto& counts = *lane.counts;
  const auto now = clockNow();
  while (!lane.idle.empty()) {
    // The newest is too old for this request: a new connection (the older ones are older still).
    if (now - lane.idle.back()->idleSince > maxIdleMs * kj::MILLISECONDS) return kj::none;
    auto connection = kj::mv(lane.idle.back());
    lane.idle.pop_back();
    --counts.idle;
    if (stillOpen(*connection->stream)) return kj::mv(connection);
    ++counts.closedByPeer;
  }
  return kj::none;
}

void ObjectStore::closeExpired(Lane& lane) {
  const auto now = clockNow();
  while (!lane.idle.empty() && now - lane.idle.front()->idleSince >= settings.idleConnectionMs * kj::MILLISECONDS) {
    lane.idle.pop_front();
    --lane.counts->idle;
    ++lane.counts->closedIdle;
  }
}

void ObjectStore::keep(Lane& lane, kj::Own<Connection> connection) {
  closeExpired(lane);
  if (lane.idle.size() >= lane.keep) {
    lane.idle.pop_front();
    --lane.counts->idle;
    ++lane.counts->closedOverCap;
  }
  if (lane.keep == 0) {
    ++lane.counts->closedOverCap;
    return;
  }
  connection->idleSince = clockNow();
  lane.idle.push_back(kj::mv(connection));
  ++lane.counts->idle;
  if (!lane.sweeping) {
    lane.sweeping = true;
    lane.sweep = sweepKept(lane).eagerlyEvaluate(nullptr);
  }
}

// Closes the kept connections as they pass idleConnectionMs, while the lane keeps any.
kj::Promise<void> ObjectStore::sweepKept(Lane& lane) {
  const auto limit = settings.idleConnectionMs * kj::MILLISECONDS;
  while (!lane.idle.empty()) {
    const auto age = clockNow() - lane.idle.front()->idleSince;
    if (age < limit) co_await timer.afterDelay(limit - age);
    closeExpired(lane);
  }
  lane.sweeping = false;
}

kj::Promise<ObjectResponse> ObjectStore::exchange(const Call& call, kj::Maybe<kj::TimePoint> deadline, bool fresh) {
  const auto method = call.method;
  const auto& key = call.key;
  const auto& bytes = call.bytes;
  if (settings.backend == "directory") {
    KJ_REQUIRE(call.query.empty() && !call.ifNoneMatch, "the object directory backend keeps no cluster state");
    const auto path = settings.directory / key;
    if (method == kj::HttpMethod::PUT) {
      std::filesystem::create_directories(path.parent_path());
      const auto temporary = path.string() + ".tmp";
      std::ofstream file(temporary, std::ios::binary | std::ios::trunc);
      file.write(bytes.data(), bytes.size());
      file.close();
      KJ_REQUIRE(file.good(), "object directory write failed");
      std::filesystem::rename(temporary, path);
      co_return ObjectResponse{200, {}};
    }
    if (!std::filesystem::is_regular_file(path)) co_return ObjectResponse{404, {}};
    if (method == kj::HttpMethod::HEAD) co_return ObjectResponse{200, {}};
    KJ_REQUIRE(method == kj::HttpMethod::GET, "unsupported directory operation");
    std::ifstream file(path, std::ios::binary);
    std::ostringstream output;
    output << file.rdbuf();
    KJ_REQUIRE(file.good() || file.eof(), "object directory read failed");
    co_return ObjectResponse{200, output.str()};
  }

  const std::string host = settings.endpoint.substr(7);
  std::string path = '/' + settings.bucket + (key.empty() ? "" : '/' + key);
  path += call.encodedSuffix;
  const std::string payloadHash = call.payloadSha256.empty() ? objectSha256(bytes) : call.payloadSha256;
  kj::HttpHeaders headers(*table);
  headers.setPtr(kj::HttpHeaderId::HOST, host.c_str());
  if (call.ifNoneMatch) headers.setPtr(ifNoneMatchHeader, "*");
  if (!call.ifNoneMatchTag.empty()) headers.setPtr(ifNoneMatchHeader, call.ifNoneMatchTag.c_str());
  std::string md5;
  if (call.contentMd5) {
    unsigned char digest[16];
    unsigned int size = 0;
    KJ_REQUIRE(EVP_Digest(bytes.data(), bytes.size(), digest, &size, EVP_md5(), nullptr) == 1 && size == 16,
        "Content-MD5 failed");
    md5.resize(4 * ((sizeof(digest) + 2) / 3));
    EVP_EncodeBlock(reinterpret_cast<unsigned char*>(md5.data()), digest, sizeof(digest));
    headers.setPtr(contentMd5Header, md5.c_str());
  }
  std::string range;
  if (!call.ifMatchTag.empty()) {
    range = "bytes=" + std::to_string(call.rangeStart) + "-" + std::to_string(call.rangeEnd);
    headers.setPtr(kj::HttpHeaderId::RANGE, range.c_str());
    headers.setPtr(ifMatchHeader, call.ifMatchTag.c_str());
  }
  std::string timestamp, authorization;
  // The query in canonical order (names and values encoded, sorted by name): the signature covers it.
  std::vector<std::pair<std::string, std::string>> parameters;
  for (const auto& [name, value] : call.query) parameters.emplace_back(encode(name), encode(value));
  // SeaweedFS 3.97 incorrectly requires Write during header-signature
  // verification even for GET/HEAD. Its SigV4 query verifier checks Read.
  // Reads are presigned the standard way (only host signed, UNSIGNED-PAYLOAD): SeaweedFS 4.48 refuses a presigned
  // read that also signs x-amz-content-sha256 and x-amz-date (SignatureDoesNotMatch), which 3.97 accepted. Writes
  // keep the real payload signature in the Authorization header.
  const bool read = method == kj::HttpMethod::GET || method == kj::HttpMethod::HEAD;
  std::string query, signature;
  auto joined = [&]() {
    std::sort(parameters.begin(), parameters.end());
    std::string result;
    for (const auto& [name, value] : parameters) result += (result.empty() ? "" : "&") + name + '=' + value;
    return result;
  };
  if (call.sign) {
    std::time_t now = std::time(nullptr);
    std::tm utc;
    gmtime_r(&now, &utc);
    char formatted[17];
    std::strftime(formatted, sizeof(formatted), "%Y%m%dT%H%M%SZ", &utc);
    timestamp = formatted;
    const auto day = timestamp.substr(0, 8);
    const auto scope = day + '/' + settings.region + "/s3/aws4_request";
    const std::string signedHeaders = read ? "host" : "host;x-amz-content-sha256;x-amz-date";
    if (read) {
      parameters.emplace_back("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
      parameters.emplace_back("X-Amz-Credential", encode(settings.accessKey + '/' + scope));
      parameters.emplace_back("X-Amz-Date", timestamp);
      parameters.emplace_back("X-Amz-Expires", "60");
      parameters.emplace_back("X-Amz-SignedHeaders", encode(signedHeaders));
    }
    query = joined();
    const auto canonical = read
        ? std::string(kj::str(method).cStr()) + '\n' + path + '\n' + query + "\nhost:" + host + "\n\nhost\nUNSIGNED-PAYLOAD"
        : std::string(kj::str(method).cStr()) + '\n' + path + '\n' + query + '\n' +
          "host:" + host + "\nx-amz-content-sha256:" + payloadHash + "\nx-amz-date:" + timestamp +
          "\n\n" + signedHeaders + '\n' + payloadHash;
    const auto stringToSign = "AWS4-HMAC-SHA256\n" + timestamp + '\n' + scope + '\n' + objectSha256(canonical);
    auto signingKey = hmac(hmac(hmac(hmac("AWS4" + settings.secretKey, day), settings.region), "s3"), "aws4_request");
    auto digest = hmac(signingKey, stringToSign);
    signature = hex(reinterpret_cast<const unsigned char*>(digest.data()), digest.size());
    if (read) {
      query += "&X-Amz-Signature=" + signature;
    } else {
      authorization = "AWS4-HMAC-SHA256 Credential=" + settings.accessKey + '/' + scope +
          ", SignedHeaders=" + signedHeaders + ", Signature=" + signature;
      headers.setPtr(dateHeader, timestamp.c_str());
      headers.setPtr(hashHeader, payloadHash.c_str());
      headers.setPtr(authorizationHeader, authorization.c_str());
    }
  } else {
    query = joined();
  }
  // A kept connection of the call's lane (an overwrite or a create: only one used within writeIdleConnectionMs), else
  // a new one established within connectTimeoutMs; then every write of the request's body and every read of the
  // answer's within readTimeoutMs of the one before, and the answer itself within readTimeoutMs -- a create's within
  // createTimeoutMs.
  const auto target = path + (query.empty() ? "" : '?' + query);
  if (expired(timer, deadline)) kj::throwFatalException(operationTimeout());
  auto& lane = lanes[static_cast<size_t>(call.lane)];
  auto& counts = *lane.counts;
  const bool write = method == kj::HttpMethod::PUT || method == kj::HttpMethod::POST;
  kj::Own<Connection> connection;
  // From the request on, the connection is the request's until its whole answer is read: a failure, a timeout or a
  // cancellation closes it.
  struct Hold {
    ObjectStoreConnections& counts;
    kj::Own<Connection>& connection;
    bool held = false;
    ~Hold() {
      if (!held) return;
      --counts.inUse;
      if (connection.get() != nullptr) {
        ++counts.discardedOnError;
        processDiscarded.fetch_add(1, std::memory_order_relaxed);
        connection = nullptr;
      }
    }
  } hold{counts, connection};
  // Declared after `hold`, in this order: the body writer and the answer go before the client they use, the client
  // before the stream (`connection`) it uses.
  kj::Own<kj::HttpClient> client;
  kj::Maybe<kj::HttpClient::Request> sent;
  bool reused = false;
  if (!fresh) {
    KJ_IF_SOME(kept, takeKept(lane, write ? settings.writeIdleConnectionMs : settings.idleConnectionMs)) {
      connection = kj::mv(kept);
      reused = true;
    }
  }
  if (!reused) {
    auto stream = co_await within(timer, deadline, settings.connectTimeoutMs, [](kj::Network& network, std::string host)
        -> kj::Promise<kj::Own<kj::AsyncIoStream>> {
      auto address = co_await network.parseAddress(host.c_str(), 80);
      co_return co_await address->connect();
    }(network, host), statistics.connectTimeouts, "connect");
    connection = kj::heap<Connection>();
    connection->stream = kj::mv(stream);
    ++counts.created;
    processCreated.fetch_add(1, std::memory_order_relaxed);
  }
  client = kj::newHttpClient(*table, *connection->stream);
  sent = client->request(method, target.c_str(), headers, bytes.size());
  if (reused) {
    ++counts.reused;
    processReused.fetch_add(1, std::memory_order_relaxed);
  }
  ++counts.inUse;
  hold.held = true;
  auto& request = KJ_ASSERT_NONNULL(sent);
  ObjectResponse result{};
  bool closeAnswer = false;
  kj::Maybe<kj::Exception> failure;
  try {
    constexpr size_t CHUNK = 64 * 1024;
    for (size_t at = 0; at < bytes.size(); at += CHUNK) {
      co_await within(timer, deadline, settings.readTimeoutMs,
          request.body->write(kj::arrayPtr(bytes.data() + at, std::min(CHUNK, bytes.size() - at)).asBytes()),
          statistics.readTimeouts, "write");
    }
    request.body = nullptr;
    auto response = co_await within(timer, deadline, call.ifNoneMatch ? settings.createTimeoutMs : settings.readTimeoutMs,
        kj::mv(request.response), statistics.readTimeouts, "answer");
    result.status = response.statusCode;
    uint64_t date = 0, lastModified = 0;
    KJ_IF_SOME(value, response.headers->get(kj::HttpHeaderId::DATE)) {
      date = httpDateUnixMs(std::string_view(value.begin(), value.size()));
    }
    // Before anything else sees the answer: a lease judged after it judges it with this answer's time.
    if (settings.storeTime) settings.storeTime->answered(leaseClockMs(), date);
    KJ_IF_SOME(value, response.headers->get(lastModifiedHeader)) {
      lastModified = httpDateUnixMs(std::string_view(value.begin(), value.size()));
    }
    KJ_IF_SOME(value, response.headers->get(kj::HttpHeaderId::CONNECTION)) {
      std::string tokens(value.begin(), value.size());
      std::transform(tokens.begin(), tokens.end(), tokens.begin(), [](unsigned char c) { return std::tolower(c); });
      closeAnswer = tokens.find("close") != std::string::npos;
    }
    if (!range.empty() && response.statusCode == 206) {
      auto value = KJ_REQUIRE_NONNULL(response.headers->get(kj::HttpHeaderId::CONTENT_RANGE));
      std::string_view actual(value.begin(), value.size());
      const auto expected = "bytes " + range.substr(6) + "/";
      KJ_REQUIRE(actual.starts_with(expected), "wrong Content-Range");
      actual.remove_prefix(expected.size());
      uint64_t length = 0;
      auto parsed = std::from_chars(actual.data(), actual.data() + actual.size(), length);
      KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == actual.data() + actual.size() &&
          length > call.rangeEnd, "invalid Content-Range size");
    }
    if (call.headLength != nullptr) {
      *call.headLength = std::nullopt;
      KJ_IF_SOME(value, response.headers->get(kj::HttpHeaderId::CONTENT_LENGTH)) {
        uint64_t length = 0;
        const auto parsed = std::from_chars(value.begin(), value.end(), length);
        if (parsed.ec == std::errc{} && parsed.ptr == value.end()) *call.headLength = length;
      }
    }
    std::string body;
    std::string buffer(CHUNK, '\0');
    while (true) {
      const size_t read = co_await within(timer, deadline, settings.readTimeoutMs,
          response.body->tryRead(buffer.data(), 1, buffer.size()), statistics.readTimeouts, "read");
      if (read == 0) break;
      body.append(buffer.data(), read);
      KJ_REQUIRE(body.size() <= 64 * 1024 * 1024, "object store answer larger than 64 MiB");
    }
    response.body = nullptr;
    std::string etag;
    KJ_IF_SOME(value, response.headers->get(etagHeader)) {
      etag.assign(value.begin(), value.size());
    }
    result = ObjectResponse{response.statusCode, std::move(body), date, lastModified, std::move(etag)};
  } catch (...) {
    failure = kj::getCaughtExceptionAsKj();
  }
  KJ_IF_SOME(error, failure) {
    // Connection setup failed before this block. Once a mutation has been sent, a lost answer
    // can hide an applied write; an explicit non-transient refusal cannot.
    if ((write || method == kj::HttpMethod::DELETE) &&
        (result.status == 0 || (result.status >= 200 && result.status < 300) || transientStoreStatus(result.status))) {
      error.setDetail(S3_WRITE_STARTED_DETAIL, kj::heapArray<kj::byte>(0));
    }
    // A connection can fail partway through the response body. Keep the status already received.
    if (result.status != 0) setHttpFailure(error, result.status);
    if (reused && error.getType() != kj::Exception::Type::OVERLOADED) ++(write ? counts.reusedWriteFailures : counts.reusedReadFailures);
    sent = kj::none;
    client = nullptr;
    kj::throwFatalException(kj::mv(error));
  }
  // The client goes before the stream is kept: nothing reads the connection while it waits.
  sent = kj::none;
  client = nullptr;
  // A request with a body the store refused may have left part of the body unread on the connection.
  if (!bytes.empty() && (result.status < 200 || result.status >= 300)) closeAnswer = true;
  if (closeAnswer) {
    ++counts.closedByAnswer;
    connection = nullptr;
  } else {
    keep(lane, kj::mv(connection));
  }
  co_return result;
}

kj::Promise<ObjectResponse> ObjectStore::checkedHead(
    const std::string& key, std::optional<uint64_t>* length) {
  Call call{kj::HttpMethod::HEAD, key, ""};
  call.headLength = length;
  auto response = co_await send(std::move(call));
  if (response.status != 200 && response.status != 404) failHttp("object HEAD failed: ", response);
  if (response.status == 404 && settings.backend == "s3") {
    // HEAD has no error body. A missing bucket gives the same status.
    // In byte order the exact key precedes any longer name with this prefix.
    requireStorage(!key.empty(), "bucket HEAD failed");
    ListingProgress progress;
    std::string token;
    do {
      auto page = co_await listPage(key, 1, std::move(token));
      progress.advance(page.nextToken);
      if (!page.objects.empty()) {
        requireStorage(page.objects.front().key != key, "object appeared during metadata lookup");
        break;
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
  }
  co_return response;
}

kj::Promise<bool> ObjectStore::exists(std::string key) {
  auto response = co_await checkedHead(key);
  co_return response.status == 200;
}
kj::Promise<std::optional<uint64_t>> ObjectStore::headSize(std::string key) {
  KJ_REQUIRE(settings.backend == "s3", "object length HEAD requires the S3 backend");
  KJ_REQUIRE(!key.empty(), "object length HEAD needs a key");
  std::optional<uint64_t> length;
  auto response = co_await checkedHead(key, &length);
  if (response.status == 404) co_return std::nullopt;
  requireStorage(length.has_value(), "object HEAD did not provide a valid Content-Length");
  co_return length;
}
kj::Promise<std::optional<ListedObject>> ObjectStore::headObject(std::string key) {
  KJ_REQUIRE(settings.backend == "s3" && !key.empty(), "object metadata requires an S3 key");
  std::optional<uint64_t> length;
  auto response = co_await checkedHead(key, &length);
  if (response.status == 404) co_return std::nullopt;
  requireStorage(length.has_value() && strongETag(response.etag), "missing object size or strong ETag");
  co_return ListedObject{std::move(key), response.lastModifiedUnixMs, std::move(response.etag),
      *length, response.dateUnixMs};
}

kj::Promise<ObjectResponse> ObjectStore::getRange(
    std::string key, uint64_t offset, uint64_t size, std::string etag) {
  KJ_REQUIRE(settings.backend == "s3" && !key.empty() && strongETag(etag), "range needs a strong ETag");
  KJ_REQUIRE(size > 0 && size <= 64 * 1024 * 1024 && offset <= UINT64_MAX - size, "invalid object range");
  Call call{kj::HttpMethod::GET, std::move(key), ""};
  call.rangeStart = offset;
  call.rangeEnd = offset + size - 1;
  call.ifMatchTag = etag;
  auto response = co_await send(std::move(call));
  if (response.status != 206) failHttp("object range failed: ", response);
  requireStorage(response.etag == etag && response.bytes.size() == size, "object changed or range incomplete");
  co_return response;
}

kj::Promise<CreateResult> ObjectStore::createOnce(std::string key, std::string bytes) {
  KJ_REQUIRE(settings.backend == "s3" && stateKey(key, false), "expected S3 state key");
  Call call{kj::HttpMethod::PUT, std::move(key), std::move(bytes), true, {}, true};
  // Unlike create(), do not replay even after a failed read-back. The
  // caller owns the lease and must decide whether another request may go out.
  ++statistics.requests;
  ObjectResponse response{};
  try {
    response = co_await exchange(call, kj::none);
  } catch (...) {
    auto cause = kj::getCaughtExceptionAsKj();
    if (cause.getType() != kj::Exception::Type::OVERLOADED) ++statistics.failures;
    auto error = sanitized(cause);
    if (cause.getDetail(S3_WRITE_STARTED_DETAIL) != kj::none) markWriteOutcomeUnknown(error);
    kj::throwFatalException(kj::mv(error));
  }
  if ((response.status == 200 && !trimXml(response.bytes).empty()) ||
      (response.status != 200 && response.status != 409 && response.status != 412))
    mutationFailure("object create failed: ", response);
  co_return CreateResult{response.status == 200, response.status, response.dateUnixMs};
}

kj::Promise<std::string> ObjectStore::beginMultipart(std::string key) {
  KJ_REQUIRE(settings.backend == "s3" && stateKey(key, false), "expected S3 state key");
  Call call{kj::HttpMethod::POST, key, "", true, {{"uploads", ""}}};
  auto response = co_await send(std::move(call));
  if (response.status != 200) mutationFailure("multipart initiation failed: ", response);
  co_return uploadResult(response, "InitiateMultipartUploadResult", settings.bucket, key, "UploadId");
}

kj::Promise<std::string> ObjectStore::uploadPart(
    std::string key, std::string uploadId, uint32_t number, std::string bytes) {
  KJ_REQUIRE(settings.backend == "s3" && stateKey(key, false) && !uploadId.empty(), "expected S3 upload");
  KJ_REQUIRE(number > 0 && number <= 10000, "invalid part number");
  Call call{kj::HttpMethod::PUT, std::move(key), std::move(bytes), true,
      {{"partNumber", std::to_string(number)}, {"uploadId", std::move(uploadId)}}};
  auto response = co_await send(std::move(call));
  if (response.status != 200 || !trimXml(response.bytes).empty() || !strongETag(response.etag))
    mutationFailure("multipart part failed: ", response);
  co_return std::move(response.etag);
}

kj::Promise<void> ObjectStore::completeMultipart(
    std::string key, std::string uploadId, std::vector<std::string> etags) {
  KJ_REQUIRE(settings.backend == "s3" && stateKey(key, false) && !uploadId.empty(), "expected S3 upload");
  KJ_REQUIRE(!etags.empty() && etags.size() <= 10000, "invalid part count");
  std::string xml = "<CompleteMultipartUpload>";
  for (size_t i = 0; i < etags.size(); ++i) {
    KJ_REQUIRE(strongETag(etags[i]), "expected part ETag");
    xml += "<Part><PartNumber>" + std::to_string(i + 1) + "</PartNumber><ETag>";
    for (char c : etags[i]) {
      if (c == '&') xml += "&amp;";
      else if (c == '<') xml += "&lt;";
      else if (c == '>') xml += "&gt;";
      else xml += c;
    }
    xml += "</ETag></Part>";
  }
  xml += "</CompleteMultipartUpload>";
  Call call{kj::HttpMethod::POST, key, std::move(xml), true, {{"uploadId", std::move(uploadId)}}};
  call.ifNoneMatch = true;
  auto response = co_await send(std::move(call));
  if (response.status == 409 || response.status == 412) {
    // Neither answer confirms this upload. The caller must probe the key.
    auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("multipart create conflict"));
    error.setDetail(WRITE_CONFLICT_DETAIL, kj::heapArray<kj::byte>(0));
    setHttpFailure(error, response.status, errorCode(response.bytes));
    kj::throwFatalException(kj::mv(error));
  }
  if (response.status != 200) mutationFailure("multipart completion failed: ", response);
  // S3 can send 200 before finalizing, followed by an XML error.
  uploadResult(response, "CompleteMultipartUploadResult", settings.bucket, key, "ETag");
}

kj::Promise<bool> ObjectStore::abortMultipart(std::string key, std::string uploadId) {
  KJ_REQUIRE(settings.backend == "s3" && !uploadId.empty(), "expected S3 upload");
  std::string suffix;
  if (!stateKey(key, false)) {
    // Purge can receive a future name from multipart discovery. Validate
    // its state directory, then encode the remainder just like a listed DELETE.
    auto slash = listedNamespace(key);
    suffix = listedSuffix(std::string_view(key).substr(slash + 1));
    key.resize(slash);
  }
  Call call{kj::HttpMethod::DELETE, std::move(key), "", true, {{"uploadId", std::move(uploadId)}}};
  call.encodedSuffix = std::move(suffix);
  auto response = co_await send(std::move(call));
  if (response.status == 404 && errorCode(response.bytes) == "NoSuchUpload") co_return false;
  if (response.status != 204) mutationFailure("multipart abort failed: ", response);
  co_return true;
}

kj::Promise<MultipartPage> ObjectStore::listMultipartPage(
    std::string prefix, std::string keyMarker, std::string uploadIdMarker, uint32_t maxUploads) {
  KJ_REQUIRE(settings.backend == "s3" && stateKey(prefix, true), "expected S3 state prefix");
  KJ_REQUIRE(keyMarker.empty() == uploadIdMarker.empty() && (keyMarker.empty() || keyMarker.starts_with(prefix)),
      "multipart listing requires both markers within the prefix");
  KJ_REQUIRE(maxUploads >= 1 && maxUploads <= 1000, "a multipart page holds 1 to 1000 uploads");
  Call call{kj::HttpMethod::GET, "", "", true, {{"uploads", ""}, {"prefix", prefix}}};
  if (maxUploads != 1000) call.query.emplace_back("max-uploads", std::to_string(maxUploads));
  if (!keyMarker.empty()) {
    call.query.emplace_back("key-marker", keyMarker);
    call.query.emplace_back("upload-id-marker", uploadIdMarker);
  }
  auto response = co_await send(std::move(call));
  if (response.status != 200) failHttp("multipart listing failed: ", response);
  MultipartPage page{};
  page.dateUnixMs = response.dateUnixMs;
  MultipartUpload item{};
  std::string truncated, initiated;
  std::set<std::string> ids;
  ResponseEchoes echoes;
  readResult(response.bytes, "ListMultipartUploadsResult", [&](size_t depth, auto parent, auto name, auto text) {
    if (depth == 2 && parent == "Upload") {
      if (name == "Key") takeField(item.key, text);
      if (name == "UploadId") takeField(item.uploadId, text);
      if (name == "Initiated") takeField(initiated, text);
    } else if (depth == 1) {
      if (name == "IsTruncated") takeField(truncated, text);
      requireStorage(name != "CommonPrefixes", "grouped multipart listing without a delimiter");
      if (name == "Prefix") echoes.check(name, text, prefix);
      if (name == "Bucket") echoes.check(name, text, settings.bucket);
      if (name == "Delimiter") echoes.check(name, text, "");
      if (name == "KeyMarker") echoes.check(name, text, keyMarker);
      if (name == "UploadIdMarker") echoes.check(name, text, uploadIdMarker);
      if (name == "NextKeyMarker" && !text.empty()) takeField(page.nextKey, text);
      if (name == "NextUploadIdMarker" && !text.empty()) takeField(page.nextUploadId, text);
      if (name != "Upload") return;
      item.initiatedUnixMs = isoTimeUnixMs(initiated);
      // The marker pair sent is opaque too: an entry is judged by the page alone, never by its place after the pair.
      requireStorage(page.uploads.size() < maxUploads && item.key.starts_with(prefix) && !item.uploadId.empty() &&
          item.initiatedUnixMs, "invalid multipart entry");
      if (!page.uploads.empty()) {
        const auto& last = page.uploads.back();
        // Keys in byte order. The ids of one key come in the store's own order (RustFS 1.0.7 sorts them by id, not
        // by initiation time); the marker pair continues in that order and is opaque.
        requireStorage(last.key <= item.key, "unordered multipart entry");
        if (last.key != item.key) ids.clear();
      }
      requireStorage(ids.insert(item.uploadId).second, "duplicate multipart upload");
      page.uploads.push_back(std::move(item));
      item = {};
      initiated.clear();
    }
  });
  requireStorage(truncated == "true" || truncated == "false", "incomplete multipart listing");
  if (truncated == "true") {
    // The returned pair is an opaque cursor (decision 41): a complete pair within the prefix, other than the one sent,
    // passed back as it came. It may end an empty page, need not name the page's last upload and may sort before the
    // pair sent; the caller's guard refuses a pair seen before, and nothing acts on the upload a pair names.
    requireStorage(page.nextKey.starts_with(prefix) && !page.nextUploadId.empty() &&
        (page.nextKey != keyMarker || page.nextUploadId != uploadIdMarker), "invalid multipart continuation");
  } else {
    page.nextKey.clear();
    page.nextUploadId.clear();
  }
  co_return page;
}

kj::Promise<ObjectResponse> ObjectStore::probe(kj::HttpMethod method, std::string key,
    std::vector<std::pair<std::string, std::string>> query, std::string bytes, std::string listedKey, bool contentMd5) {
  KJ_REQUIRE(settings.backend == "s3", "the object directory backend keeps no cluster state");
  Call call{method, std::move(key), std::move(bytes), true, std::move(query)};
  call.contentMd5 = contentMd5;
  if (!listedKey.empty()) {
    KJ_REQUIRE(call.key.ends_with('/') && stateKey(call.key, true) && listedKey.starts_with(call.key) &&
        listedKey.size() > call.key.size(), "expected a listed key in a data or check directory");
    // The check also sends literal names in a directory of its own below check/, which no sweep of unregistered data
    // directories reaches.
    if (!call.key.starts_with("check/")) listedNamespace(call.key);
    call.encodedSuffix = listedSuffix(std::string_view(listedKey).substr(call.key.size()));
    call.key.pop_back();
  }
  co_return co_await send(std::move(call));
}

kj::Promise<ObjectResponse> ObjectStore::put(std::string key, std::string bytes, ObjectStoreLane lane) {
  Call call{kj::HttpMethod::PUT, std::move(key), std::move(bytes), true};
  call.lane = lane;
  auto response = co_await send(std::move(call));
  if (response.status != 200) failHttp("object PUT failed: ", response);
  co_return response;
}
kj::Promise<ObjectResponse> ObjectStore::get(std::string key) {
  return request(kj::HttpMethod::GET, std::move(key));
}

bool ObjectStore::strongETag(std::string_view tag) {
  return tag.size() >= 2 && tag.front() == '"' && tag.back() == '"' &&
      std::all_of(tag.begin() + 1, tag.end() - 1, [](unsigned char c) {
        return c > 32 && c < 127 && c != '"';
      });
}

kj::Promise<ObjectResponse> ObjectStore::getIfChanged(std::string key, std::string etag) {
  KJ_REQUIRE(strongETag(etag), "conditional read requires a single strong ETag");
  Call call{kj::HttpMethod::GET, std::move(key), {}, true};
  call.ifNoneMatchTag = std::move(etag);
  return send(std::move(call));
}

kj::Promise<CreateResult> ObjectStore::create(std::string key, std::string bytes, std::string payloadSha256) {
  KJ_REQUIRE(settings.backend == "s3", "the object directory backend keeps no cluster state");
  KJ_REQUIRE(!key.empty(), "create needs a key");
  KJ_REQUIRE(safeKey(key), "invalid object key");
  const Call call{kj::HttpMethod::PUT, key, std::move(bytes), true, {}, true, nullptr, std::move(payloadSha256)};
  // A lost reply already had a read-back and one replay before HTTP backoff was added. Keep their phase budgets.
  kj::Maybe<kj::TimePoint> deadline;
  uint32_t attempts = 0, transientRetries = 0;
  bool retriedTransport = false, saw503 = false;
  bool outcomeUnknown = false;
  std::optional<ObjectResponse> lastTransient;
  try {
    while (true) {
      ++attempts;
      ++statistics.requests;
      kj::Maybe<kj::Exception> failure;
      ObjectResponse response{};
      try {
        response = co_await exchange(call, deadline, attempts > 1);
      } catch (...) {
        failure = kj::getCaughtExceptionAsKj();
      }
      const bool retryable = transientStoreStatus(response.status);
      KJ_IF_SOME(error, failure) {
        outcomeUnknown |= error.getDetail(S3_WRITE_STARTED_DETAIL) != kj::none;
      }
      outcomeUnknown |= retryable;
      saw503 = saw503 || response.status == 503;
      KJ_IF_SOME(error, failure) {
        if (error.getType() != kj::Exception::Type::OVERLOADED) ++statistics.failures;
      } else {
        if (response.status == 200) co_return CreateResult{true, 200, response.dateUnixMs, attempts > 1, attempts - 1};
        if (!retryable) {
          if (response.status != 412 && response.status != 409) failHttp("object create failed: ", response);
          if (attempts == 1) co_return CreateResult{false, response.status, response.dateUnixMs};
        }
      }

      // A transient failure can follow a committed create. Read the key before any replay.
      if (retryable && deadline == kj::none) deadline = recoveryDeadline(true);
      if (!expired(timer, deadline)) {
        ++statistics.createsReadBack;
        ObjectResponse back;
        try {
          back = co_await send({kj::HttpMethod::GET, key, ""}, deadline);
        } catch (kj::Exception& error) {
          ++statistics.createsUnknown;
          if (expired(timer, deadline) && error.getDetail(S3_HTTP_DETAIL) == kj::none) {
            if (retryable) failHttp("object create failed: ", response);
            if (lastTransient) failHttp("object create failed: ", *lastTransient);
          }
          error.setDetail(S3_READ_BACK_DETAIL, kj::heapArray<kj::byte>(0));
          throw;
        }
        if (back.status == 200) {
          const bool own = back.bytes == call.bytes;
          ++(own ? statistics.createsConfirmed : statistics.createsFoundOther);
          co_return CreateResult{own, own ? 200u : 412u, back.dateUnixMs, true, attempts - 1,
              own && saw503};
        }
        if (back.status != 404) {
          ++statistics.createsUnknown;
          failHttp("object store read failed: ", back, true);
        }
        // A transport failure or a gateway's 5xx can race a PUT still running at
        // the store. A 404 permits the existing conditional replay, but does not
        // prove that the earlier PUT cannot finish after this read.
        if (retryable && (co_await waitToRetryTransient(transientRetries, KJ_ASSERT_NONNULL(deadline)))) {
          if (response.status == 503) ++statistics.retries503;
          lastTransient = std::move(response);
          ++transientRetries;
          ++statistics.retries;
          continue;
        }
        if (failure != kj::none && !retriedTransport && !expired(timer, deadline)) {
          retriedTransport = true;
          ++statistics.retries;
          continue;
        }
      }
      ++statistics.createsUnknown;
      if (retryable) failHttp("object create failed: ", response);
      KJ_IF_SOME(error, failure) {
        if (expired(timer, deadline) && lastTransient && error.getDetail(S3_HTTP_DETAIL) == kj::none)
          failHttp("object create failed: ", *lastTransient);
        kj::throwFatalException(sanitized(error));
      }
      failHttp("object create failed: the key is absent after a conflicting answer, ", response);
    }
  } catch (kj::Exception& error) {
    if (outcomeUnknown) markWriteOutcomeUnknown(error);
    if (attempts > 1) error.setDetail(S3_CREATE_RETRIES_DETAIL, kj::heapArray(kj::str(attempts - 1).asBytes()));
    throw;
  }
}

kj::Promise<bool> ObjectStore::hasAny(std::string prefix) {
  auto page = co_await listPage(std::move(prefix), 1);
  requireStorage(!page.objects.empty() || page.nextToken.empty(), "empty existence listing is incomplete");
  co_return !page.objects.empty();
}

kj::Promise<ObjectListing> ObjectStore::list(std::string prefix, uint32_t maxKeys) {
  // SeaweedFS walks members/n1/ before members/n1-b/. In byte order '-' precedes '/'.
  // Accept either strict order for the whole scan, including page boundaries. A directory
  // is ordered by its first component below members/, then by key within that component.
  const bool members = prefix == state::membersPrefix();
  auto directoryKey = [&](std::string_view key) {
    return std::pair(key.substr(0, key.find('/', prefix.size())), key);
  };
  bool byKey = true, byDirectory = true;
  ObjectListing listing;
  ListingProgress progress;
  std::string token;
  do {
    auto page = co_await readListPage(prefix, maxKeys, std::move(token), {}, {},
        members ? PageOrder::CHECK_IN_MEMBER_SCAN : PageOrder::KEY);
    progress.advance(page.nextToken);
    if (++listing.pages == 1) listing.dateUnixMs = page.dateUnixMs;
    for (auto& object : page.objects) {
      if (members && !listing.objects.empty()) {
        const auto& previous = listing.objects.back().key;
        byKey = byKey && previous < object.key;
        byDirectory = byDirectory && directoryKey(previous) < directoryKey(object.key);
        requireStorage(byKey || byDirectory, "invalid or unordered object page entry");
      }
      listing.objects.push_back(std::move(object));
    }
    token = std::move(page.nextToken);
  } while (!token.empty());
  // Keep each heartbeat's own page date with it when restoring ObjectListing's key order.
  if (!byKey) std::ranges::sort(listing.objects, {}, &ListedObject::key);
  co_return listing;
}

kj::Promise<ObjectListingPage> ObjectStore::listPage(std::string prefix, uint32_t maxKeys,
    std::string token, std::string delimiter, std::string startAfter) {
  return readListPage(std::move(prefix), maxKeys, std::move(token), std::move(delimiter),
      std::move(startAfter), PageOrder::KEY);
}

kj::Promise<ObjectListingPage> ObjectStore::readListPage(std::string prefix, uint32_t maxKeys,
    std::string token, std::string delimiter, std::string startAfter, PageOrder order) {
  KJ_REQUIRE(settings.backend == "s3", "the object directory backend keeps no cluster state");
  KJ_REQUIRE(!prefix.empty() && stateKey(prefix, true), "a page needs an explicit valid prefix");
  KJ_REQUIRE(maxKeys >= 1 && maxKeys <= 1000, "a listing page holds 1 to 1000 keys");
  KJ_REQUIRE(delimiter.empty() || delimiter == "/", "the supported delimiter is a path separator");
  KJ_REQUIRE(startAfter.empty() || (token.empty() && startAfter.starts_with(prefix) &&
      stateKey(startAfter, startAfter.ends_with('/'))),
      "a listing starts after a valid key in its prefix, or continues with a token");
  Call call{kj::HttpMethod::GET, "", "", true,
      {{"list-type", "2"}, {"max-keys", std::to_string(maxKeys)}, {"prefix", prefix}}};
  if (!token.empty()) call.query.emplace_back("continuation-token", token);
  if (!startAfter.empty()) call.query.emplace_back("start-after", startAfter);
  if (!delimiter.empty()) call.query.emplace_back("delimiter", delimiter);
  auto response = co_await send(std::move(call));
  if (response.status != 200) failHttp("object page listing failed: ", response);
  ObjectListingPage page{};
  page.dateUnixMs = response.dateUnixMs;
  ListedObject item{};
  std::string modified, size, group, truncated, count, limit;
  ResponseEchoes echoes;
  auto number = [](const std::string& value) {
    uint64_t result;
    auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    requireStorage(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(),
        "invalid object listing number");
    return result;
  };
  readResult(response.bytes, "ListBucketResult", [&](size_t depth, auto parent, auto name, auto text) {
    if (depth == 2 && parent == "Contents") {
      if (name == "Key") takeField(item.key, text);
      if (name == "LastModified") takeField(modified, text);
      if (name == "ETag") takeField(item.etag, text);
      if (name == "Size") takeField(size, text);
    } else if (depth == 2 && parent == "CommonPrefixes" && name == "Prefix") {
      takeField(group, text);
    } else if (depth == 1) {
      if (name == "IsTruncated") takeField(truncated, text);
      if (name == "Prefix") echoes.check(name, text, prefix);
      if (name == "Name") echoes.check(name, text, settings.bucket);
      // ListObjects V1 uses the same root. A V1 marker can exclude the
      // exact key whose absence this V2 request was supposed to confirm.
      if (name == "Marker" || name == "NextMarker") echoes.check(name, text, "");
      if (name == "StartAfter") echoes.check(name, text, startAfter);
      if (name == "ContinuationToken") echoes.check(name, text, token);
      if (name == "Delimiter") echoes.check(name, text, delimiter);
      if (name == "MaxKeys") takeField(limit, text);
      if (name == "KeyCount") takeField(count, text);
      if (name == "NextContinuationToken" && !text.empty()) takeField(page.nextToken, text);
      if (name == "Contents") {
        item.lastModifiedUnixMs = isoTimeUnixMs(modified);
        item.pageDateUnixMs = page.dateUnixMs;
        if (!size.empty()) item.size = number(size);
        if (item.etag.size() >= 2 && item.etag.front() == '"' && item.etag.back() == '"')
          item.etag = item.etag.substr(1, item.etag.size() - 2);
        requireStorage(trimXml(text).empty() && item.key.starts_with(prefix) && item.key > startAfter &&
            item.lastModifiedUnixMs && (order == PageOrder::CHECK_IN_MEMBER_SCAN ||
                page.objects.empty() || page.objects.back().key < item.key),
            "invalid or unordered object page entry");
        page.objects.push_back(std::move(item));
        item = {};
        size.clear();
        modified.clear();
      } else if (name == "CommonPrefixes") {
        requireStorage(trimXml(text).empty() && !delimiter.empty() && group.starts_with(prefix) &&
            group > startAfter && group.ends_with(delimiter), "object page group is outside its prefix");
        page.commonPrefixes.push_back(std::move(group));
        group.clear();
      }
      requireStorage(page.objects.size() + page.commonPrefixes.size() <= maxKeys, "object page exceeds its key limit");
    }
  });
  requireStorage(limit.empty() || number(limit) == maxKeys, "inconsistent object page limit");
  requireStorage(count.empty() || number(count) == page.objects.size() + page.commonPrefixes.size(),
      "inconsistent object count");
  requireStorage(truncated == "true" || truncated == "false", "object page has no completeness flag");
  requireStorage(truncated == "true" ? !page.nextToken.empty() && page.nextToken != token : page.nextToken.empty(),
      "invalid object continuation");
  co_return page;
}

kj::Promise<ObjectResponse> ObjectStore::remove(std::string key) {
  KJ_REQUIRE(settings.backend == "s3", "the object directory backend keeps no cluster state");
  KJ_REQUIRE(!key.empty(), "remove needs a key");
  auto response = co_await request(kj::HttpMethod::DELETE, std::move(key));
  if (response.status != 204 && response.status != 200 &&
      !(response.status == 404 && errorCode(response.bytes) == "NoSuchKey")) {
    failHttp("object DELETE failed: ", response);
  }
  co_return response;
}

kj::Promise<void> ObjectStore::removeListed(std::string prefix, std::string listedKey) {
  KJ_REQUIRE(settings.backend == "s3" && prefix.ends_with('/') && stateKey(prefix, true) &&
      listedKey.starts_with(prefix), "expected a listed key in a data directory");
  listedNamespace(prefix);
  const auto suffix = std::string_view(listedKey).substr(prefix.size());
  prefix.pop_back();
  Call call{kj::HttpMethod::DELETE, std::move(prefix), ""};
  call.encodedSuffix = listedSuffix(suffix);
  auto response = co_await send(std::move(call));
  if (response.status == 404 && errorCode(response.bytes) == "NoSuchKey") co_return;
  if ((response.status != 204 && response.status != 200) || !trimXml(response.bytes).empty())
    mutationFailure("listed object DELETE failed: ", response);
}
}  // namespace coworkerd
