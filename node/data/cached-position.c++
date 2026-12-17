#include "cached-position.h"
#include "support.h"

#include <algorithm>
#include <bit>
#include <charconv>
#include <fstream>
#include <mutex>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif

namespace coworkerd::data {
namespace {

// Usually a few hundred bytes. Oversized or damaged private metadata
// costs a bucket replay, never an allocation based on an unchecked file.
constexpr size_t MAX_RECEIPT = 64 * 1024;

bool validator(std::string_view tag) {
  return !tag.empty() && (ObjectStore::strongETag(tag) ||
      ObjectStore::strongETag("\"" + std::string(tag) + "\""));
}

std::optional<LocalCheckpoint> decode(std::string_view body, const Database& db, Term serving) {
  auto take = [&] {
    auto at = body.find('\n');
    if (at == body.npos) return std::string_view{};
    auto part = body.substr(0, at);
    body.remove_prefix(at + 1);
    return part;
  };
  auto number = [&](auto& value) {
    auto field = take();
    if (field.empty() || (field.size() > 1 && field.front() == '0')) return false;
    auto end = field.data() + field.size();
    auto parsed = std::from_chars(field.data(), end, value);
    return parsed.ec == std::errc{} && parsed.ptr == end;
  };
  auto file = parseFileName(take());
  auto tag = take();
  uint64_t bytes, sum;
  uint32_t width, count;
  if (!file || file->kind == File::CUT || !file->end || file->term > serving ||
      !validator(tag) || !number(bytes) || !bytes || !number(sum) || !number(width) ||
      !number(count) || !body.empty() || width < 512 || width > 65536 || !std::has_single_bit(width)) return {};
  return LocalCheckpoint{{file->term, file->end, sum},
      VerifiedEndpoint{{db, *file}, std::string(tag), bytes, sum, width, count}};
}

kj::Path receiptPath(const Database& db, const char* suffix) {
  auto name = databasePrefix(db);
  std::replace(name.begin(), name.end(), '/', '-');
  return kj::Path({kj::str(name.c_str(), suffix)});
}

std::string readReceipt(const kj::Directory& stack, const kj::Path& path,
    std::string_view prefix, const std::function<void()>& live) {
  KJ_IF_SOME(file, stack.tryOpenFile(path)) {
    auto size = file->stat().size;
    if (size <= prefix.size() + 64 || size > MAX_RECEIPT) return {};
    std::string bytes(size, 0);
    if (file->read(0, kj::arrayPtr(bytes.data(), bytes.size()).asBytes()) != size) return {};
    auto body = std::string_view(bytes).substr(0, size - 64);
    if (!body.starts_with(prefix) || sha256Hex(body) != std::string_view(bytes).substr(size - 64)) return {};
    live();
    return std::string(body.substr(prefix.size()));
  }
  return {};
}

bool writeReceipt(const kj::Directory& stack, const Database& db, const kj::Path& path,
    std::string data, const std::function<void()>& live, const std::function<bool()>& matches = {}) {
  data += sha256Hex(data);
  KJ_REQUIRE(data.size() <= MAX_RECEIPT);
  auto replacement = stack.replaceFile(path, kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  replacement->get().writeAll(kj::arrayPtr(data.data(), data.size()).asBytes());
  replacement->get().sync();
  // RECORD and publication run on separate workers. Serialize the
  // compare-and-rename with either replacement of this database. Keep
  // HTTP, staging and both syncs outside the critical section.
  static std::array<std::mutex, 256> locks;
  {
    std::lock_guard lock(locks[std::hash<std::string>{}(databasePrefix(db)) % locks.size()]);
    if (matches && !matches()) return false;
    live();
    replacement->commit();
  }
  stack.sync();
  return true;
}

bool valid(const WalTip& tip) {
  return tip.openId && tip.through && tip.pageSize >= 512 && tip.pageSize <= 65536 &&
      std::has_single_bit(tip.pageSize) && (tip.frames || tip.end == decltype(tip.end){}) &&
      tip.storageId.size() == 64 && tip.storageId.find_first_not_of("0123456789abcdef") == std::string::npos;
}

}  // namespace

std::string CachedPosition::boot() {
#ifdef __linux__
  std::ifstream input("/proc/sys/kernel/random/boot_id");
  std::string id;
  if (std::getline(input, id) && id.size() == 36) return id;
#elif defined(__APPLE__)
  char value[37]{};
  size_t length = sizeof(value);
  if (!sysctlbyname("kern.bootsessionuuid", value, &length, nullptr, 0) &&
      length == sizeof(value) && !value[36]) return std::string(value, 36);
#endif
  return {};
}

std::string CachedPosition::scope(const Database& db, std::string_view currentBoot) const {
  KJ_REQUIRE(bucket.format && !bucket.clusterId.empty() && owner.nodeEpoch && nodeIdName(owner.nodeId) &&
      serving.generation == WRITE_GENERATION && serving.number);
  return std::string(currentBoot) + "\n" + std::to_string(bucket.format) + "\n" +
      bucket.clusterId + "\n" + owner.nodeId + "\n" + std::to_string(owner.nodeEpoch) + "\n" +
      databasePrefix(db) + "\n" + std::to_string(serving.generation) + "\n" + std::to_string(serving.number) + "\n";
}

std::optional<WalCursor> CachedPosition::cursor(const kj::Directory& stack, const Database& db,
    std::string_view boot, const std::function<void()>& live, const std::optional<WalCursor>& store) const {
  live();
  if (boot.empty()) return {};
  auto prefix = "COWWAL01\n" + scope(db, boot);
  auto path = receiptPath(db, "wal-cursor");
  if (store) {
    auto& tip = store->tip;
    KJ_REQUIRE(valid(tip), "invalid physical WAL position");
    auto bytes = prefix + tip.storageId;
    auto append = [&](auto value) {
      for (size_t i = sizeof(value); i; --i) bytes.push_back(char(value >> ((i - 1) * 8)));
    };
    append(tip.openId);
    append(tip.through);
    append(store->checksum);
    append(tip.pageSize);
    append(tip.frames);
    bytes.append(reinterpret_cast<const char*>(tip.end.data()), tip.end.size());
    writeReceipt(stack, db, path, std::move(bytes), live);
    return store;
  }
  auto bytes = readReceipt(stack, path, prefix, live);
  if (bytes.size() != 64 + 3 * 8 + 2 * 4 + 16) return {};
  WalCursor result{};
  auto& tip = result.tip;
  tip.storageId = bytes.substr(0, 64);
  size_t at = 64;
  auto read = [&](auto& value) {
    for (size_t i = 0; i < sizeof(value); ++i) value = (value << 8) | uint8_t(bytes[at++]);
  };
  read(tip.openId);
  read(tip.through);
  read(result.checksum);
  read(tip.pageSize);
  read(tip.frames);
  std::copy_n(bytes.data() + at, tip.end.size(), tip.end.begin());
  if (!valid(tip)) return {};
  return result;
}

std::optional<LocalCheckpoint> CachedPosition::run(const kj::Directory& stack, const Database& db,
    std::string_view currentBoot, const std::function<void()>& live,
    const std::optional<WalCursor>& published) const {
  KJ_REQUIRE(!published || save.has_value());
  live();
  if (currentBoot.empty()) return {};
  auto prefix = "COWPOS01\n" + scope(db, currentBoot);
  auto path = receiptPath(db, "position");
  if (!save) {
    auto bytes = readReceipt(stack, path, prefix, live);
    if (bytes.empty()) return {};
    return decode(bytes, db, serving);
  }
  auto& endpoint = save->endpoint.value();
  auto& file = endpoint.key.file;
  KJ_REQUIRE(endpoint.key.database == db && file.kind != File::CUT && file.term <= serving &&
      file.end && save->position == (LocalPosition{file.term, file.end, endpoint.checksum}));
  if (!validator(endpoint.etag) || endpoint.etag.size() > MAX_RECEIPT) return {};
  auto data = prefix + fileName(file) + "\n" + endpoint.etag + "\n" + std::to_string(endpoint.bytes) +
      "\n" + std::to_string(endpoint.checksum) + "\n" + std::to_string(endpoint.pageSize) +
      "\n" + std::to_string(endpoint.pageCount) + "\n";
  if (data.size() > MAX_RECEIPT - 64) return {};
  auto matches = [&] {
    return !published || (file.term == serving && file.end == published->tip.through &&
        endpoint.pageSize == published->tip.pageSize && endpoint.checksum == published->checksum &&
        cursor(stack, db, currentBoot, live) == published);
  };
  if (writeReceipt(stack, db, path, std::move(data), live, matches) && published) return save;
  return {};
}

}  // namespace coworkerd::data
