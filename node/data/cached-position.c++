#include "cached-position.h"
#include "support.h"

#include <algorithm>
#include <bit>
#include <charconv>
#include <fstream>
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

std::optional<LocalCheckpoint> CachedPosition::run(const kj::Directory& stack, const Database& db,
    std::string_view currentBoot, const std::function<void()>& live) const {
  live();
  if (currentBoot.empty()) return {};
  KJ_REQUIRE(bucket.format && !bucket.clusterId.empty() && owner.nodeEpoch && nodeIdName(owner.nodeId) &&
      serving.generation == WRITE_GENERATION && serving.number);
  auto name = databasePrefix(db);
  std::replace(name.begin(), name.end(), '/', '-');
  auto path = kj::Path({kj::str(name.c_str(), "position")});
  auto scope = std::string("COWPOS01\n") + std::string(currentBoot) + "\n" +
      std::to_string(bucket.format) + "\n" + bucket.clusterId + "\n" + owner.nodeId + "\n" +
      std::to_string(owner.nodeEpoch) + "\n" + databasePrefix(db) + "\n" +
      std::to_string(serving.generation) + "\n" + std::to_string(serving.number) + "\n";
  if (!save) {
    KJ_IF_SOME(file, stack.tryOpenFile(path)) {
      auto size = file->stat().size;
      if (size <= scope.size() + 64 || size > MAX_RECEIPT) return {};
      std::string bytes(size, 0);
      if (file->read(0, kj::arrayPtr(bytes.data(), bytes.size()).asBytes()) != size) return {};
      auto body = std::string_view(bytes).substr(0, size - 64);
      if (!body.starts_with(scope) || sha256Hex(body) != std::string_view(bytes).substr(size - 64)) return {};
      live();
      return decode(body.substr(scope.size()), db, serving);
    }
    return {};
  }
  auto& endpoint = save->endpoint.value();
  auto& file = endpoint.key.file;
  KJ_REQUIRE(endpoint.key.database == db && file.kind != File::CUT && file.term <= serving &&
      file.end && save->position == (LocalPosition{file.term, file.end, endpoint.checksum}));
  if (!validator(endpoint.etag) || endpoint.etag.size() > MAX_RECEIPT) return {};
  auto data = scope + fileName(file) + "\n" + endpoint.etag + "\n" + std::to_string(endpoint.bytes) +
      "\n" + std::to_string(endpoint.checksum) + "\n" + std::to_string(endpoint.pageSize) +
      "\n" + std::to_string(endpoint.pageCount) + "\n";
  data += sha256Hex(data);
  if (data.size() > MAX_RECEIPT) return {};
  auto replacement = stack.replaceFile(path, kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  replacement->get().writeAll(kj::arrayPtr(data.data(), data.size()).asBytes());
  replacement->get().sync();
  live();
  replacement->commit();
  stack.sync();
  return {};
}

}  // namespace coworkerd::data
