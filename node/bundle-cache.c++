#include "bundle-cache.h"
#include "state/keys.h"

#include <kj/debug.h>
#include <algorithm>
#include <chrono>
#include <cmath>
#include <fstream>
#include <sstream>
#include <vector>

namespace coworkerd {
namespace {
namespace fs = std::filesystem;
// There is no advertised length for a metadata object. Bound the allocation
// made on a local hit. Larger objects can still be served from the store.
constexpr uint64_t MAX_DISK_METADATA_BYTES = 128ull << 20;

bool validHash(const std::string& hash) {
  return hash.size() == 64 && std::all_of(hash.begin(), hash.end(), [](char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
  });
}
bool validName(const std::string& name) {
  const auto dot = name.find('.');
  if (dot == name.npos || !state::validTenantId(name.substr(0, dot))) return false;
  const auto suffix = name.substr(dot + 1);
  return validHash(suffix) || ((suffix.starts_with("p.") || suffix.starts_with("d.")) && validHash(suffix.substr(2)));
}
std::string fileName(const BundleCache::File& file) {
  KJ_REQUIRE(state::validTenantId(file.tenantId) && validHash(file.hash), "invalid file name");
  auto prefix = file.kind == state::CodeKey::DEFINITION ? ".d." : file.kind == state::CodeKey::PACKAGE ? ".p." : ".";
  return file.tenantId + prefix + file.hash;
}
// Nothing unless the file has exactly this length.
std::optional<std::string> readFile(const fs::path& path, uint64_t length) {
  std::ifstream input;
  input.rdbuf()->pubsetbuf(nullptr, 0);
  input.open(path, std::ios::binary);
  std::string content(length, '\0');
  if (!input.read(content.data(), length) || input.peek() != std::ifstream::traits_type::eof()) return {};
  return content;
}
// The time of a file is that of its last use, to about an hour.
void noteUse(const fs::path& path) {
  std::error_code ignored;
  const auto now = fs::file_time_type::clock::now();
  if (now - fs::last_write_time(path, ignored) > std::chrono::hours(1)) fs::last_write_time(path, now, ignored);
}
// The space a file takes: its blocks and its place in the directory.
uint64_t onDisk(uint64_t length) {
  constexpr uint64_t block = 4096, listed = 256;
  return std::max<uint64_t>(1, length / block + (length % block != 0)) * block + listed;
}
}  // namespace

std::string BundleCacheStats::json(uint64_t maxBytes) const {
  std::ostringstream out;
  out << "{\"bytes\":" << bytes << ",\"maxBytes\":" << maxBytes << ",\"hits\":" << hits << ",\"misses\":" << misses
      << ",\"fetchStarted\":" << fetchStarted << ",\"fetchSucceeded\":" << fetchSucceeded
      << ",\"fetchedBytes\":" << fetchedBytes << ",\"singleFlightMerged\":" << singleFlightMerged
      << ",\"evictions\":" << evictions << ",\"notKept\":" << notKept << "}";
  return out.str();
}

BundleCache::BundleCache(ObjectStore& storage, BundleCacheConfig config, kj::Timer& timer, BundleCacheStats& stats)
    : storage(storage), settings(std::move(config)), timer(timer), stats(stats), tasks(*this) {
  KJ_REQUIRE(!settings.directory.empty() && settings.maxBytes > 0, "invalid file cache configuration");
}

void BundleCache::taskFailed(kj::Exception&& error) { KJ_LOG(ERROR, "file cache task failed", error); }

// Counts the directory, and when it would pass its bound removes the least
// recently used files down to nine tenths of it. That happens at the first
// new file of a process and then once in many. Touch nothing here that this
// cache did not write.
void BundleCache::makeRoom(uint64_t size) {
  if (used && *used + size <= settings.maxBytes) return;
  struct Old { fs::file_time_type used; uint64_t size; fs::path path; };
  std::vector<Old> files;
  uint64_t total = 0;
  std::error_code error;
  for (fs::directory_iterator entries(settings.directory, error), end; !error && entries != end; entries.increment(error)) {
    const auto name = entries->path().filename().string();
    std::error_code ignored;
    if (name.ends_with(".tmp") && validName(name.substr(0, name.size() - 4))) fs::remove(entries->path(), ignored);
    if (!validName(name) || !entries->is_regular_file(ignored)) continue;
    files.push_back({entries->last_write_time(ignored), onDisk(entries->file_size(ignored)), entries->path()});
    total += files.back().size;
  }
  if (total + size > settings.maxBytes) {
    std::sort(files.begin(), files.end(), [](const auto& a, const auto& b) { return a.used < b.used; });
    const auto target = settings.maxBytes - settings.maxBytes / 10;
    for (const auto& file : files) {
      if (total + size <= target) break;
      std::error_code ignored;
      fs::remove(file.path, ignored);
      total -= file.size;
      ++stats.evictions;
    }
  }
  stats.bytes = total;
  used = total;
}

// A full or read-only disk costs the copy, never the answer.
void BundleCache::keep(const std::string& name, const std::string& content) {
  const auto size = onDisk(content.size());
  if (size > settings.maxBytes) {
    ++stats.notKept;
    return;
  }
  std::error_code error;
  fs::create_directories(settings.directory, error);
  makeRoom(size);
  const auto path = settings.directory / name;
  const auto temporary = path.string() + ".tmp";
  std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
  output.write(content.data(), content.size());
  output.close();
  error.clear();
  if (output.good()) fs::rename(temporary, path, error);
  if (!output.good() || error) {
    fs::remove(temporary, error);
    ++stats.notKept;
    if (!std::exchange(writeFailed, true)) KJ_LOG(ERROR, "cannot keep files on the local disk", path.c_str());
    return;
  }
  writeFailed = false;
  used = *used + size;
  stats.bytes = *used;
}

kj::Promise<BundleCache::Fetched> BundleCache::fetch(File file) {
  if (downloads == DOWNLOADS) {
    auto turn = kj::newPromiseAndFulfiller<void>();
    turns.push_back(kj::mv(turn.fulfiller));
    co_await turn.promise;
  } else ++downloads;
  KJ_DEFER({
    if (turns.empty()) {
      --downloads;
    } else {
      turns.front()->fulfill();
      turns.pop_front();
    }
  });
  ++stats.fetchStarted;
  try {
    const bool module = file.kind == state::CodeKey::MODULE;
    auto result = co_await storage.get(state::key(state::CodeKey{file.tenantId, file.kind, file.hash}));
    if (result.status == 404)
      co_return Fetched{nullptr, "object not found", !module && objectErrorCode(result.bytes) == "NoSuchKey",
          result.status};
    if (result.status != 200)
      co_return Fetched{nullptr, "fetch failed HTTP " + std::to_string(result.status), false, result.status};
    if (objectSha256(result.bytes) != file.hash) {
      // The catalog distinguishes a corrupt published object (withdraw
      // dependents) from a transient failure to read it (keep serving).
      if (!module) co_return Fetched{std::make_shared<const std::string>(std::move(result.bytes)), {}};
      co_return Fetched{nullptr, "content hash mismatch"};
    }
    if (module && result.bytes.size() != file.length) co_return Fetched{nullptr, "wrong length"};
    ++stats.fetchSucceeded;
    stats.fetchedBytes += result.bytes.size();
    if (module || result.bytes.size() <= MAX_DISK_METADATA_BYTES) keep(fileName(file), result.bytes);
    else ++stats.notKept;
    co_return Fetched{std::make_shared<const std::string>(std::move(result.bytes)), {}};
  } catch (const kj::Exception& error) {
    co_return Fetched{nullptr, error.getType() == kj::Exception::Type::OVERLOADED ? "fetch timed out" : "fetch failed"};
  }
}

kj::Promise<BundleCache::Fetched> BundleCache::download(File file, double remainingMs) {
  const auto name = fileName(file);
  ++stats.misses;
  auto flight = flights.find(name);
  if (flight == flights.end()) {
    auto started = fetch(std::move(file)).then([this, name](Fetched result) {
      flights.erase(name);
      return result;
    }).fork();
    tasks.add(started.addBranch().ignoreResult());
    flight = flights.emplace(name, std::make_unique<kj::ForkedPromise<Fetched>>(kj::mv(started))).first;
  } else ++stats.singleFlightMerged;
  auto delay = static_cast<int64_t>(std::max(0.0, std::min(remainingMs, 86400000.0)) * 1000);
  return flight->second->addBranch().exclusiveJoin(
      timer.afterDelay(delay * kj::MICROSECONDS).then([] { return Fetched{nullptr, "fetch timed out (call deadline)"}; }));
}

kj::Promise<BundleCache::Read> BundleCache::read(File file, bool check, double remainingMs) {
  KJ_REQUIRE(file.kind == state::CodeKey::MODULE, "expected module or asset");
  const auto path = settings.directory / fileName(file);
  if (auto content = readFile(path, file.length); content && (!check || objectSha256(*content) == file.hash)) {
    noteUse(path);
    ++stats.hits;
    co_return Read{std::move(*content), {}};
  }
  auto result = co_await download(std::move(file), remainingMs);
  if (!result.bytes) co_return Read{{}, std::move(result.reason)};
  co_return Read{*result.bytes, {}};
}

kj::Promise<std::string> BundleCache::ensure(File file, double remainingMs) {
  KJ_REQUIRE(file.kind == state::CodeKey::MODULE, "expected module or asset");
  const auto path = settings.directory / fileName(file);
  std::error_code absent;
  if (fs::file_size(path, absent) == file.length && !absent) {
    noteUse(path);
    co_return std::string();
  }
  co_return (co_await download(std::move(file), remainingMs)).reason;
}

kj::Promise<std::optional<std::string>> BundleCache::metadata(state::CodeKey key, double remainingMs) {
  KJ_REQUIRE(key.kind == state::CodeKey::PACKAGE || key.kind == state::CodeKey::DEFINITION, "expected metadata");
  File file{std::move(key.tenantId), std::move(key.hash), 0, key.kind};
  const auto path = settings.directory / fileName(file);
  std::error_code error;
  const auto size = fs::file_size(path, error);
  if (!error && size <= settings.maxBytes && size <= MAX_DISK_METADATA_BYTES) {
    if (auto content = readFile(path, size); content && objectSha256(*content) == file.hash) {
      noteUse(path);
      ++stats.hits;
      co_return content;
    }
  }
  auto result = co_await download(std::move(file), remainingMs);
  if (result.absent) co_return std::nullopt;
  if (!result.bytes) failStorage("cannot fetch tenant content: " + result.reason, result.httpStatus);
  co_return *result.bytes;
}
}  // namespace coworkerd
