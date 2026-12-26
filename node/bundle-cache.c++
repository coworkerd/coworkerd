#include "bundle-cache.h"
#include "state/keys.h"

#include <kj/debug.h>
#include <algorithm>
#include <cmath>
#include <fstream>
#include <optional>
#include <sstream>

namespace coworkerd {
namespace {
bool validHash(const std::string& hash) {
  return hash.size() == 64 && std::all_of(hash.begin(), hash.end(), [](char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
  });
}
std::string fileName(const std::string& tenantId, const std::string& hash) { return tenantId + "." + hash; }
bool validName(const std::string& name) {
  const auto dot = name.find('.');
  return dot != name.npos && state::validTenantId(name.substr(0, dot)) && validHash(name.substr(dot + 1));
}
// Nothing unless the file has exactly this length.
std::optional<std::string> readFile(const std::filesystem::path& path, uint64_t length) {
  std::ifstream input;
  input.rdbuf()->pubsetbuf(nullptr, 0);
  input.open(path, std::ios::binary);
  std::string content(length, '\0');
  if (!input.read(content.data(), length) || input.peek() != std::ifstream::traits_type::eof()) return {};
  return content;
}
// The space a file takes: its blocks and its place in the directory. Many
// small files would otherwise use several times the bound.
uint64_t onDisk(uint64_t length) {
  constexpr uint64_t block = 4096, listed = 256;
  return std::max<uint64_t>(1, length / block + (length % block != 0)) * block + listed;
}
}  // namespace

std::string BundleCacheStats::json(uint64_t maxBytes) const {
  std::ostringstream out;
  out << "{\"entries\":" << entries << ",\"bytes\":" << bytes << ",\"maxBytes\":" << maxBytes << ",\"hits\":" << hits
      << ",\"misses\":" << misses << ",\"fetchStarted\":" << fetchStarted << ",\"fetchSucceeded\":" << fetchSucceeded
      << ",\"fetchedBytes\":" << fetchedBytes << ",\"singleFlightMerged\":" << singleFlightMerged
      << ",\"evictions\":" << evictions << ",\"notKept\":" << notKept << "}";
  return out.str();
}

BundleCache::BundleCache(ObjectStore& storage, BundleCacheConfig config, kj::Timer& timer, BundleCacheStats& stats)
    : storage(storage), settings(std::move(config)), timer(timer), stats(stats), tasks(*this) {
  KJ_REQUIRE(!settings.directory.empty() && settings.maxBytes > 0, "invalid file cache configuration");
  // Take over what an earlier process left, by name and length alone. The
  // first read checks the bytes. Touch nothing that this cache did not write.
  namespace fs = std::filesystem;
  std::error_code error;
  for (fs::directory_iterator files(settings.directory, error), end; !error && files != end; files.increment(error)) {
    auto name = files->path().filename().string();
    std::error_code ignored;
    if (name.ends_with(".tmp") && validName(name.substr(0, name.size() - 4))) fs::remove(files->path(), ignored);
    if (!validName(name) || !files->is_regular_file(ignored)) continue;
    const auto length = files->file_size(ignored);
    if (!ignored) add(std::move(name), length, false);
  }
  makeRoom(0);
}

void BundleCache::taskFailed(kj::Exception&& error) { KJ_LOG(ERROR, "file cache task failed", error); }

void BundleCache::add(std::string name, uint64_t length, bool verified) {
  auto used = lru.insert(lru.end(), name);
  index.emplace(std::move(name), Entry{length, verified, used});
  bytes += onDisk(length);
  stats.entries = index.size();
  stats.bytes = bytes;
}

void BundleCache::drop(const std::string& name) {
  std::error_code ignored;
  std::filesystem::remove(settings.directory / name, ignored);
  auto found = index.find(name);
  bytes -= onDisk(found->second.length);
  lru.erase(found->second.used);
  index.erase(found);
  stats.entries = index.size();
  stats.bytes = bytes;
}

void BundleCache::makeRoom(uint64_t size) {
  while (!lru.empty() && bytes + size > settings.maxBytes) {
    drop(std::string(lru.front()));
    ++stats.evictions;
  }
}

// A full or read-only disk costs the copy, never the answer.
void BundleCache::keep(const std::string& name, const std::string& content) {
  const auto size = onDisk(content.size());
  if (size > settings.maxBytes) {
    ++stats.notKept;
    return;
  }
  makeRoom(size);
  const auto path = settings.directory / name;
  const auto temporary = path.string() + ".tmp";
  std::error_code error;
  std::filesystem::create_directories(settings.directory, error);
  std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
  output.write(content.data(), content.size());
  output.close();
  error.clear();
  if (output.good()) std::filesystem::rename(temporary, path, error);
  if (!output.good() || error) {
    std::filesystem::remove(temporary, error);
    ++stats.notKept;
    if (!std::exchange(writeFailed, true)) KJ_LOG(ERROR, "cannot keep static files on the local disk", path.c_str());
    return;
  }
  writeFailed = false;
  add(name, content.size(), true);
}

kj::Promise<BundleCache::Fetched> BundleCache::fetch(std::string tenantId, std::string hash) {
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
    auto result = co_await storage.get(state::key(state::CodeKey{tenantId, state::CodeKey::MODULE, hash}));
    if (result.status == 404) co_return Fetched{nullptr, "object not found"};
    if (result.status != 200) co_return Fetched{nullptr, "fetch failed HTTP " + std::to_string(result.status)};
    if (objectSha256(result.bytes) != hash) co_return Fetched{nullptr, "content hash mismatch"};
    ++stats.fetchSucceeded;
    stats.fetchedBytes += result.bytes.size();
    keep(fileName(tenantId, hash), result.bytes);
    co_return Fetched{std::make_shared<const std::string>(std::move(result.bytes)), {}};
  } catch (const kj::Exception& error) {
    co_return Fetched{nullptr, error.getType() == kj::Exception::Type::OVERLOADED ? "fetch timed out" : "fetch failed"};
  }
}

kj::Promise<BundleCache::Read> BundleCache::read(std::string tenantId, std::string hash, double remainingMs) {
  KJ_REQUIRE(state::validTenantId(tenantId) && validHash(hash), "invalid file name");
  const auto name = fileName(tenantId, hash);
  if (auto cached = index.find(name); cached != index.end()) {
    auto& entry = cached->second;
    auto content = readFile(settings.directory / name, entry.length);
    if (content && (entry.verified || objectSha256(*content) == hash)) {
      entry.verified = true;
      lru.splice(lru.end(), lru, entry.used);
      ++stats.hits;
      co_return Read{std::move(*content), {}};
    }
    drop(name);
  }
  ++stats.misses;
  auto flight = flights.find(name);
  if (flight == flights.end()) {
    auto started = fetch(std::move(tenantId), std::move(hash)).then([this, name](Fetched result) {
      flights.erase(name);
      return result;
    }).fork();
    tasks.add(started.addBranch().ignoreResult());
    flight = flights.emplace(name, std::make_unique<kj::ForkedPromise<Fetched>>(kj::mv(started))).first;
  } else ++stats.singleFlightMerged;
  auto delay = static_cast<int64_t>(std::max(0.0, std::min(remainingMs, 86400000.0)) * 1000);
  auto result = co_await flight->second->addBranch().exclusiveJoin(
      timer.afterDelay(delay * kj::MICROSECONDS).then([] { return Fetched{nullptr, "fetch timed out (call deadline)"}; }));
  if (!result.bytes) co_return Read{{}, std::move(result.reason)};
  co_return Read{*result.bytes, {}};
}
}  // namespace coworkerd
