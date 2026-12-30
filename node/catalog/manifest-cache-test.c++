#include "manifest-cache.h"

#include <kj/async-io.h>
#include <kj/debug.h>
#include <sqlite3.h>

#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <sys/wait.h>
#include <unistd.h>

namespace {
using coworkerd::catalog::ManifestCache;
using Checkpoint = ManifestCache::Checkpoint;
using Entry = ManifestCache::Entry;
namespace fs = std::filesystem;

void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

const Checkpoint first{{{"1111111111111111", 3}, {"9999999999999999", 7}}, 1234567000};
const Checkpoint second{{{"1111111111111111", 8}}, 1234568000};
const Entry original{7, R"({"keep_unknown":true})"};

void interruptBeforeCheckpoint(const fs::path& directory) {
  auto child = ::fork();
  check(child >= 0, "cannot fork cache writer");
  if (child == 0) {
    auto io = kj::setupAsyncIo();
    auto& wait = io.waitScope;
    ManifestCache cache(directory, "cluster-a");
    check(cache.checkpoint().wait(wait) == Checkpoint{}, "fresh cache has a checkpoint");
    check(cache.advance(first, true).wait(wait), "initial checkpoint failed");
    auto put = cache.write("a", original);
    auto later = cache.write("a", {6, "late obsolete value"});
    auto hit = cache.read("a");
    check(hit.wait(wait) == original && later.wait(wait) && put.wait(wait), "writes reordered or revision regressed");
    for (auto id: {"b", "c", "d"}) check(cache.write(id, original).wait(wait), "cannot cache manifest");

    ManifestCache competitor(directory, "cluster-b");
    check(kj::runCatchingExceptions([&] { competitor.checkpoint().wait(wait); }) != kj::none,
        "second process could overwrite the checkpoint");
    check(cache.invalidate({{"a", 7}, {"b", 8}, {"c", 0}}).wait(wait), "invalidation failed");
    // Leave a live WAL and the old cursor. No destructor runs.
    ::_exit(0);
  }
  int status;
  check(::waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
      "cache fixture failed before interruption");
}

void replay(kj::WaitScope& wait, const fs::path& directory) {
  {
    ManifestCache cache(directory, "cluster-a");
    check(cache.checkpoint().wait(wait) == first, "invalidation advanced checkpoint");
    check(cache.invalidate({{"a", 7}, {"b", 8}, {"c", 0}}).wait(wait), "repeated invalidation failed");
    check(cache.advance(second, false).wait(wait), "cannot advance cursor");
  }
  {
    ManifestCache cache(directory, "cluster-a");
    check(cache.checkpoint().wait(wait) == second, "retired writer survived");
    check(cache.read("a").wait(wait) == original && !cache.read("b").wait(wait) &&
        !cache.read("c").wait(wait) && cache.read("d").wait(wait) == original, "wrong entries invalidated");
    check(kj::runCatchingExceptions([&] { cache.advance({{}, UINT64_MAX}, true).wait(wait); }) != kj::none,
        "invalid checkpoint accepted");
  }
  {
    ManifestCache cache(directory, "cluster-a");
    check(cache.checkpoint().wait(wait) == second && cache.read("a").wait(wait) == original,
        "failed checkpoint partially applied");
    check(cache.advance(first, true).wait(wait) && !cache.read("a").wait(wait), "reset retained entries");
    check(cache.write("a", original).wait(wait), "cannot populate after reset");
  }
  {
    ManifestCache cache(directory, "cluster-b");
    check(cache.checkpoint().wait(wait) == Checkpoint{} && !cache.read("a").wait(wait), "changed cluster reused state");
  }
}

void damage(const fs::path& directory, const char* sql) {
  sqlite3* db = nullptr;
  check(sqlite3_open((directory / "manifests.sqlite").c_str(), &db) == SQLITE_OK, "could not open test database");
  KJ_DEFER(sqlite3_close(db));
  check(sqlite3_exec(db, sql, nullptr, nullptr, nullptr) == SQLITE_OK, "could not corrupt fixture");
}

void corruption(kj::WaitScope& wait, const fs::path& directory) {
  {
    ManifestCache cache(directory, "cluster-b");
    check(cache.advance(first, true).wait(wait), "cannot set fixture checkpoint");
    for (auto id: {"a", "b", "c"}) check(cache.write(id, original).wait(wait), "cannot set fixture manifest");
  }
  damage(directory, "UPDATE manifests SET revision=9 WHERE tenant='a'; UPDATE manifests SET body='wrong' WHERE tenant='b'");
  {
    ManifestCache cache(directory, "cluster-b");
    check(cache.checkpoint().wait(wait) == first, "row damage reset a sound checkpoint");
    check(!cache.read("a").wait(wait) && !cache.read("b").wait(wait) && cache.read("c").wait(wait) == original,
        "row damage accepted");
    check(cache.write("a", original).wait(wait) && cache.read("a").wait(wait) == original,
        "corrupt revision blocked a sound replacement");
  }
  damage(directory, "UPDATE checkpoint SET stamp=stamp+1");
  {
    ManifestCache cache(directory, "cluster-b");
    check(cache.checkpoint().wait(wait) == Checkpoint{} && !cache.read("c").wait(wait),
        "invalid checkpoint reused rows");
  }
}

void bounded(kj::WaitScope& wait, const fs::path& directory) {
  constexpr uint64_t limit = 1024 * 1024;
  ManifestCache cache(directory, "cluster", limit);
  check(cache.advance(first, true).wait(wait), "bounded checkpoint failed");
  Entry large{1, std::string(20480, 'a')};
  for (unsigned i = 0; i < 100; ++i)
    check(cache.write("tenant-" + std::to_string(i), large).wait(wait), "bounded write failed");
  check(fs::file_size(directory / "manifests.sqlite") <= limit, "cache exceeded disk budget");
  check(!cache.read("tenant-0").wait(wait) && cache.read("tenant-99").wait(wait) == large &&
      cache.checkpoint().wait(wait) == first, "eviction order or checkpoint changed");
  check(!cache.write("oversized", {8, std::string(limit, 'x')}).wait(wait) &&
      !cache.read("oversized").wait(wait), "oversized entry admitted");
}
}  // namespace

int main() {
  auto path = (fs::temp_directory_path() / "manifest-cache-XXXXXX").string();
  check(::mkdtemp(path.data()) != nullptr, "could not make test directory");
  KJ_DEFER(fs::remove_all(path));
  interruptBeforeCheckpoint(path);
  auto io = kj::setupAsyncIo();
  replay(io.waitScope, path);
  corruption(io.waitScope, path);
  bounded(io.waitScope, fs::path(path) / "bounded");
}
