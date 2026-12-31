#include "manifest-cache.h"

#include "../package-io.h"
#include "state/manifest.h"
#include "support.h"

#include <kj/debug.h>
#include <sqlite3.h>

#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <utility>
#include <unistd.h>

namespace coworkerd::catalog {
namespace {
using Checkpoint = ManifestCache::Checkpoint;
using Entry = ManifestCache::Entry;
namespace fs = std::filesystem;

void check(int code) {
  KJ_REQUIRE(code == SQLITE_OK, "manifest cache operation failed", sqlite3_errstr(code));
}

class Statement {
public:
  Statement(sqlite3* db, const char* sql) {
    check(sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr));
  }
  ~Statement() { sqlite3_finalize(stmt); }
  KJ_DISALLOW_COPY_AND_MOVE(Statement);

  void bind(int column, std::string_view bytes) {
    check(sqlite3_bind_text64(stmt, column, bytes.data(), bytes.size(), SQLITE_TRANSIENT, SQLITE_UTF8));
  }
  void bind(int column, uint64_t n) {
    KJ_REQUIRE(n <= INT64_MAX);
    check(sqlite3_bind_int64(stmt, column, n));
  }
  bool row() {
    auto result = sqlite3_step(stmt);
    if (result == SQLITE_ROW) return true;
    if (result != SQLITE_DONE) check(result);
    return false;
  }
  void execute() {
    KJ_REQUIRE(!row());
    check(sqlite3_reset(stmt));
  }
  std::string text(int column) {
    auto value = sqlite3_column_text(stmt, column);
    KJ_REQUIRE(value != nullptr, "invalid manifest cache field");
    return {reinterpret_cast<const char*>(value), size_t(sqlite3_column_bytes(stmt, column))};
  }
  uint64_t number(int column) {
    auto value = sqlite3_column_int64(stmt, column);
    KJ_REQUIRE(sqlite3_column_type(stmt, column) == SQLITE_INTEGER && value >= 0, "invalid manifest cache number");
    return value;
  }

private:
  sqlite3_stmt* stmt = nullptr;
};

std::string digest(const std::string& cluster, const std::string& id, uint64_t number, const std::string& bytes) {
  return sha256Hex(cluster + "\n" + id + "\n" + std::to_string(number) + "\n" + sha256Hex(bytes));
}

class Database {
public:
  Database(const fs::path& directory, const std::string& clusterId, uint64_t maxBytes): cluster("global/" + clusterId) {
    KJ_REQUIRE(!directory.empty() && !clusterId.empty(), "missing manifest cache identity");
    fs::create_directories(directory);
    auto path = fs::canonical(directory) / "manifests.sqlite";
    // Let SQLite inherit the owner's private file mode for the journal.
    int fd = ::open(path.c_str(), O_CREAT | O_EXCL | O_CLOEXEC | O_WRONLY, 0600);
    if (fd >= 0) ::close(fd);
    else KJ_REQUIRE(errno == EEXIST, "cannot create manifest cache");

    auto code = sqlite3_open_v2(path.c_str(), &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_NOFOLLOW, nullptr);
    connection.reset(db);
    check(code);
    // One node owns a cache. Retain the exclusive lock after commit, so
    // another process cannot reset our checkpoint or edit a cached row.
    sqlite3_limit(db, SQLITE_LIMIT_LENGTH, 2 * state::ManifestLimits{}.encodedBytes);
    exec("PRAGMA trusted_schema=OFF; PRAGMA locking_mode=EXCLUSIVE");
    // The WAL recovers a prefix of committed transactions. With NORMAL
    // a power loss can undo a checkpoint, but cannot retain it and lose
    // an earlier invalidation. Ordinary fills need no fsync of their own.
    {
      Statement mode(db, "PRAGMA journal_mode=WAL");
      KJ_REQUIRE(mode.row() && mode.text(0) == "wal", "manifest cache requires WAL");
    }
    exec("PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=256; PRAGMA journal_size_limit=0");
    const auto pageSize = scalar("PRAGMA page_size");
    KJ_REQUIRE(pageSize >= 512 && maxBytes / pageSize >= 32, "manifest cache too small");
    const auto pages = maxBytes / pageSize;
    KJ_REQUIRE(scalar("PRAGMA max_page_count=" + std::to_string(pages)) == pages,
        "existing manifest cache exceeds disk budget");
    highWater = pages - pages / 10;
    entryLimit = std::min(state::ManifestLimits{}.encodedBytes, (pages - highWater) * pageSize / 2);
    exec("BEGIN EXCLUSIVE;"
         "CREATE TABLE IF NOT EXISTS manifests("
         "tenant TEXT NOT NULL UNIQUE, revision INTEGER NOT NULL, digest TEXT NOT NULL, body TEXT NOT NULL);"
         "CREATE TABLE IF NOT EXISTS checkpoint("
         "slot INTEGER PRIMARY KEY, stamp INTEGER NOT NULL, digest TEXT NOT NULL, positions TEXT NOT NULL);"
         "COMMIT");
    if (!restore()) advance({}, true);
  }

  Checkpoint current;

  bool advance(Checkpoint next, bool reset) {
    std::string positions;
    for (const auto& [writer, sequence]: next.cursor) positions += state::key(state::ChangeKey{writer, sequence}) + '\n';
    exec("BEGIN");
    KJ_DEFER(rollback());
    if (reset) exec("DELETE FROM manifests");
    Statement save(db, "INSERT OR REPLACE INTO checkpoint VALUES (1, ?, ?, ?)");
    save.bind(1, next.dateUnixMs);
    save.bind(2, digest(cluster, "", next.dateUnixMs, positions));
    save.bind(3, positions);
    save.execute();
    exec("COMMIT");
    current = std::move(next);
    return true;
  }

  bool invalidate(const std::map<std::string, uint64_t>& floors) {
    exec("BEGIN");
    KJ_DEFER(rollback());
    Statement erase(db, "DELETE FROM manifests WHERE tenant=?1 AND (?2=0 OR revision<?2)");
    for (const auto& [id, floor]: floors) {
      erase.bind(1, id);
      erase.bind(2, floor);
      erase.execute();
    }
    exec("COMMIT");
    return true;
  }

  std::optional<Entry> read(const std::string& id) {
    Statement lookup(db, "SELECT revision, digest, body FROM manifests WHERE tenant=?");
    lookup.bind(1, id);
    if (!lookup.row()) return {};
    Entry entry{lookup.number(0), lookup.text(2)};
    if (entry.revision && entry.revision <= state::MAX_COUNTER && entry.bytes.size() <= entryLimit &&
        lookup.text(1) == digest(cluster, id, entry.revision, entry.bytes)) return entry;
    // A damaged high revision must not prevent the next sound fill.
    Statement erase(db, "DELETE FROM manifests WHERE tenant=?");
    erase.bind(1, id);
    erase.execute();
    return {};
  }

  bool write(const std::string& id, const Entry& entry) {
    KJ_REQUIRE(state::validTenantId(id) && entry.revision && entry.revision <= state::MAX_COUNTER);
    if (entry.bytes.size() > entryLimit) return false;
    exec("BEGIN");
    KJ_DEFER(rollback());
    Statement save(db, "INSERT OR REPLACE INTO manifests (tenant, revision, digest, body)"
        " SELECT ?1, ?2, ?3, ?4 WHERE NOT EXISTS(SELECT 1 FROM manifests WHERE tenant=?1 AND revision>?2)");
    save.bind(1, id);
    save.bind(2, entry.revision);
    save.bind(3, digest(cluster, id, entry.revision, entry.bytes));
    save.bind(4, entry.bytes);
    save.execute();
    // Replacements get a new rowid. Reclaim the oldest writes in batches
    // and reuse the free pages, keeping hits read-only and leaving space
    // for the next entry. max_page_count also bounds the file on failure.
    while (scalar("PRAGMA page_count") - scalar("PRAGMA freelist_count") > highWater) {
      exec("DELETE FROM manifests WHERE rowid IN (SELECT rowid FROM manifests ORDER BY rowid LIMIT 16)");
      if (!sqlite3_changes(db)) break;
    }
    exec("COMMIT");
    return true;
  }

private:
  sqlite3* db = nullptr;
  std::unique_ptr<sqlite3, decltype(&sqlite3_close_v2)> connection{nullptr, sqlite3_close_v2};
  const std::string cluster;
  uint64_t highWater, entryLimit;

  void exec(const char* sql) { check(sqlite3_exec(db, sql, nullptr, nullptr, nullptr)); }
  void rollback() {
    if (!sqlite3_get_autocommit(db)) sqlite3_exec(db, "ROLLBACK", nullptr, nullptr, nullptr);
  }
  uint64_t scalar(const std::string& sql) {
    Statement query(db, sql.c_str());
    KJ_REQUIRE(query.row());
    return query.number(0);
  }

  // The cluster participates in the checkpoint digest, including for
  // an empty cursor. A missing or damaged checkpoint invalidates all rows.
  bool restore() {
    Statement load(db, "SELECT stamp, digest, positions FROM checkpoint WHERE slot=1");
    if (!load.row()) return false;
    Checkpoint saved{{}, load.number(0)};
    auto positions = load.text(2);
    if (load.text(1) != digest(cluster, "", saved.dateUnixMs, positions)) return false;
    std::string_view rest(positions);
    while (!rest.empty()) {
      auto end = rest.find('\n');
      if (end == rest.npos) return false;
      auto key = state::parseKey(rest.substr(0, end));
      auto at = key ? std::get_if<state::ChangeKey>(&*key) : nullptr;
      if (!at || !saved.cursor.emplace(at->writer, at->sequence).second) return false;
      rest.remove_prefix(end + 1);
    }
    current = std::move(saved);
    return true;
  }
};
}  // namespace

struct ManifestCache::Owner {
  struct Storage {
    std::filesystem::path directory;
    std::string clusterId;
    uint64_t maxBytes;
    std::optional<Database> db;

    Database& open() {
      if (!db) db.emplace(directory, clusterId, maxBytes);
      return *db;
    }
  };

  Owner(std::filesystem::path directory, std::string cluster, uint64_t maxBytes)
      : io([=](kj::AsyncIoProvider&) { return Storage{directory, cluster, maxBytes, {}}; }, 16, 128) {}

  // No disk work in the owner's constructor. Opening the connection and
  // recovering a journal happen on the first request. Reserve a separate
  // queue allowance for invalidations and checkpoints.
  template <class T, class Function>
  kj::Promise<T> request(Function function, bool control = true) {
    return io.request<T>(control ? PackageRequest::CODE : PackageRequest::ASSET,
        [function = std::move(function)](Storage& storage) mutable -> kj::Promise<T> {
          return function(storage.open());
        }, [control]() -> T {
          KJ_REQUIRE(!control, "manifest cache update queue full");
          return {};
        });
  }
  PackageIo<Storage> io;
};

ManifestCache::ManifestCache(std::filesystem::path directory, std::string clusterId, uint64_t maxBytes)
    : owner(std::make_unique<Owner>(std::move(directory), std::move(clusterId), maxBytes)) {}
ManifestCache::~ManifestCache() = default;

kj::Promise<ManifestCache::Checkpoint> ManifestCache::checkpoint() {
  return owner->request<Checkpoint>([](Database& db) { return db.current; });
}

kj::Promise<bool> ManifestCache::advance(Checkpoint next, bool reset) {
  return owner->request<bool>([next = std::move(next), reset](Database& db) mutable {
    return db.advance(std::move(next), reset);
  });
}

kj::Promise<bool> ManifestCache::invalidate(std::map<std::string, uint64_t> floors) {
  return owner->request<bool>([floors = std::move(floors)](Database& db) { return db.invalidate(floors); });
}

kj::Promise<std::optional<ManifestCache::Entry>> ManifestCache::read(std::string id) {
  return owner->request<std::optional<Entry>>([id = std::move(id)](Database& db) { return db.read(id); }, false);
}

kj::Promise<bool> ManifestCache::write(std::string id, Entry entry) {
  return owner->request<bool>([id = std::move(id), entry = std::move(entry)](Database& db) {
    return db.write(id, entry);
  }, false);
}

}  // namespace coworkerd::catalog
