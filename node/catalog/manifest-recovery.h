#pragma once

#include "manifest-cache.h"
#include "state/change-recovery.h"
#include "state/manifest.h"

#include <kj/debug.h>

namespace coworkerd::catalog {

// One control loop owns this fence. A checkpoint covers the disk rows
// only. It never acknowledges a deployment or restores a routing proof.
class ManifestRecovery final {
public:
  using Floors = std::map<std::string, uint64_t>;

  ManifestRecovery(std::filesystem::path directory, std::string clusterId, uint64_t maxBytes)
      : cache(std::move(directory), std::move(clusterId), maxBytes) {}

  // The first pending LIST preceded discovery of heads. An intent gone
  // before that LIST must already have a notice in the following walk.
  // Any other pending revision can conservatively displace an older row.
  kj::Promise<void> resume(state::ChangeStore& changes, const state::Cursor& heads, Floors pending,
      uint64_t startMs, uint64_t endMs) {
    auto old = co_await cache.checkpoint();
    bool reset = !covered(old.dateUnixMs, startMs) || !covered(old.dateUnixMs, endMs) || endMs < startMs;
    if (!reset) {
      // Bound startup even on a busy cluster. A reset never enumerates or
      // fetches tenants. The first request fills each missing row.
      size_t left = 4096;
      for (auto& [writer, head]: heads) {
        auto& last = old.cursor[writer];
        if (last > head || head - last > left) { reset = true; break; }
        while (last < head) {
          auto entry = co_await changes.lookup({writer, ++last});
          if (!entry.change || entry.unsupported || entry.damaged) { reset = true; break; }
          --left;
          ++replayed;
          collect(pending, *entry.change);
          if (pending.size() > 65536) { reset = true; break; }
        }
        if (reset) break;
      }
    }
    if (!reset && !pending.empty()) {
      KJ_REQUIRE(co_await cache.invalidate(std::move(pending)));
    }
    KJ_REQUIRE(co_await cache.advance({heads, startMs}, reset));
    if (reset) ++resets;
    enabled = true;
  }

  static bool covered(uint64_t start, uint64_t end) {
    return start && end >= start && end - start < state::RECOVERY_WINDOW_MS;
  }
  static void collect(Floors& floors, const state::Change& change) {
    for (const auto& [id, revision]: change.revisions) floors[id] = std::max(floors[id], revision);
  }

  // Start before applying the in-memory fences. Suppress disk reads until
  // the mutation commits, including on cancellation or an I/O error.
  kj::Promise<void> invalidate(const state::Changes& part) {
    if (!enabled) co_return;
    bool gap = part.recheckLoaded && !part.routine;
    Floors floors;
    for (const auto& change: part.entries) collect(floors, change);
    if (!gap && floors.empty()) co_return;
    co_await erase(std::move(floors), gap);
  }

  // A direct read may prove a deletion before the change walk sees it.
  // Never reinstall such a row through an unrelated path lookup.
  kj::Promise<void> forget(const std::string& id) { return erase({{id, 0}}, false); }

private:
  kj::Promise<void> erase(Floors floors, bool gap) {
    if (!enabled) co_return;
    // A fresh bucket read starting behind this enqueue can safely
    // repopulate the row. Disk work runs in order on a single owner.
    ++invalidating;
    bool done = false;
    KJ_DEFER({
      --invalidating;
      if (!done) enabled = false;
    });
    ++generation;
    try {
      if (gap) {
        KJ_REQUIRE(co_await cache.advance({}, true));
        ++resets;
      } else {
        KJ_REQUIRE(co_await cache.invalidate(std::move(floors)));
      }
      done = true;
    } catch (const kj::Exception& error) {
      disable(error);
    }
  }

public:
  // Persist the start of a complete walk only after *all* its row
  // invalidations. A crash before advance just repeats the invalidations.
  kj::Promise<void> advance(const state::Cursor& cursor, uint64_t startMs) {
    if (!enabled) co_return;
    try {
      KJ_REQUIRE(co_await cache.advance({cursor, startMs}, false));
    } catch (const kj::Exception& error) {
      disable(error);
    }
  }

  uint64_t ticket() const { return enabled ? generation : 0; }
  kj::Promise<std::optional<state::Manifest>> read(const std::string& id, uint64_t budget) {
    if (!enabled || invalidating) co_return std::nullopt;
    auto before = ticket();
    try {
      auto row = co_await cache.read(id);
      if (row && before == ticket() && row->bytes.size() <= budget) {
        auto manifest = state::decodeManifest(row->bytes, id, row->revision, budget);
        if (manifest.status == "active") {
          ++hits;
          co_return std::move(manifest);
        }
      }
    } catch (...) {
      disable(kj::getCaughtExceptionAsKj());
    }
    ++misses;
    co_return std::nullopt;
  }

  kj::Promise<void> store(uint64_t before, const state::Manifest& manifest, std::string bytes) {
    if (!before || before != ticket() || manifest.status != "active") co_return;
    try {
      co_await cache.write(manifest.tenantId, {manifest.revision, std::move(bytes)});
    } catch (const kj::Exception& error) {
      disable(error);
    }
  }

  std::string json() const {
    return std::string("{\"enabled\":") + (enabled ? "true" : "false") +
        ",\"hits\":" + std::to_string(hits) + ",\"misses\":" + std::to_string(misses) +
        ",\"replayed\":" + std::to_string(replayed) + ",\"resets\":" + std::to_string(resets) + "}";
  }

private:
  ManifestCache cache;
  uint64_t generation = 1, hits = 0, misses = 0, replayed = 0, resets = 0;
  bool enabled = false;
  size_t invalidating = 0;

  void disable(const kj::Exception& error) {
    enabled = false;
    KJ_LOG(WARNING, "manifest cache disabled", error);
  }
};

}  // namespace coworkerd::catalog
