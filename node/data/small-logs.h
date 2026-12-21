#pragma once

#include "owner-log.h"
#include "object-store.h"

#include <kj/debug.h>
#include <algorithm>
#include <ranges>
#include <set>

namespace coworkerd::data {

#ifdef MEASURE_UPLOAD_PAGES
// Sample the payloads at the end of each borrow, and as encoded output
// replaces winning blocks. The test runs one periodic pack on this loop.
struct UploadPagePeak {
  uint64_t peak = 0, blocks = 0;
  bool enabled = false;

  void borrow(const Commit& commit, const std::map<uint32_t, std::string>& pages) {
    if (!enabled) return;
    uint64_t bytes = 0;
    for (const auto& [number, data]: pages) bytes += data.size();
    auto width = commit.payload.pageSize;
    peak = std::max(peak, bytes + commit.payload.frames.size() / (width + 24) * width);
  }
  void output(uint64_t encoded, uint32_t width) {
    // Include one expanded page even during header and trailer emission.
    peak = std::max(peak, blocks + encoded + width);
  }
};
inline thread_local UploadPagePeak uploadPages;
#endif

// Both live and recovered owners lend one validated commit at a time.
// Keep lengths for partitioning, then reread only the chosen request.
class SmallLogs {
  struct Frame { uint32_t page, bytes, minimum = 0; };
  struct Row {
    uint32_t width, count;
    std::vector<Frame> frames;
  };
  std::vector<Row> rows;
  uint64_t base, limit;
  static uint32_t number(std::string_view data) {
    auto p = reinterpret_cast<const unsigned char*>(data.data());
    return uint32_t(p[0]) << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2]) << 8 | p[3];
  }

public:
  SmallLogs(uint64_t base, uint64_t limit): base(base), limit(limit) {}

  void measure(const Commit& entry) {
    auto width = entry.payload.pageSize;
    std::string_view frames(entry.payload.frames);
    KJ_REQUIRE(entry.number == base + rows.size() + 1 && !frames.empty() &&
        frames.size() % (width + 24) == 0, "invalid measured commit");
    Row row{width, number(frames.substr(frames.size() - (width + 24) + 4)), {}};
    row.frames.reserve(frames.size() / (width + 24));
    while (!frames.empty()) {
      auto block = ltx::compressPage(frames.substr(24, width));
      row.frames.push_back({number(frames), uint32_t(block.size())});
      frames.remove_prefix(width + 24);
    }
    rows.push_back(std::move(row));
  }

  // Adding a commit can shrink a log. Find the furthest fitting end
  // within each page-size run, including after an oversized prefix.
  // Starting the next log later can only remove pages from it.
  std::vector<uint64_t> partition(const ltx::Codec& codec, size_t slots = SIZE_MAX) {
    // For each page that cannot be truncated again, record the
    // smallest block any remaining rewrite can leave. Charge it once
    // per candidate log. This also bounds scans of cycling hot sets.
    std::map<uint32_t, uint32_t> later;
    uint32_t through = UINT32_MAX;
    for (size_t i = rows.size(); i-- > 0;) {
      if (i + 1 < rows.size() && rows[i].width != rows[i + 1].width) {
        later.clear();
        through = UINT32_MAX;
      }
      through = std::min(through, rows[i].count);
      for (auto& frame: std::views::reverse(rows[i].frames)) {
        if (frame.page > through) continue;
        auto& least = later[frame.page];
        if (!least || frame.bytes < least) least = frame.bytes;
        frame.minimum = least;
      }
    }
    later.clear();
    std::vector<uint64_t> ends;
    for (size_t start = 0; start < rows.size();) {
      auto end = start;
      ltx::LogSize layout;
      uint64_t minimum = 0;
      for (auto i = start; i < rows.size() && rows[i].width == rows[start].width; ++i) {
        for (auto frame: rows[i].frames) {
          if (frame.minimum && !layout.contains(frame.page)) minimum += frame.minimum;
          layout.put(frame.page, frame.bytes);
        }
        if (minimum > limit) break;
        layout.truncate(rows[i].count);
        if (codec.logFits(layout, rows[i].width, limit)) end = i + 1;
      }
      if (end == start || ends.size() == slots)
        kj::throwFatalException(storageFailure(kj::Exception::Type::OVERLOADED,
            kj::str("small logs exceed request or replay limit")));
      ends.push_back(base + end);
      start = end;
    }
    return ends;
  }

  class Request {
    const SmallLogs& batch;
    std::map<uint32_t, const Frame*> winners;
    std::map<uint32_t, std::string> packed;
    uint64_t remaining;
    uint32_t width;

  public:
    Request(const SmallLogs& batch, const File& file)
        : batch(batch), remaining(batch.limit), width(batch.rows.at(file.start - batch.base - 1).width) {
      for (auto i = file.start - batch.base - 1; i < file.end - batch.base; ++i) {
        const auto& row = batch.rows.at(i);
        KJ_REQUIRE(row.width == width);
        for (auto& frame: row.frames) winners[frame.page] = &frame;
        winners.erase(winners.upper_bound(row.count), winners.end());
      }
    }

    void add(const Commit& entry) {
      auto& row = batch.rows.at(entry.number - batch.base - 1);
      std::string_view data(entry.payload.frames);
      KJ_REQUIRE(entry.payload.pageSize == width && data.size() == row.frames.size() * (width + 24));
      for (auto& frame: row.frames) {
        KJ_REQUIRE(number(data) == frame.page);
        auto found = winners.find(frame.page);
        if (found != winners.end() && found->second == &frame) {
          auto block = ltx::compressPage(data.substr(24, width));
          KJ_REQUIRE(block.size() == frame.bytes && frame.bytes <= remaining, "changed small log block");
          remaining -= frame.bytes;
          packed.emplace(frame.page, std::move(block));
        }
        data.remove_prefix(width + 24);
      }
#ifdef MEASURE_UPLOAD_PAGES
      uploadPages.borrow(entry, packed);
      uploadPages.blocks = batch.limit - remaining;
#endif
    }

    ltx::Pages pages() {
      KJ_REQUIRE(packed.size() == winners.size(), "missing small log pages");
      return [blocks = std::move(packed), width = width](const ltx::Page& sink) mutable {
        while (!blocks.empty()) {
          auto page = blocks.extract(blocks.begin());
          auto bytes = ltx::expandPage(page.mapped(), width);
#ifdef MEASURE_UPLOAD_PAGES
          uploadPages.blocks -= page.mapped().size();
#endif
          auto key = page.key();
          page = {};
          sink(key, bytes);
        }
      };
    }
  };
};

}  // namespace coworkerd::data
