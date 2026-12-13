#include "partner-log.h"

#include <kj/debug.h>
#include <kj/vector.h>

#include <algorithm>
#include <bit>
#include <exception>
#include <map>
#include <set>
#include <tuple>

namespace coworkerd::data {
namespace {

using Append = rpc::Append::Reader;

struct StreamId {
  Database database;
  uint32_t shard;
  Term term;

  auto fields() const {
    return std::tie(database.object.namespaceId, database.object.objectId, database.number, shard, term);
  }
  bool operator<(const StreamId& other) const { return fields() < other.fields(); }

  Shard scope() const { return {database.object.namespaceId, shard}; }
  PartnerPosition position(uint64_t through) const { return {database, shard, term, through}; }
};

StreamId identify(rpc::Position::Reader pos) {
  auto shard = pos.getShard();
  auto db = pos.getDatabase();
  auto ns = shard.getNamespaceId();
  auto object = db.getObjectId();
  return {{{{ns.begin(), ns.size()}, {object.begin(), object.size()}}, db.getNumber()},
      shard.getShard(), {shard.getGeneration(), shard.getTerm()}};
}

bool validId(std::string_view id) {
  return id.size() == 64 && id.find_first_not_of("0123456789abcdef") == std::string_view::npos;
}

struct Metadata {
  int64_t time;
  uint64_t pre, post;
  uint32_t pageSize;
  bool prefixInBucket;
  bool operator==(const Metadata&) const = default;
};

Metadata metadata(Append part) {
  return {part.getUnixMs(), part.getPreChecksum(), part.getPostChecksum(), part.getPageSize(), part.getPrefixInBucket()};
}

std::string_view bytes(Append part) {
  auto data = part.getFrames();
  return {reinterpret_cast<const char*>(data.begin()), data.size()};
}

struct Partial {
  Metadata meta;
  uint64_t total;
  std::string frames;
};

uint32_t bigEndian(const char* p) {
  auto b = reinterpret_cast<const uint8_t*>(p);
  return uint32_t(b[0]) << 24 | uint32_t(b[1]) << 16 | uint32_t(b[2]) << 8 | b[3];
}

// Only page images and the final database size contribute to a commit.
// A retry can have different WAL salts, checksums and superseded frames.
struct Changes {
  uint32_t count = 0;
  std::map<uint32_t, std::string_view> pages;
  bool operator==(const Changes&) const = default;
};

std::optional<Changes> decode(uint32_t pageSize, std::string_view frames) {
  Changes result;
  if (pageSize < 512 || pageSize > 65536 || !std::has_single_bit(pageSize)) return {};
  size_t stride = 24 + pageSize;
  if (frames.empty() || frames.size() % stride) return {};
  while (!frames.empty()) {
    auto page = bigEndian(frames.data());
    result.count = bigEndian(frames.data() + 4);
    if (!page || page == 0x40000000u / pageSize + 1 || (result.count != 0) != (frames.size() == stride)) return {};
    result.pages[page] = frames.substr(24, pageSize);
    frames.remove_prefix(stride);
  }
  result.pages.erase(result.pages.upper_bound(result.count), result.pages.end());
  return result;
}

struct Writing {
  Commit commit;
  kj::ForkedPromise<PartnerReply> reply;
};

struct Stream {
  std::map<uint64_t, Partial> parts;
  std::map<uint64_t, Writing> writing;
  // Keep only the unuploaded index here. The disk owns the frames.
  std::map<uint64_t, size_t> flushed;
  std::optional<kj::ForkedPromise<void>> uploading;
  std::optional<kj::ForkedPromise<void>> trimming;
  unsigned users = 0;
  uint64_t target = 0;
  uint64_t through = 0;
  uint64_t bucket = 0;
  uint64_t notified = 0;
  uint64_t lastNotice = 0;
  std::optional<uint64_t> since;

  void advance() {
    through = std::max(through, bucket);
    while (through != UINT64_MAX && flushed.contains(through + 1)) ++through;
  }

  PartnerReply reply(const StreamId& id, uint64_t number) const {
    if (number > through) return {PartnerReply::PENDING, {}};
    return {PartnerReply::FLUSHED, id.position(through)};
  }
};

using Fence = std::tuple<std::string, uint32_t, Term>;
Fence fence(const Shard& shard, Term term) { return {shard.namespaceId, shard.number, term}; }

}  // namespace

struct PartnerLog::State final: kj::TaskSet::ErrorHandler {
  std::string nodeId;
  PartnerIO& io;
  uint64_t interval, limit;
  const ltx::Codec& codec;
  std::map<StreamId, Stream> streams;
  std::set<Fence> closing, finished;
  std::map<Fence, kj::ForkedPromise<void>> finishing;
  bool stopping = false;
  std::optional<kj::ForkedPromise<void>> leaving;
  bool pressureActive = false;
  bool pressureAgain = false;
  // A queued reply may be consumed after the log was destroyed.
  struct Epoch { PartnerIO& io; };
  std::shared_ptr<Epoch> epoch = std::make_shared<Epoch>(io);
  kj::TaskSet tasks{*this};
  kj::Canceler canceler;

  void taskFailed(kj::Exception&& error) override { KJ_LOG(ERROR, error); }

  State(std::string nodeId, PartnerIO& io, uint64_t interval, uint64_t limit, const ltx::Codec& codec)
      : nodeId(std::move(nodeId)), io(io), interval(interval), limit(limit), codec(codec) {}

  // The disk owns the term's database list. Only streams with outstanding
  // work need memory between pages. The first tick after restart treats
  // recovered frames without a clock sample as due.
  static constexpr uint32_t PAGE = 32;

  RecoveryPage recover(const std::string& cursor) {
    auto page = io.recover(cursor, PAGE);
    KJ_REQUIRE(page.positions.size() <= PAGE && (page.next.empty() || page.next != cursor));
    return page;
  }

  using Entry = std::pair<const StreamId, Stream>;
  Entry& load(StreamId key, const PartnerRecovery* recovery) {
    if (auto it = streams.find(key); it != streams.end()) return *it;
    Stream stream;
    if (recovery) {
      auto& pos = recovery->durable;
      KJ_REQUIRE(pos.database == key.database && pos.term == key.term && pos.shard == key.shard);
      stream.bucket = recovery->uploadedThrough;
      stream.notified = recovery->notifiedThrough;
      KJ_REQUIRE(stream.notified <= stream.bucket);
      io.replay(pos, [&](const Commit& c) {
        KJ_REQUIRE(c.database == pos.database && c.term == pos.term && c.shard == pos.shard && c.number);
        if (c.number > stream.bucket) stream.flushed.emplace(c.number, c.payload.frames.size());
      });
      stream.advance();
      KJ_REQUIRE(stream.through == pos.through, "incomplete partner replay");
    }
    return *streams.emplace(std::move(key), std::move(stream)).first;
  }

  Entry& lookup(StreamId key) {
    if (auto it = streams.find(key); it != streams.end()) return *it;
    auto recovery = io.lookup(key.position(0));
    return load(std::move(key), recovery ? &*recovery : nullptr);
  }

  void release(const StreamId& id, Stream& stream) {
    if (!stream.parts.empty() || !stream.writing.empty() || stream.uploading || stream.trimming || stream.users)
      return;
    if (stream.flushed.empty()) streams.erase(id);
  }

  // A lost RPC reply must not cancel disk I/O. The task owns the operation
  // and callers share its result, even when the last caller goes away.
  template <typename T, typename Start>
  kj::Promise<T> run(kj::ForkedPromise<T>& shared, Start start) {
    auto pair = kj::newPromiseAndFulfiller<T>();
    auto out = pair.fulfiller.get();
    shared = pair.promise.fork();
    auto result = shared.addBranch();
    tasks.add(start().then([out](auto&&... result) { out->fulfill(kj::mv(result)...); },
        [out](kj::Exception&& error) { out->reject(kj::mv(error)); }).attach(kj::mv(pair.fulfiller)));
    return result;
  }

  kj::Promise<PartnerReply> append(Append part, uint64_t now) {
    if (stopping || io.admissionClosed()) return PartnerReply{PartnerReply::ADMISSION_CLOSED, {}};
    auto p = part.getPosition();
    auto n = p.getCommit();
    auto size = part.getPageSize();
    auto total = part.getTotalBytes();
    auto offset = part.getOffset();
    auto chunk = bytes(part);
    const PartnerReply invalid{PartnerReply::INVALID, {}};
    if (!n || !std::has_single_bit(size) ||
        size < 512 || size > 65536 || total % (size + 24) ||
        chunk.empty() || chunk.size() > (4u << 20) || total > std::string().max_size() ||
        offset > total || chunk.size() > total - offset || !io.acceptsRecord(part)) return invalid;
    auto key = identify(p);
    if (!key.term.number || !key.term.generation || !validId(key.database.object.namespaceId) ||
        !validId(key.database.object.objectId)) return invalid;
    auto shard = key.scope();
    if (closing.contains(fence(shard, key.term)) || io.fenced(shard, key.term))
      return PartnerReply{PartnerReply::TERM_OVER, {}};

    if (io.diskFull()) {
      relievePressure();
      return PartnerReply{PartnerReply::FULL, {}};
    }

    auto& [id, stream] = lookup(std::move(key));
    ++stream.users;
    KJ_DEFER(--stream.users; release(id, stream));
    auto meta = metadata(part);
    // An outstanding write is not a durable position. A later piece of
    // an admitted transaction must still match the original proof bit.
    if (offset == 0 && n - 1 > stream.through && !meta.prefixInBucket)
      return PartnerReply{PartnerReply::OUT_OF_ORDER, {}, id.position(stream.through)};
    std::string assembled;
    if (offset == 0) {
      stream.parts.erase(n);
      if (chunk.size() != total) {
        stream.parts.emplace(n, Partial{meta, total, std::string(chunk)});
        return PartnerReply{PartnerReply::PENDING, {}};
      }
    } else {
      auto it = stream.parts.find(n);
      if (it == stream.parts.end() || it->second.meta != meta ||
          it->second.total != total || it->second.frames.size() != offset) return invalid;
      it->second.frames.append(chunk);
      if (it->second.frames.size() < total) return PartnerReply{PartnerReply::PENDING, {}};
      assembled = std::move(it->second.frames);
      stream.parts.erase(it);
      chunk = assembled;
    }

    auto changes = decode(size, chunk);
    if (!changes) return invalid;
    // A range starting at commit one must stand alone, even if stored
    // under a small-log name. decode() already excluded the lock page.
    constexpr uint64_t checksumBit = uint64_t{1} << 63;
    if (!(meta.post & checksumBit)) return invalid;
    if (n == 1) {
      auto count = changes->count;
      auto lockPage = 0x40000000u / size + 1;
      if (meta.pre != 0 || changes->pages.size() != count - (count >= lockPage)) return invalid;
    } else if (!(meta.pre & checksumBit)) {
      return invalid;
    }
    auto matches = [&](const Commit& old) {
      return old.payload.unixMs == meta.time && old.preChecksum == meta.pre &&
          old.postChecksum == meta.post && old.payload.pageSize == size &&
          decode(size, old.payload.frames) == changes;
    };
    if (auto it = stream.writing.find(n); it != stream.writing.end()) {
      if (!matches(it->second.commit)) return invalid;
      return it->second.reply.addBranch();
    }
    if (stream.flushed.contains(n)) {
      bool same = false;
      io.replay(id.position(n), [&](const Commit& old) {
        if (old.number == n) same = matches(old);
      });
      return same ? stream.reply(id, n) : invalid;
    }
    if (n <= stream.through) return stream.reply(id, n);
    if (assembled.empty()) assembled = chunk;
    Commit commit{id.database, id.shard, id.term, n, meta.pre, meta.post, {meta.time, size, std::move(assembled)}};
    auto& entry = stream.writing.emplace(n, Writing{std::move(commit), nullptr}).first->second;
    return run(entry.reply, [&] { return flush(id, stream, n, now, meta.prefixInBucket); });
  }

  kj::Promise<PartnerReply> flush(const StreamId& id, Stream& stream, uint64_t n, uint64_t now,
      bool prefixInBucket) {
    KJ_DEFER(stream.writing.erase(n); release(id, stream));
    auto& commit = stream.writing.at(n).commit;
    try {
      co_await io.appendAndFlush(commit, prefixInBucket);
    } catch (...) {
      if (!io.diskFull()) throw;
      relievePressure();
      co_return PartnerReply{PartnerReply::FULL, {}};
    }
    if (n <= stream.bucket) {
      // The notice was persisted before this delayed write reached disk.
      co_await cover(id, stream, stream.bucket, false, true);
    } else {
      auto start = std::max(now, stream.lastNotice);
      if (stream.flushed.empty() || (stream.since && start < *stream.since)) stream.since = start;
      stream.flushed.emplace(n, commit.payload.frames.size());
      if (prefixInBucket && n - 1 > stream.bucket) {
        // The flush persisted the proof together with the commit. It
        // permits reclamation, but does not retire the alarm evidence.
        stream.bucket = n - 1;
        stream.flushed.erase(stream.flushed.begin(), stream.flushed.lower_bound(n));
        stream.advance();
        co_await cover(id, stream, stream.bucket, false, true);
      } else {
        stream.advance();
      }
    }
    if (io.diskFull()) relievePressure();
    co_return stream.reply(id, n);
  }

  // Serialize durable watermarks for this stream. A slow create or trim
  // cannot undo a newer owner notice, including its alarm evidence.
  kj::Promise<void> cover(const StreamId& id, Stream& stream, uint64_t n, bool owner,
      bool lateWrite = false, uint64_t now = 0) {
    ++stream.users;
    KJ_DEFER(--stream.users; release(id, stream));
    while (stream.trimming) co_await stream.trimming->addBranch();
    if (!lateWrite && n <= (owner ? stream.notified : stream.bucket)) co_return;
    if (lateWrite) n = stream.bucket;
    co_await run(stream.trimming.emplace(nullptr), [&] { return trim(id, stream, n, owner, now); });
  }

  kj::Promise<void> trim(const StreamId& id, Stream& stream, uint64_t n, bool owner, uint64_t now) {
    KJ_DEFER(stream.trimming.reset(); release(id, stream));
    co_await io.trim(id.position(n), owner);
    if (owner) {
      stream.notified = n;
      stream.lastNotice = now;
      stream.since = now;
    }
    stream.bucket = std::max(stream.bucket, n);
    stream.advance();
    stream.flushed.erase(stream.flushed.begin(), stream.flushed.upper_bound(stream.bucket));
    if (stream.flushed.empty()) stream.since.reset();
  }

  kj::Promise<void> uploaded(PartnerPosition pos, uint64_t now) {
    auto& [id, stream] = lookup(StreamId{pos.database, pos.shard, pos.term});
    return cover(id, stream, pos.through, true, false, now);
  }

  kj::Promise<void> upload(const StreamId& id, Stream& stream) {
    if (stream.flushed.empty()) return kj::READY_NOW;
    stream.target = stream.flushed.rbegin()->first;
    if (stream.uploading) return stream.uploading->addBranch();
    return run(stream.uploading.emplace(nullptr), [&] { return publish(id, stream); });
  }

  // Replay order need not be commit order. Limit staging to one candidate.
  std::optional<std::string> encode(const StreamId& id, uint64_t first, uint64_t last) {
    std::map<uint64_t, Commit> records;
    io.replay(id.position(last), [&](const Commit& c) {
      if (c.number >= first && c.number <= last) records.emplace(c.number, c);
    });
    KJ_REQUIRE(records.size() == last - first + 1, "missing partner commit");
    auto& start = records.begin()->second;
    auto format = codec.outputFormat();
    ltx::Header header{format.version, format.flags, start.payload.pageSize, 0,
        first, last, start.preChecksum, records.rbegin()->second.payload.unixMs};
    uint64_t post = header.preChecksum;
    std::map<uint32_t, std::string_view> pages;
    for (auto& [number, c] : records) {
      KJ_REQUIRE(c.payload.pageSize == header.pageSize && c.preChecksum == post, "broken partner chain");
      auto changes = decode(header.pageSize, c.payload.frames);
      KJ_REQUIRE(changes.has_value(), "bad partner WAL");
      post = c.postChecksum;
      header.pageCount = changes->count;
      pages.erase(pages.upper_bound(header.pageCount), pages.end());
      for (auto [page, image] : changes->pages) pages[page] = image;
    }
    std::optional<std::string> result{std::in_place};
    codec.write(header, post, [&](const ltx::Page& page) {
      for (auto [number, image] : pages) page(number, image);
    }, [&](std::string_view chunk) {
      if (!result) return;
      if (chunk.size() > limit - result->size()) result.reset();
      else result->append(chunk);
    });
    KJ_REQUIRE(!result || !result->empty(), "empty partner log");
    return result;
  }

  kj::Promise<void> publish(const StreamId& id, Stream& stream) {
    KJ_DEFER(stream.uploading.reset(); release(id, stream));
    for (;;) {
      auto it = stream.flushed.begin();
      if (it == stream.flushed.end() || it->first > stream.target) co_return;
      KJ_REQUIRE(stream.bucket != UINT64_MAX && it->first == stream.bucket + 1,
          "cannot upload across a missing partner commit");
      auto first = it->first;
      auto last = first;
      uint64_t raw = it->second;
      while (++it != stream.flushed.end() && it->first <= stream.target &&
          it->first == last + 1 &&
          raw <= limit && it->second <= limit - raw) {
        raw += it->second;
        last = it->first;
      }
      // WAL size bounds staging. The create limit applies to the complete
      // encoded file, including the index, trailer and compression overhead.
      auto encoded = encode(id, first, last);
      while (!encoded) {
        KJ_REQUIRE(first != last, "single partner commit exceeds conditional create limit");
        last = first + (last - first) / 2;
        encoded = encode(id, first, last);
      }
      FileKey key{id.database, {File::SMALL_LOG, first, last, id.term}};
      if (id.database.number == 0) {
        co_await io.ensureHint({id.scope(), id.database.object.objectId, id.term, last, 0});
        // A verified notice may have overtaken the hint.
        if (first <= stream.bucket) continue;
      }
      co_await io.createSmallLog(key, std::move(*encoded));
      co_await cover(id, stream, last, false);
    }
  }

  void relievePressure() {
    if (stopping) return;  // The final drain waits for every admitted write.
    if (pressureActive) {
      pressureAgain = true;
      return;
    }
    tasks.add(pressure());
  }

  kj::Promise<void> pressure() {
    pressureActive = true;
    KJ_DEFER(pressureActive = false);
    do {
      pressureAgain = false;
      co_await drain({}, 0, true);
    } while (pressureAgain);
  }

  kj::Promise<void> drain(std::optional<Fence> scope, uint64_t now, bool force) {
    std::string cursor;
    std::exception_ptr failure;
    do {
      auto page = recover(cursor);
      kj::Vector<kj::Promise<void>> jobs;
      for (auto& entry : page.positions) {
        auto& pos = entry.durable;
        StreamId key{pos.database, pos.shard, pos.term};
        if (scope && fence(key.scope(), key.term) != *scope) continue;
        auto& [id, stream] = load(std::move(key), &entry);
        if (stream.flushed.empty()) {
          release(id, stream);
        } else if (force || !stream.since || (now >= *stream.since && (now - *stream.since) / 3 >= interval)) {
          jobs.add(upload(id, stream));
        }
      }
      try {
        co_await kj::joinPromises(jobs.releaseAsArray());
      } catch (...) {
        // One oversized commit or failed create must not starve later pages.
        if (!failure) failure = std::current_exception();
      }
      cursor = std::move(page.next);
    } while (!cursor.empty());
    if (failure) std::rethrow_exception(failure);
  }

  kj::Promise<PartnerPage> finish(Shard shard, Term term, Term successor,
      std::string cursor, uint32_t pageLimit) {
    KJ_REQUIRE(term < successor && term.number && term.generation && pageLimit);
    auto prefix = shard.namespaceId + "/" + std::to_string(shard.number) + "/" +
        std::to_string(term.generation) + "/" + std::to_string(term.number) + "/" +
        std::to_string(successor.generation) + "/" + std::to_string(successor.number) + "/";
    if (!cursor.empty()) {
      KJ_REQUIRE(cursor.starts_with(prefix) && cursor.size() > prefix.size(), "wrong finish cursor");
      cursor.erase(0, prefix.size());
    }
    auto key = fence(shard, term);
    if (!finished.contains(key)) {
      auto [it, inserted] = finishing.try_emplace(key, nullptr);
      if (inserted) {
        closing.insert(key);
        co_await run(it->second, [&] { return close(shard, term); });
      } else {
        co_await it->second.addBranch();
      }
    }
    auto answer = co_await io.uploadedFor(shard, term, cursor, pageLimit);
    KJ_REQUIRE(answer.next.empty() || answer.next != cursor, "stalled finish cursor");
    KJ_REQUIRE(answer.shard == shard && answer.term == term && answer.databases.size() <= pageLimit);
    answer.nodeId = nodeId;
    if (!answer.next.empty()) answer.next = prefix + answer.next;
    co_return answer;
  }

  kj::Promise<void> settle(std::optional<Fence> scope) {
    kj::Vector<kj::Promise<PartnerReply>> writes;
    for (auto it = streams.begin(); it != streams.end();) {
      auto& [id, stream] = *it++;
      if (scope && fence(id.scope(), id.term) != *scope) continue;
      stream.parts.clear();
      for (auto& [n, write] : stream.writing) writes.add(write.reply.addBranch());
      release(id, stream);
    }
    co_await kj::joinPromises(writes.releaseAsArray());
  }

  kj::Promise<void> close(Shard shard, Term term) {
    KJ_DEFER(finishing.erase(fence(shard, term)));
    co_await settle(fence(shard, term));
    if (!io.fenced(shard, term)) co_await io.fenceAndFlush(shard, term);
    co_await drain(fence(shard, term), 0, true);
    finished.insert(fence(shard, term));
    closing.erase(fence(shard, term));
  }

  kj::Promise<void> leavePermanently() {
    stopping = true;
    if (leaving) return leaving->addBranch();
    return run(leaving.emplace(nullptr), [this] { return stopAndDrain(); });
  }

  kj::Promise<void> stopAndDrain() {
    KJ_DEFER(leaving.reset());
    if (!io.admissionClosed()) co_await io.closeAdmissionAndFlush();
    co_await settle(std::nullopt);
    co_await drain({}, 0, true);
  }
};

PartnerLog::PartnerLog(std::string nodeId, PartnerIO& io, uint64_t interval, uint64_t limit,
    const ltx::Codec& codec)
    : state(std::make_unique<State>(std::move(nodeId), io, interval, limit, codec)) {}
PartnerLog::~PartnerLog() = default;

kj::Promise<PartnerReply> PartnerLog::append(Append part, uint64_t nowMs) {
  if (!state->io.membershipValid()) return PartnerReply{PartnerReply::LEASE_EXPIRED, {}};
  // Check at the consumer end of each branch, never on the shared flush.
  return kj::evalNow([&] { return state->append(part, nowMs); }).then(
      [epoch = std::weak_ptr(state->epoch)](PartnerReply reply) {
    auto current = epoch.lock();
    if (reply.cumulative && (!current || !current->io.membershipValid()))
      return PartnerReply{PartnerReply::LEASE_EXPIRED, {}};
    return reply;
  });
}

kj::Promise<void> PartnerLog::uploaded(PartnerPosition pos, uint64_t nowMs) {
  return state->canceler.wrap(state->uploaded(std::move(pos), nowMs));
}

kj::Promise<void> PartnerLog::tick(uint64_t nowMs) {
  if (state->stopping) return state->leavePermanently();
  return state->canceler.wrap(state->drain({}, nowMs, state->io.diskFull()));
}

kj::Promise<PartnerPage> PartnerLog::finish(Shard shard, Term previous, Term successor,
    std::string cursor, uint32_t limit) {
  return state->canceler.wrap(state->finish(std::move(shard), previous, successor, std::move(cursor), limit));
}

kj::Promise<void> PartnerLog::leavePermanently() {
  return state->leavePermanently();
}
}  // namespace coworkerd::data
