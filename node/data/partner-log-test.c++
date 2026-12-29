#include "partner-log.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <deque>
#include <map>
#include <set>
#include <tuple>
#include <utility>

namespace {
using namespace coworkerd::data;
using Message = capnp::MallocMessageBuilder;

const Shard shard{std::string(64, 'a'), 7};
const Shard tenantB{std::string(64, 'd'), 19};
const Term old{3}, successor{5};
Object onShard(uint32_t number, char suffix = 'b') {
  std::string id(16, '0');
  for (int i = 15; i >= 0; --i) {
    id[i] = "0123456789abcdef"[number & 15];
    number >>= 4;
  }
  return {shard.namespaceId, id + std::string(48, suffix)};
}
const Database db{onShard(shard.number), 0};
const Database facet{db.object, 12};
constexpr uint32_t pageSize = 512;
constexpr uint64_t checksumBit = uint64_t{1} << 63;

void put32(std::string& bytes, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) bytes.push_back(char(value >> shift));
}

std::string frame(uint32_t page, uint32_t count, char content) {
  std::string bytes;
  put32(bytes, page);
  put32(bytes, count);
  bytes.append(16, 's');
  bytes.append(pageSize, content);
  return bytes;
}

struct Record {
  uint64_t number;
  Database database = db;
  Term term = old;
  uint32_t shardNumber = shard.number;
  std::string frames = frame(uint32_t((number - 1) % 4 + 1),
      uint32_t(std::min<uint64_t>(number, 4)), char(number));
  int64_t time = int64_t(number + 100);
  uint64_t pre = number == 1 ? 0 : checksumBit | (number - 1);
  uint64_t post = checksumBit | number;
  bool proven = number == 1;
  uint32_t wirePageSize = pageSize;
  mutable std::shared_ptr<PartnerAttempt> sending = nullptr;

  kj::Promise<PartnerReply> send(PartnerLog& log, uint64_t now = 0,
      uint64_t offset = 0, uint64_t length = UINT64_MAX, uint64_t total = 0,
      std::optional<uint64_t> wireOffset = {}, bool anonymous = false) const {
    Message message;
    auto part = message.initRoot<rpc::Append>();
    auto pos = part.initPosition();
    auto scope = pos.initShard();
    scope.setNamespaceId(database.object.namespaceId.c_str());
    scope.setTerm(term);
    scope.setShard(shardNumber);
    auto object = pos.initDatabase();
    object.setObjectId(database.object.objectId.c_str());
    object.setNumber(database.number);
    pos.setCommit(number);
    part.setUnixMs(time);
    part.setPreChecksum(pre);
    part.setPostChecksum(post);
    part.setPageSize(wirePageSize);
    part.setPrefixInBucket(proven);
    part.setOffset(wireOffset.value_or(offset));
    part.setTotalBytes(total ? total : frames.size());
    auto chunk = std::string_view(frames).substr(offset, length);
    part.setFrames(kj::arrayPtr(reinterpret_cast<const kj::byte*>(chunk.data()), chunk.size()));
    PartnerAttempt* attempt = nullptr;
    if (!anonymous && (offset || chunk.size() != part.getTotalBytes())) {
      if (!offset && !sending) sending = std::make_shared<PartnerAttempt>();
      attempt = sending.get();
    }
    return log.append(part, now, attempt);  // The message dies before any asynchronous read.
  }
};

struct Gate {
  bool hold = false;
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> waiting;
  kj::Promise<void> pass() {
    if (!hold) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    waiting.push_back(kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }
  void release() {
    hold = false;
    for (auto& f : waiting) f->fulfill();
    waiting.clear();
  }
};

// A test codec makes the page sequence, complete byte count and header
// arguments observable without choosing the production encoding.
struct TestCodec: ltx::Codec {
  bool uniformRuns = false, extraByte = false;
  ltx::Format outputFormat() const override { return {3, 0}; }

  using Fields = std::array<uint64_t, 12>;
  ltx::Trailer write(const ltx::Header& h, uint64_t post, const ltx::Pages& pages,
      const ltx::Chunk& emit) const override {
    KJ_REQUIRE(h.version == outputFormat().version && h.flags == outputFormat().flags);
    KJ_REQUIRE(h.first == 1 ? h.preChecksum == 0 : (h.preChecksum & checksumBit) != 0);
    KJ_REQUIRE((post & checksumBit) != 0);
    Fields fields{h.pageSize, h.pageCount, h.first, h.last, h.preChecksum, uint64_t(h.timestampMs)};
    emit({reinterpret_cast<const char*>(fields.data()), sizeof(fields)});
    uint32_t previous = 0, count = 0;
    auto lockPage = 0x40000000u / h.pageSize + 1;
    pages([&](uint32_t page, std::string_view bytes) {
      KJ_REQUIRE(bytes.size() == h.pageSize && page > previous && page <= h.pageCount);
      KJ_REQUIRE(page != lockPage);
      ++count;
      previous = page;
      emit({reinterpret_cast<const char*>(&page), sizeof(page)});
      if (uniformRuns) {
        // A whole uniform page is a single run of known length.
        KJ_REQUIRE(std::all_of(bytes.begin(), bytes.end(), [&](char c) { return c == bytes.front(); }));
        emit(bytes.substr(0, 1));
      } else {
        emit(bytes);
      }
    });
    if (h.first == 1) {
      KJ_REQUIRE(count == h.pageCount - (h.pageCount >= lockPage));
    }
    emit({reinterpret_cast<const char*>(&post), sizeof(post)});
    if (extraByte) emit("x");
    return {post, 0};
  }

  ltx::Metadata read(uint64_t size, const ltx::ReadRange& range, const ltx::Page& page) const override {
    Fields f;
    std::memcpy(f.data(), range(0, sizeof(f)).data(), sizeof(f));
    uint64_t post;
    std::memcpy(&post, range(size - sizeof(post), sizeof(post)).data(), sizeof(post));
    auto format = outputFormat();
    ltx::Header h{format.version, format.flags, uint32_t(f[0]), uint32_t(f[1]), f[2], f[3], f[4], int64_t(f[5])};
    auto encodedSize = uniformRuns ? 1u : h.pageSize;
    for (size_t off = sizeof(f); off < size - sizeof(post); off += sizeof(uint32_t) + encodedSize) {
      uint32_t n;
      std::memcpy(&n, range(off, sizeof(n)).data(), sizeof(n));
      auto image = range(off + sizeof(n), encodedSize);
      if (uniformRuns) image.resize(h.pageSize, image.front());
      page(n, image);
    }
    return {h, {}, {post, 0}};
  }
};

struct Fake final: PartnerIO, TestCodec {
  Gate flush, create, evidence, fence, hint, departure, trimReply, discardGate;
  Gate workerGate;
  bool copyToWorker = false, failSettlement = false, persistWorker = false;
  unsigned settlements = 0;
  std::optional<Commit> worker;
  bool workerProof = false, loseSettlementReply = false;
  uint64_t workerReceipt = 0;
  bool closed = false, failDeparture = false, failAdmissionRead = false;
  bool failHint = false, omitReplay = false;
  bool loseHintReply = false;
  unsigned hintAttempts = 0;
  std::vector<AlarmHint> hints;
  bool loseFlushReply = false, loseTrimReply = false;
  unsigned fenceCalls = 0;
  std::optional<Term> stalledFence;
  bool unknownExistence = false, loseCreateReply = false;
  std::optional<Database> loseCreateFor;
  std::optional<std::pair<FileKey, std::string>> delayedCreate;
  bool failFlush = false, failCreate = false, failEvidence = false, failFence = false;
  bool full = false, lookupFails = false, expireDuringReplay = false;
  std::optional<Database> unreadable;
  mutable bool live = true;
  bool expireDuringNamespaceRead = false;
  std::optional<uint32_t> missingDatabase;
  std::optional<uint32_t> failingDatabase;
  static constexpr uint64_t overhead = 81;
  uint64_t recordLimit = UINT64_MAX;
  mutable unsigned lookups = 0, replays = 0;
  uint64_t limit = 4096;
  unsigned appends = 0;
  std::map<unsigned, Commit> unsynced;
  using Scope = std::tuple<std::string, uint32_t, Term>;
  using Key = std::tuple<Scope, std::string, uint32_t>;
  std::map<Key, size_t> rows;
  std::map<std::pair<size_t, uint64_t>, Commit> durable;
  std::set<size_t> active;
  std::map<Scope, std::set<size_t>> pending, roster;
  mutable size_t scanVisits = 0, scopedVisits = 0;
  uint32_t pageSizeLimit = 2;
  std::vector<PartnerRecovery> streams;
  std::vector<std::pair<Shard, Term>> fences;
  std::vector<std::pair<FileKey, std::string>> bucket;
  std::vector<FileKey> attempts;

  static Key key(const PartnerPosition& pos) {
    return {{pos.database.object.namespaceId, pos.shard, pos.term},
        pos.database.object.objectId, pos.database.number};
  }

  PartnerRecovery& stream(PartnerPosition pos) {
    auto [it, inserted] = rows.emplace(key(pos), streams.size());
    if (inserted) streams.push_back({pos, 0, 0});
    return streams.at(it->second);
  }

  void refresh(PartnerRecovery& s) {
    auto& pos = s.durable;
    auto index = size_t(&s - streams.data());
    auto scope = std::get<0>(key(pos));
    auto start = durable.lower_bound({index, 0});
    auto end = durable.upper_bound({index, UINT64_MAX});
    s.firstRetained = s.lastRetained = 0;
    if (start != end) {
      s.firstRetained = start->second.number;
      s.lastRetained = std::prev(end)->second.number;
    }
    // A closed facet stays enumerable, frames or not.
    if (start == end && !s.closedThrough) {
      active.erase(index);
      pending[scope].erase(index);
    } else {
      active.insert(index);
      pending[scope].insert(index);
    }
    pos.through = std::max(pos.through, s.uploadedThrough);
    while (pos.through < UINT64_MAX && durable.contains({index, pos.through + 1})) ++pos.through;
    if (s.lastRetained <= s.uploadedThrough) s.firstReceiptMs.reset();
    if (s.notifiedThrough >= std::max({s.uploadedThrough, s.lastRetained, s.settledThrough.value_or(0),
        s.closedThrough.value_or(0)}))
      roster[scope].erase(index);
  }

  void save(Commit c, bool proof = false, std::optional<uint64_t> now = {}) {
    auto& s = stream({c.database, c.shard, c.term, 0});
    auto index = size_t(&s - streams.data());
    auto scope = std::get<0>(key(s.durable));
    if (proof && c.number - 1 >= s.uploadedThrough) {
      if (c.number - 1 == s.uploadedThrough) {
        KJ_REQUIRE(!s.uploadedChecksum || *s.uploadedChecksum == c.preChecksum);
      }
      if (c.number - 1 > s.uploadedThrough) s.uploadedPageSize.reset();
      s.uploadedThrough = c.number - 1;
      s.uploadedChecksum = c.preChecksum;
    }
    if (c.number == s.uploadedThrough) {
      KJ_REQUIRE(!s.uploadedChecksum || *s.uploadedChecksum == c.postChecksum);
      s.uploadedChecksum = c.postChecksum;
      s.uploadedPageSize = c.payload.pageSize;
    }
    if (c.number > s.uploadedThrough) {
      if (s.lastRetained <= s.uploadedThrough) s.firstReceiptMs = now;
      else s.firstReceiptMs = std::min(s.firstReceiptMs, now);
    }
    if (c.number > s.notifiedThrough) roster[scope].insert(index);
    KJ_REQUIRE(durable.emplace(std::pair{index, c.number}, std::move(c)).second);
    refresh(s);
  }

  // The bucket as a non-owner reads it. Each named file ends at a verified
  // image. By default single-commit logs 1 to 16 of term old match Record's
  // defaults. Listings are complete scans in pages. Marks, and files listed
  // in objectFiles, are per exact database.
  struct BucketFile {
    uint64_t start, end, checksum;
    uint32_t pageSize;
    Term term = old;
    File::Kind kind = File::SMALL_LOG;
    std::optional<Term> previousCut = std::nullopt;
  };
  static std::map<std::string, BucketFile> defaultFiles() {
    std::map<std::string, BucketFile> result;
    for (uint64_t n = 1; n <= 16; ++n)
      result[std::to_string(n) + "-" + std::to_string(n)] = {n, n, checksumBit | n, pageSize};
    return result;
  }
  using Mark = std::tuple<std::string, std::string, uint32_t>;
  static Mark markOf(const Database& d) { return {d.object.namespaceId, d.object.objectId, d.number}; }
  std::set<Mark> deletedFacets;
  std::map<std::string, BucketFile> files = defaultFiles();
  std::map<Mark, std::map<std::string, BucketFile>> objectFiles;
  std::map<std::string, BucketFile>& filesOf(const Database& d) {
    auto it = objectFiles.find(markOf(d));
    return it == objectFiles.end() ? files : it->second;
  }
  Gate imageRead, markGate, verifyGate, createReply, settleReply;
  unsigned holdMark = 0;  // the mark read markGate holds, counting from one
  bool failMarkRead = false, failImageRead = false, cycleListing = false;
  bool later = false, retired = false;
  std::optional<PartnerImage> evidenceForOld;
  using Report = std::tuple<uint64_t, uint64_t, std::string, bool>;
  std::vector<Report> reports;
  void reportSettlement(const PartnerPosition& end, uint64_t first, const char* proof, bool conflict,
      const std::string& directory) override {
    KJ_REQUIRE(directory.empty() == (std::string_view(proof) == "original"));
    reports.emplace_back(first, end.through, proof, conflict);
  }
  kj::Promise<bool> hasSuccessor(Shard, Term term) override { return later && term == old; }
  kj::Promise<std::optional<PartnerImage>> verifyRetained(PartnerPosition pos, uint64_t held,
      std::vector<PartnerListedFile> files) override {
    if (!held) return verifyChain(std::move(pos), std::move(files));
    if (pos.database != db && held == 1 && !pos.through) return std::optional{PartnerImage{}};
    KJ_REQUIRE(later && (held == 2 || held == 3) && pos.term == old);
    ++verified;
    return evidenceForOld;
  }
  kj::Promise<std::string> supersede(PartnerPosition pos) override {
    KJ_REQUIRE(fenced(shard, old) && pos.term == old && !retired);
    auto index = rows.at(key(pos));
    auto& row = streams.at(index);
    KJ_REQUIRE(row.lastRetained == pos.through && row.durable.through == pos.through);
    durable.erase(durable.lower_bound({index, 0}), durable.upper_bound({index, pos.through}));
    refresh(row);
    rows.erase(key(pos));
    retired = true;
    return std::string("partner-superseded/2026-12-23");
  }

  unsigned markReads = 0, listed = 0, verified = 0, listPages = 0;
  bool secondScan = false;
  std::string calls;  // 'L' per listing, 'V' per verification
  std::deque<std::vector<std::vector<std::string>>> listings;
  std::vector<std::vector<std::string>> listing;

  kj::Promise<bool> facetDeleted(Database database) override {
    KJ_REQUIRE(database.number != 0, "mark read for database zero");
    auto n = ++markReads;
    KJ_REQUIRE(!failMarkRead, "facet mark read failed");
    // The reply reflects the bucket when the read was served.
    bool marked = deletedFacets.contains(markOf(database));
    if (n == holdMark) co_await markGate.pass();
    co_return marked;
  }

  kj::Promise<PartnerListingPage> listDatabase(Database database, std::string cursor) override {
    size_t index = 0;
    if (cursor.empty()) {
      ++listed;
      calls += 'L';
      co_await imageRead.pass();
      KJ_REQUIRE(!failImageRead, "bucket read failed");
      if (listings.empty()) {
        listing = {{}};
        for (auto& [name, file] : filesOf(database)) listing.front().push_back(name);
      } else {
        listing = std::move(listings.front());
        listings.pop_front();
      }
    } else {
      index = std::stoull(cursor);
    }
    KJ_REQUIRE(++listPages < 1000, "listing looped");
    // A cycling continuation points from the last page back to the first.
    auto next = index + 1 < listing.size() ? std::to_string(index + 1) :
        cycleListing ? std::string("0") : std::string();
    PartnerListingPage page{{}, next};
    for (auto& name: listing.at(index))
      page.files.push_back({name, std::to_string(later ? 1 : listed), later ? 1 : uint64_t(listed)});
    co_return page;
  }

  // Durable §3 as the fake applies it, to the given names only. A chain
  // starts at commit 1 and each file starts right after an end on it, in
  // any term. The image ending at the position wins. Otherwise a file of
  // the position's term on the chain that covers the next commit does.
  // Anything else is ineligible.
  kj::Promise<std::optional<PartnerImage>> verifyChain(PartnerPosition pos,
      std::vector<PartnerListedFile> selected) override {
    ++verified;
    calls += 'V';
    co_await verifyGate.pass();
    auto& files = filesOf(pos.database);
    std::vector<const BucketFile*> named;
    struct Boundary {
      const BucketFile* cut = nullptr;
      uint64_t through = UINT64_MAX;
    };
    std::map<Term, Boundary> boundaries;
    secondScan = !selected.empty();
    for (auto& row : selected) {
      if (row.etag != std::to_string(listed) || row.size != listed) secondScan = false;
      const auto& name = row.name;
      auto it = files.find(name);
      KJ_REQUIRE(it != files.end(), "missing listed file", name.c_str());
      auto& file = it->second;
      if (file.kind == File::CUT) {
        auto& cut = boundaries[file.term].cut;
        KJ_REQUIRE(!cut || (cut->start == file.start && cut->previousCut == file.previousCut),
            "distinct cuts in one term");
        cut = &file;
      } else {
        named.push_back(&file);
        if (file.kind == File::SNAPSHOT) {
          auto& through = boundaries[file.term].through;
          through = std::min(through, file.end);
        }
      }
    }
    // A line applies only to lower terms. A snapshot beyond an incoming
    // line cannot tighten it. The highest surviving cut starts the chain.
    uint64_t through = UINT64_MAX, required = 0;
    const BucketFile* higher = nullptr;
    for (auto it = boundaries.rbegin(); it != boundaries.rend(); ++it) {
      auto& boundary = it->second;
      auto cut = boundary.cut;
      if (cut && cut->start <= through && (!higher || higher->previousCut == cut->term)) {
        through = cut->start - 1;
        if (!higher) required = through;
        higher = cut;
      }
      boundary.through = through = std::min(through, boundary.through);
    }
    std::erase_if(named, [&](auto f) {
      auto line = boundaries.upper_bound(f->term);
      return line != boundaries.end() && f->end > line->second.through;
    });
    std::set<uint64_t> ends{0};
    for (bool grew = true; grew;) {
      grew = false;
      for (auto* f : named)
        if (ends.contains(f->start - 1) && ends.insert(f->end).second) grew = true;
    }
    // The exact ends include every eligible snapshot. For the gap check
    // alone a log can extend that prefix even when its start overlaps it.
    auto extent = *ends.rbegin();
    while (extent < required) {
      auto before = extent;
      for (auto* f : named)
        if (f->start - 1 <= extent) extent = std::max(extent, f->end);
      KJ_REQUIRE(extent > before, "gap before cut");
    }
    for (auto* f : named)
      if (f->end == pos.through && ends.contains(f->start - 1))
        co_return PartnerImage{f->end, f->checksum, f->pageSize};
    for (auto* f : named)
      if (f->term == pos.term && ends.contains(f->start - 1) && f->start <= pos.through + 1 &&
          f->end > pos.through)
        co_return PartnerImage{f->end, f->checksum, f->pageSize};
    co_return std::nullopt;
  }

  bool diskFull() const override { return full; }
  PartnerNamespace::Status status = PartnerNamespace::REGISTERED;
  bool uncertain = false, failDiscard = false, loseDiscardReply = false;
  size_t discardRequests = 0, discards = 0, trims = 0;
  PartnerNamespace namespaceState(std::string_view ns) const override {
    if (expireDuringNamespaceRead) live = false;
    if (ns == tenantB.namespaceId) return {PartnerNamespace::REGISTERED, 1024};
    KJ_REQUIRE(ns == shard.namespaceId && !uncertain, "uncertain namespace");
    return {status, status == PartnerNamespace::REMOVED ? 0u : 1024u};
  }

  kj::Promise<void> discardDeleted(PartnerPosition pos) override {
    ++discardRequests;
    auto proof = namespaceState(pos.database.object.namespaceId).status;
    KJ_REQUIRE(proof == PartnerNamespace::MARKED_DELETED || proof == PartnerNamespace::REMOVED);
    co_await discardGate.pass();
    KJ_REQUIRE(!failDiscard, "discard failed");
    if (worker && worker->database == pos.database && worker->term == pos.term && worker->shard == pos.shard)
      worker.reset();
    auto row = rows.find(key(pos));
    if (row == rows.end()) co_return;
    auto index = row->second;
    auto scope = std::get<0>(row->first);
    durable.erase(durable.lower_bound({index, 0}), durable.upper_bound({index, UINT64_MAX}));
    active.erase(index);
    pending[scope].erase(index);
    roster[scope].erase(index);
    rows.erase(row);
    streams[index] = {};
    ++discards;
    KJ_REQUIRE(!loseDiscardReply, "lost discard reply");
  }
  size_t closeRequests = 0, settleRequests = 0, settles = 0;
  bool failClose = false;
  kj::Promise<void> closeDeleted(PartnerPosition pos) override {
    ++closeRequests;
    KJ_REQUIRE(pos.database.number && deletedFacets.contains(markOf(pos.database)));
    KJ_REQUIRE(namespaceState(pos.database.object.namespaceId).status == PartnerNamespace::REGISTERED);
    KJ_REQUIRE(!failClose, "closure failed");
    auto through = pos.through;
    pos.through = 0;
    auto& s = stream(pos);
    s.closedThrough = std::max(through, s.closedThrough.value_or(0));
    refresh(s);
    co_return;
  }

  kj::Promise<void> settleDeleted(PartnerPosition pos) override {
    ++settleRequests;
    KJ_REQUIRE(pos.database.number && deletedFacets.contains(markOf(pos.database)));
    KJ_REQUIRE(namespaceState(pos.database.object.namespaceId).status == PartnerNamespace::REGISTERED);
    auto closed = lookup({pos.database, pos.shard, pos.term, 0});
    KJ_REQUIRE(closed.has_value() && closed->closedThrough && pos.through >= *closed->closedThrough,
        "settlement below the closure bound");
    co_await discardGate.pass();
    KJ_REQUIRE(!failDiscard, "settlement failed");
    if (worker && worker->database == pos.database && worker->term == pos.term && worker->shard == pos.shard)
      worker.reset();
    auto through = pos.through;
    pos.through = 0;
    auto& s = stream(pos);
    auto index = size_t(&s - streams.data());
    s.settledThrough = std::max({through, s.durable.through, s.settledThrough.value_or(0)});
    durable.erase(durable.lower_bound({index, 0}), durable.upper_bound({index, *s.settledThrough}));
    refresh(s);
    ++settles;
    co_await settleReply.pass();
    KJ_REQUIRE(!loseDiscardReply, "lost settlement reply");
  }

  bool membershipValid() const override { return live; }
  bool acceptsRecord(rpc::Append::Reader part) const override {
    return recordLimit >= overhead && part.getTotalBytes() <= recordLimit - overhead;
  }

  kj::Promise<void> appendAndFlush(const Commit& whole, bool prefixInBucket, uint64_t now) override {
    auto ticket = ++appends;
    if (copyToWorker) {
      worker = whole;
      workerProof = prefixInBucket;
      workerReceipt = now;
    }
    unsynced.emplace(ticket, whole);
    KJ_DEFER(unsynced.erase(ticket));
    co_await flush.pass();
    KJ_REQUIRE(!failFlush && !full, "failed flush");
    if (whole.database.object.namespaceId == shard.namespaceId && status != PartnerNamespace::REGISTERED)
      KJ_FAIL_REQUIRE("deleted before flush");
    if (auto row = rows.find(key({whole.database, whole.shard, whole.term, 0}));
        row != rows.end() && streams.at(row->second).settledThrough)
      KJ_FAIL_REQUIRE("settled before flush");
    save(std::move(unsynced.at(ticket)), prefixInBucket, now);
    KJ_REQUIRE(!loseFlushReply, "lost flush reply");
  }

  kj::Promise<void> settleFailedAppend(PartnerPosition pos) override {
    ++settlements;
    co_await workerGate.pass();
    KJ_REQUIRE(!failSettlement, "worker barrier failed");
    if (worker && worker->database == pos.database && worker->term == pos.term &&
        worker->shard == pos.shard && worker->number == pos.through) {
      if (persistWorker) save(std::move(*worker), workerProof, workerReceipt);
      worker.reset();
    }
    KJ_REQUIRE(!loseSettlementReply, "lost worker barrier reply");
  }

  kj::Promise<void> fenceAndFlush(Shard s, Term t) override {
    ++fenceCalls;
    co_await fence.pass();
    KJ_REQUIRE(!failFence && stalledFence != t, "failed fence");
    fences.emplace_back(s, t);
  }
  bool fenced(const Shard& s, Term t) const override {
    return std::find(fences.begin(), fences.end(), std::pair{s, t}) != fences.end();
  }

  kj::Promise<void> closeAdmissionAndFlush() override {
    co_await departure.pass();
    KJ_REQUIRE(!failDeparture, "close failed");
    closed = true;
  }
  bool admissionClosed() const override {
    KJ_REQUIRE(!failAdmissionRead, "unknown admission state");
    return closed;
  }

  std::optional<PartnerRecovery> lookup(const PartnerPosition& pos) const override {
    ++lookups;
    KJ_REQUIRE(!lookupFails);
    KJ_REQUIRE(unreadable != pos.database, "unreadable partner position");
    auto it = rows.find(key(pos));
    if (it == rows.end()) return {};
    return streams.at(it->second);
  }

  // Stable row indices, independently ordered for each scan.
  std::vector<size_t> backgroundOrder, scopedOrder;
  mutable size_t recoveryPages = 0;
  std::function<void()> beforeScan;
  RecoveryPage recover(const std::optional<PartnerScope>& scope, std::string cursor,
      uint32_t limit) const override {
    if (beforeScan) beforeScan();
    ++recoveryPages;
    auto entries = &active;
    std::set<size_t> obsolete;
    std::optional<Scope> filter;
    if (scope) {
      filter.emplace(scope->first.namespaceId, scope->first.number, scope->second);
      auto it = pending.find(*filter);
      entries = it == pending.end() ? &obsolete : &it->second;
    }
    if (status != PartnerNamespace::REGISTERED && (!scope || scope->first.namespaceId == shard.namespaceId)) {
      if (entries != &obsolete) obsolete = *entries;
      for (auto& [k, index] : rows) {
        auto& key = std::get<0>(k);
        if (std::get<0>(key) == shard.namespaceId && (!filter || key == *filter)) obsolete.insert(index);
      }
      entries = &obsolete;
    }
    auto& order = scope ? scopedOrder : backgroundOrder;
    if (!order.empty()) {
      RecoveryPage page;
      for (size_t i = cursor.empty() ? 0 : std::stoull(cursor); i < order.size(); ++i) {
        if (!entries->contains(order[i])) continue;
        if (page.positions.size() == std::min(limit, pageSizeLimit)) {
          page.next = std::to_string(i);
          break;
        }
        ++scanVisits;
        if (scope) ++scopedVisits;
        page.positions.push_back(streams.at(order[i]));
      }
      return page;
    }
    auto it = cursor.empty() ? entries->begin() : entries->lower_bound(std::stoull(cursor));
    RecoveryPage result;
    for (; it != entries->end() && result.positions.size() < std::min(limit, pageSizeLimit); ++it) {
      ++scanVisits;
      if (scope) ++scopedVisits;
      result.positions.push_back(streams.at(*it));
    }
    if (it != entries->end()) result.next = std::to_string(*it);
    return result;
  }

  Commit readCommit(const PartnerPosition& pos) const override {
    ++replays;
    auto it = durable.find({rows.at(key(pos)), pos.through});
    KJ_REQUIRE(!omitReplay && missingDatabase != pos.database.number && it != durable.end(), "incomplete partner replay");
    if (expireDuringReplay) live = false;
    return it->second;
  }

  kj::Promise<void> ensureHint(AlarmHint value) override {
    ++hintAttempts;
    co_await hint.pass();
    KJ_REQUIRE(!failHint, "hint failed");
    hints.push_back(std::move(value));
    KJ_REQUIRE(!loseHintReply, "lost hint reply");
  }

  kj::Promise<void> createSmallLog(FileKey key, std::string bytes) override {
    if (!key.database.number) {
      auto& object = key.database.object;
      auto count = namespaceState(object.namespaceId).shardCount;
      Shard scope{object.namespaceId, shardOf(object.objectId, count)};
      AlarmHint expected{scope, object.objectId, key.file.term, key.file.end, 0};
      KJ_REQUIRE(std::find(hints.begin(), hints.end(), expected) != hints.end());
    }
    KJ_REQUIRE(key.file.kind == File::SMALL_LOG && !bytes.empty() && bytes.size() <= limit);
    KJ_REQUIRE(std::any_of(streams.begin(), streams.end(), [&](auto& s) {
      return s.durable.database == key.database && s.durable.term == key.file.term &&
          (s.uploadedThrough >= key.file.start - 1 ||
              std::any_of(bucket.begin(), bucket.end(), [&](auto& entry) {
                auto& prior = entry.first;
                return prior.database == key.database && prior.file.term == key.file.term &&
                    prior.file.end == key.file.start - 1;
              }));
    }));
    attempts.push_back(key);
    co_await create.pass();
    bool lost = loseCreateReply || loseCreateFor == key.database;
    if (lost) delayedCreate.emplace(key, bytes);
    KJ_REQUIRE(!failCreate && !lost && failingDatabase != key.database.number, "create timed out");
    KJ_REQUIRE(!unknownExistence, "unresolved existence");
    if (std::none_of(bucket.begin(), bucket.end(), [&](auto& entry) { return key == entry.first; }))
      bucket.emplace_back(key, std::move(bytes));
    co_await createReply.pass();
  }

  kj::Promise<PartnerRecovery> trim(PartnerPosition pos, bool owner, uint64_t now) override {
    co_await evidence.pass();
    KJ_REQUIRE(!failEvidence, "failed to remember");
    if (pos.database.object.namespaceId == shard.namespaceId && status != PartnerNamespace::REGISTERED)
      KJ_FAIL_REQUIRE("deleted before trim");
    ++trims;
    auto n = pos.through;
    pos.through = 0;
    auto& s = stream(pos);
    auto index = size_t(&s - streams.data());
    if (n > s.uploadedThrough) {
      s.uploadedThrough = n;
      auto it = durable.find({index, n});
      s.uploadedChecksum.reset();
      s.uploadedPageSize.reset();
      if (it != durable.end()) {
        s.uploadedChecksum = it->second.postChecksum;
        s.uploadedPageSize = it->second.payload.pageSize;
      }
    }
    if (owner && n > s.notifiedThrough) {
      s.notifiedThrough = n;
      s.lastNoticeMs = now;
    }
    durable.erase(durable.lower_bound({index, 0}), durable.upper_bound({index, n}));
    refresh(s);
    auto result = s;
    co_await trimReply.pass();
    KJ_REQUIRE(!loseTrimReply, "lost trim reply");
    co_return result;
  }

  kj::Promise<PartnerPage> uploadedFor(Shard shard, Term term, std::string cursor, uint32_t limit) override {
    KJ_REQUIRE(fenced(shard, term));
    KJ_REQUIRE(!retired || shard == tenantB, "local settlement cannot vote");
    PartnerPage result{"", shard, term, {}, {}};
    auto& ids = roster[{shard.namespaceId, shard.number, term}];
    auto it = cursor.empty() ? ids.begin() : ids.lower_bound(std::stoull(cursor));
    for (; it != ids.end() && result.databases.size() < limit; ++it)
      result.databases.push_back(streams.at(*it).durable.database);
    if (it != ids.end()) result.next = std::to_string(*it);
    return result;
  }
};

void confirmed(PartnerReply reply, uint64_t through, const Database& database = db, Term term = old) {
  KJ_REQUIRE(reply.status == PartnerReply::FLUSHED && reply.cumulative.has_value() && !reply.resumeFrom);
  KJ_REQUIRE(reply.cumulative->database == database && reply.cumulative->term == term);
  KJ_REQUIRE(reply.cumulative->through == through);
}

void refused(PartnerReply reply, PartnerReply::Status expected, kj::SourceLocation from = {}) {
  KJ_REQUIRE(reply.status == expected && !reply.cumulative && !reply.resumeFrom, from.lineNumber);
}

void gap(PartnerReply reply, uint64_t through) {
  KJ_REQUIRE(reply.status == PartnerReply::OUT_OF_ORDER && !reply.cumulative && reply.resumeFrom.has_value());
  auto& pos = *reply.resumeFrom;
  KJ_REQUIRE(pos.shard == shard.number && pos.term == old && pos.database == db && pos.through == through);
}

template <typename T>
void fails(kj::Promise<T> promise, kj::WaitScope& wait, kj::StringPtr reason) {
  auto error = kj::runCatchingExceptions([&] { promise.wait(wait); });
  KJ_IF_SOME(e, error) {
    KJ_REQUIRE(e.getDescription().contains(reason), e);
  } else {
    KJ_FAIL_REQUIRE("expected failure", reason);
  }
}

void chunksAndRetries(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record first{1};
  first.frames = frame(1, 0, 'a') + frame(2, 0, 'b') + frame(1, 2, 'c');
  refused(first.send(log, 0, 0, 100).wait(wait), PartnerReply::PENDING);
  refused(first.send(log, 0, 101).wait(wait), PartnerReply::INVALID);
  first.sending.reset();
  refused(first.send(log, 0, 0, 100).wait(wait), PartnerReply::PENDING);
  auto wrong = first;
  ++wrong.post;
  refused(wrong.send(log, 0, 100).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 0);
  io.flush.hold = true;
  first.sending.reset();
  refused(first.send(log, 0, 0, 100).wait(wait), PartnerReply::PENDING);
  auto pending = first.send(log, 0, 100);
  auto retry = first;
  retry.frames = frame(1, 0, 'c') + frame(2, 2, 'b');
  retry.frames[10] = 'x';
  auto repeated = retry.send(log);
  KJ_REQUIRE(!pending.poll(wait) && !repeated.poll(wait) && io.appends == 1);
  refused(wrong.send(log).wait(wait), PartnerReply::INVALID);
  io.flush.release();
  confirmed(pending.wait(wait), 1);
  confirmed(repeated.wait(wait), 1);
  confirmed(retry.send(log).wait(wait), 1);
  retry.frames.back() = 'd';
  refused(retry.send(log).wait(wait), PartnerReply::INVALID);
  refused(Record{0}.send(log).wait(wait), PartnerReply::INVALID);
  Record malformed{2};
  malformed.frames = frame(3, 0, 'd');
  refused(malformed.send(log).wait(wait), PartnerReply::INVALID);
  malformed.frames = frame(3, 3, 'd') + frame(1, 3, 'd');
  refused(malformed.send(log).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 1);
}

void flushAndRecover(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.flush.hold = true;
    auto first = Record{1}.send(log);
    auto other = Record{1, facet}.send(log);
    gap(Record{2}.send(log).wait(wait), 0);
    KJ_REQUIRE(!first.poll(wait) && !other.poll(wait) && io.durable.empty() && io.unsynced.size() == 2);
    io.flush.waiting.at(1)->fulfill();
    confirmed(other.wait(wait), 1, facet);
    KJ_REQUIRE(!first.poll(wait));
    io.failFlush = true;
    io.flush.waiting.at(0)->fulfill();
    fails(kj::mv(first), wait, "failed flush");
    KJ_REQUIRE(io.durable.size() == 1 && io.durable.begin()->second.database == facet);
    gap(Record{2}.send(log).wait(wait), 0);
  }
  io.failFlush = false;
  io.flush.hold = false;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    // A facet held at startup waits for one mark read (§6.1).
    refused(Record{1, facet}.send(log).wait(wait), PartnerReply::FULL);
    wait.poll();
    confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
    confirmed(Record{1}.send(log).wait(wait), 1);
    io.flush.hold = true;
    auto second = Record{2}.send(log);
    auto other = Record{2, facet}.send(log);
    KJ_REQUIRE(!second.poll(wait) && !other.poll(wait));
    io.flush.release();
    confirmed(second.wait(wait), 2);
    confirmed(other.wait(wait), 2, facet);
    io.flush.hold = true;
    auto lost = Record{3}.send(log);
    KJ_REQUIRE(!lost.poll(wait) && io.unsynced.size() == 1);
  }
  KJ_REQUIRE(io.unsynced.empty() && io.durable.size() == 4);
  io.flush.release();
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 2);
  confirmed(Record{3}.send(log).wait(wait), 3);
}

void closeAndRetry(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.flush.hold = io.create.hold = io.evidence.hold = io.fence.hold = true;
    auto first = Record{1}.send(log);
    { auto lostReply = Record{1, facet}.send(log); }
    refused(Record{1, {db.object, 13}}.send(log, 0, 0, 100).wait(wait), PartnerReply::PENDING);
    auto finish = log.finish(shard, old, successor, {}, 20);
    auto retry = log.finish(shard, old, successor, {}, 20);
    refused(Record{1, {db.object, 13}}.send(log, 0, 100).wait(wait), PartnerReply::TERM_OVER);
    KJ_REQUIRE(!finish.poll(wait) && !retry.poll(wait) && io.attempts.empty());
    KJ_REQUIRE(io.fence.waiting.empty());
    io.flush.release();
    confirmed(first.wait(wait), 1);
    KJ_REQUIRE(!finish.poll(wait) && !io.fenced(shard, old));
    io.fence.release();
    KJ_REQUIRE(!finish.poll(wait) && io.fenced(shard, old) && !io.attempts.empty());
    io.create.release();
    KJ_REQUIRE(!finish.poll(wait) && !retry.poll(wait) && io.durable.size() == 2);
    io.evidence.release();
    for (auto answer : {finish.wait(wait), retry.wait(wait)}) {
      KJ_REQUIRE(answer.nodeId == "peer" && answer.shard == shard && answer.term == old);
      KJ_REQUIRE(answer.databases.size() == 2);
      KJ_REQUIRE(std::count(answer.databases.begin(), answer.databases.end(), db) == 1);
      KJ_REQUIRE(std::count(answer.databases.begin(), answer.databases.end(), facet) == 1);
    }
    KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 2 && io.fences.size() == 1);
  }
  PartnerLog reopened("peer", io, 30000, io.limit, io);
  refused(Record{2}.send(reopened).wait(wait), PartnerReply::TERM_OVER);
  auto answer = reopened.finish(shard, old, Term{6}, {}, 20).wait(wait);
  KJ_REQUIRE(answer.databases.size() == 2 && answer.next.empty());
  KJ_REQUIRE(io.attempts.size() == 2);
  confirmed(Record{1, db, successor}.send(reopened).wait(wait), 1, db, successor);
}

void permanentDeparture(kj::WaitScope& wait) {
  Fake io;
  Record other{1, {onShard(shard.number + 1), 13}, successor, shard.number + 1};
  Record later{2, other.database, other.term, other.shardNumber};
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1, facet, successor}.send(log).wait(wait), 1, facet, successor);
    confirmed(other.send(log).wait(wait), 1, other.database, successor);
    refused(later.send(log, 0, 0, 20).wait(wait), PartnerReply::PENDING);
    io.flush.hold = io.departure.hold = io.create.hold = true;
    auto first = Record{1}.send(log);
    KJ_REQUIRE(!first.poll(wait) && io.unsynced.size() == 1);
    auto leaving = log.leavePermanently();
    auto retry = log.leavePermanently();
    auto tick = log.tick(90000);
    KJ_REQUIRE(tick.poll(wait) && io.attempts.empty());
    tick.wait(wait);
    KJ_REQUIRE(!leaving.poll(wait) && !retry.poll(wait) && io.departure.waiting.size() == 1);
    refused(other.send(log).wait(wait), PartnerReply::ADMISSION_CLOSED);
    refused(later.send(log, 0, 20).wait(wait), PartnerReply::ADMISSION_CLOSED);
    refused(Record{1}.send(log).wait(wait), PartnerReply::ADMISSION_CLOSED);
    io.departure.release();
    KJ_REQUIRE(!leaving.poll(wait) && io.admissionClosed() && io.attempts.empty());
    refused(Record{1, facet, successor}.send(log).wait(wait), PartnerReply::ADMISSION_CLOSED);
    refused(later.send(log).wait(wait), PartnerReply::ADMISSION_CLOSED);
    io.flush.release();
    confirmed(first.wait(wait), 1);
    KJ_REQUIRE(!retry.poll(wait) && !leaving.poll(wait) && io.attempts.size() == 3);
    KJ_REQUIRE(io.durable.size() == 3 && io.appends == 3 && io.unsynced.empty());
    // Crash after all records reached disk, before the first page finished uploading.
  }
  io.create.release();
  {
    PartnerLog recovered("peer", io, 30000, io.limit, io);
    refused(later.send(recovered).wait(wait), PartnerReply::ADMISSION_CLOSED);
    refused(Record{1}.send(recovered).wait(wait), PartnerReply::ADMISSION_CLOSED);
    io.failCreate = true;
    fails(recovered.leavePermanently(), wait, "create timed out");
    KJ_REQUIRE(io.durable.size() == 3 && io.bucket.empty() && io.appends == 3);
    refused(Record{2}.send(recovered).wait(wait), PartnerReply::ADMISSION_CLOSED);
    io.failCreate = false;
    recovered.leavePermanently().wait(wait);
    KJ_REQUIRE(io.bucket.size() == 3 && io.durable.empty());
    for (auto& [key, bytes] : io.bucket) {
      KJ_REQUIRE(key.file.start == 1 && key.file.end == 1);
      KJ_REQUIRE(key.file.term == (key.database == db ? old : successor));
    }
    refused(later.send(recovered).wait(wait), PartnerReply::ADMISSION_CLOSED);
    KJ_REQUIRE(recovered.finish(shard, old, successor, {}, 1).wait(wait).databases == std::vector<Database>{db});
  }
  PartnerLog again("peer", io, 30000, io.limit, io);
  refused(Record{1, db, Term{101}}.send(again).wait(wait), PartnerReply::ADMISSION_CLOSED);
  again.leavePermanently().wait(wait);
  KJ_REQUIRE(io.bucket.size() == 3 && io.appends == 3);
}

void departureFailures(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.failAdmissionRead = true;
  fails(Record{2}.send(log), wait, "unknown admission state");
  KJ_REQUIRE(io.appends == 1);
  io.failAdmissionRead = false;
  io.failDeparture = true;
  fails(log.leavePermanently(), wait, "close failed");
  KJ_REQUIRE(!io.admissionClosed() && io.attempts.empty());
  refused(Record{2}.send(log).wait(wait), PartnerReply::ADMISSION_CLOSED);
  io.failDeparture = false;
  io.departure.hold = true;
  { auto lost = log.leavePermanently(); }
  wait.poll();
  KJ_REQUIRE(io.attempts.empty() && !io.admissionClosed());
  io.departure.release();
  wait.poll();
  KJ_REQUIRE(io.admissionClosed() && io.bucket.size() == 1 && io.durable.empty());
  refused(Record{2}.send(log).wait(wait), PartnerReply::ADMISSION_CLOSED);
}

void restartDuringDeparture(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
    io.flush.hold = true;
    auto second = Record{2}.send(log);
    auto leaving = log.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait) && !second.poll(wait) && io.admissionClosed());
    KJ_REQUIRE(io.unsynced.size() == 1 && io.attempts.empty());
  }
  KJ_REQUIRE(io.unsynced.empty() && io.durable.size() == 1);
  io.flush.release();
  PartnerLog recovered("peer", io, 30000, io.limit, io);
  refused(Record{2}.send(recovered).wait(wait), PartnerReply::ADMISSION_CLOSED);
  recovered.leavePermanently().wait(wait);
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.file.end == 1);
}

void restartAroundFence(kj::WaitScope& wait) {
  for (bool durable : {false, true}) {
    Fake io;
    {
      PartnerLog log("peer", io, 30000, io.limit, io);
      confirmed(Record{1}.send(log).wait(wait), 1);
      io.fence.hold = !durable;
      io.create.hold = true;
      auto answer = log.finish(shard, old, successor, {}, 1);
      refused(Record{2}.send(log).wait(wait), PartnerReply::TERM_OVER);
      KJ_REQUIRE(!answer.poll(wait) && io.fenced(shard, old) == durable);
    }
    io.fence.release();
    io.create.release();
    PartnerLog recovered("peer", io, 30000, io.limit, io);
    auto second = Record{2}.send(recovered).wait(wait);
    if (durable) refused(second, PartnerReply::TERM_OVER);
    else confirmed(second, 2);
    auto page = recovered.finish(shard, old, successor, {}, 1).wait(wait);
    KJ_REQUIRE(page.databases == std::vector<Database>{db});
    KJ_REQUIRE(io.fenced(shard, old) && io.bucket.size() == 1 && io.durable.empty());
    KJ_REQUIRE(io.bucket.front().first.file.end == (durable ? 1u : 2u));
  }
}

void uncertainFlush(kj::WaitScope& wait) {
  for (bool depart : {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
    io.loseFlushReply = true;
    fails(Record{2}.send(log), wait, "lost flush reply");
    KJ_REQUIRE(io.durable.size() == 2);
    if (depart) log.leavePermanently().wait(wait);
    else KJ_REQUIRE(log.finish(shard, old, successor, {}, 1).wait(wait).databases == std::vector<Database>{db});
    KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 1);
    auto& file = io.bucket.front().first.file;
    KJ_REQUIRE(file.start == 1 && file.end == 2);
  }
}

void reclaimAfterCrash(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.flush.hold = true;
    auto first = Record{1}.send(log);
    log.uploaded({db, shard.number, old, 1}, 5).wait(wait);
    io.evidence.hold = true;
    io.flush.release();
    KJ_REQUIRE(!first.poll(wait) && io.durable.size() == 1 && io.streams.front().notifiedThrough == 1);
  }
  io.evidence.release();
  io.full = true;
  PartnerLog recovered("peer", io, 30000, io.limit, io);
  recovered.tick(10).wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.attempts.empty() && io.appends == 1);
  refused(Record{2}.send(recovered).wait(wait), PartnerReply::DISK_FULL);
  KJ_REQUIRE(recovered.finish(shard, old, successor, {}, 1).wait(wait).databases.empty());
}

void brokenStreamOnFirstPage(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 32;
  PartnerLog log("peer", io, 30000, io.limit, io);
  for (uint32_t i = 0; i < 33; ++i) {
    Database other{db.object, i};
    confirmed(Record{1, other}.send(log).wait(wait), 1, other);
  }
  io.missingDatabase = 0;
  fails(log.tick(90000), wait, "incomplete partner replay");
  // One startup page for held facets, then two pages for closed terms
  // and two for timer work.
  KJ_REQUIRE(io.recoveryPages == 5 && io.bucket.size() == 32 && io.durable.size() == 1);
  KJ_REQUIRE(io.durable.begin()->second.database == db);
  io.missingDatabase.reset();
  log.tick(90001).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 33 && io.durable.empty());
}

void checksumAcrossSplits(kj::WaitScope& wait) {
  for (auto limit : {800u, 4096u}) {
    Fake io;
    io.limit = limit;
    Record second{2};
    second.pre = checksumBit | 99;
    {
      PartnerLog log("peer", io, 30000, io.limit, io);
      confirmed(Record{1}.send(log).wait(wait), 1);
      refused(second.send(log).wait(wait), PartnerReply::INVALID);
      KJ_REQUIRE(io.appends == 1);
      log.tick(90000).wait(wait);
    }
    PartnerLog recovered("peer", io, 30000, io.limit, io);
    refused(second.send(recovered).wait(wait), PartnerReply::INVALID);
    confirmed(Record{2}.send(recovered).wait(wait), 2);
    recovered.tick(90000).wait(wait);
    auto& bytes = io.bucket.at(1).second;
    auto result = io.read(bytes.size(), [&](uint64_t off, uint64_t len) { return bytes.substr(off, len); },
        [](uint32_t, std::string_view) {});
    KJ_REQUIRE(result.header.first == 2 && result.header.preChecksum == Record{1}.post);
    KJ_REQUIRE(result.trailer.postChecksum == second.post);

    // A damaged journal can also present a mismatch after a staging boundary.
    Fake damaged;
    PartnerLimits policy;
    policy.stagingBytes = 536;
    PartnerLog replay("peer", damaged, 30000, limit, damaged, policy);
    confirmed(Record{1}.send(replay).wait(wait), 1);
    damaged.save({db, shard.number, old, 2, second.pre, second.post, {second.time, pageSize, second.frames}});
    fails(replay.tick(90000), wait, "broken partner chain");
    KJ_REQUIRE(damaged.bucket.size() == 1 && damaged.durable.size() == 1);
    KJ_REQUIRE(damaged.hints.size() == 1 && damaged.hints.front().commit == 1);
  }
}

void boundedFences(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.pendingFences = 2;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  io.flush.hold = io.failFlush = true;
  auto first = Record{1}.send(log);
  auto failed = log.finish(shard, old, successor, {}, 1);
  io.flush.release();
  fails(kj::mv(first), wait, "failed flush");
  fails(kj::mv(failed), wait, "failed flush");
  io.failFlush = false;
  io.failFence = true;
  fails(log.finish(shard, successor, Term{6}, {}, 1), wait, "failed fence");
  for (uint64_t n = 7; n < 135; ++n) {
    fails(log.finish(shard, Term{n}, Term{n + 1}, {}, 1), wait, "pending term refusals");
    KJ_REQUIRE(log.activity().pendingFences == 2);
  }
  refused(Record{1}.send(log).wait(wait), PartnerReply::TERM_OVER);
  refused(Record{1, db, successor}.send(log).wait(wait), PartnerReply::TERM_OVER);
  io.failFence = false;
  log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(log.activity().pendingFences == 1);
  log.finish(shard, Term{7}, Term{8}, {}, 1).wait(wait);
  log.finish(shard, successor, Term{6}, {}, 1).wait(wait);
  KJ_REQUIRE(log.activity().pendingFences == 0 && io.fences.size() == 3);
  refused(Record{1}.send(log).wait(wait), PartnerReply::TERM_OVER);
}

void autonomousFences(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.failFence = true;
  for (uint64_t n = 1; n <= 128; ++n) {
    fails(log.finish(shard, Term{n}, Term{n + 1}, {}, 1), wait, "failed fence");
  }
  Term next{129}, later{130};
  fails(log.finish(shard, next, later, {}, 1), wait, "pending term refusals");
  KJ_REQUIRE(io.fenceCalls == 128 && log.activity().pendingFences == 128);
  io.failFence = false;
  io.stalledFence = Term{1};
  io.fence.hold = true;
  auto retry = log.tick(1);
  KJ_REQUIRE(!retry.poll(wait) && io.fenceCalls == 144);
  refused(Record{1, db, old}.send(log).wait(wait), PartnerReply::TERM_OVER);
  io.fence.release();
  fails(kj::mv(retry), wait, "failed fence");
  KJ_REQUIRE(log.activity().pendingFences == 113);
  log.finish(shard, next, later, {}, 1).wait(wait);
  // No original successor retries. A broken first term does not starve
  // the rest, and no tick issues more than its bounded share of retries.
  for (unsigned i = 2; i <= 8; ++i) {
    auto before = io.fenceCalls;
    log.tick(i).wait(wait);
    KJ_REQUIRE(io.fenceCalls == before + 16);
  }
  KJ_REQUIRE(log.activity().pendingFences == 1 && io.fenced(shard, Term{128}));
  io.stalledFence.reset();
  log.tick(9).wait(wait);
  KJ_REQUIRE(log.activity().pendingFences == 0 && io.fences.size() == 129);
  PartnerLog recovered("peer", io, 30000, io.limit, io);
  for (uint64_t n = 1; n <= 129; ++n)
    refused(Record{1, db, Term{n}}.send(recovered).wait(wait), PartnerReply::TERM_OVER);
}

void departureFences(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.failFence = true;
  for (uint64_t n = 1; n <= 128; ++n)
    fails(log.finish(shard, Term{n}, Term{n + 1}, {}, 1), wait, "failed fence");
  io.create.hold = true;
  auto leaving = log.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.closed && io.attempts.size() == 1);
  fails(log.finish(tenantB, old, successor, {}, 1), wait, "pending term refusals");
  io.failFence = false;
  for (unsigned i = 1; i <= 8; ++i) {
    auto retry = log.tick(i);
    KJ_REQUIRE(retry.poll(wait));
    retry.wait(wait);
    KJ_REQUIRE(log.activity().pendingFences == 128 - i * 16);
    KJ_REQUIRE(!leaving.poll(wait) && io.attempts.size() == 1);
    if (i == 1) {
      auto page = log.finish(tenantB, old, successor, {}, 1).wait(wait);
      KJ_REQUIRE(page.databases.empty() && io.fenced(tenantB, old));
    }
  }
  // A's scoped retry also visits the record held by the departure scan.
  KJ_REQUIRE(io.fences.size() == 129 && io.scanVisits == 10 && io.scopedVisits == 1 && io.attempts.size() == 1);
  io.create.release();
  leaving.wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 1);
}

void canceledFinishDuringDeparture(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 1;
  PartnerLimits limits;
  limits.recoveryUploads = 1;  // Stall departure by filling its slots, even across pages.
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Record b{1, {object, 0}, old, tenantB.number};
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(b.send(log).wait(wait), 1, b.database);
  io.fence.hold = io.failFence = true;
  {
    auto canceled = log.finish(tenantB, old, successor, {}, 1);
    KJ_REQUIRE(!canceled.poll(wait) && io.fence.waiting.size() == 1);
  }
  io.fence.release();
  wait.poll();
  KJ_REQUIRE(log.activity().pendingFences == 1 && io.attempts.empty());
  io.create.hold = true;
  auto leaving = log.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.attempts.size() == 1 && io.attempts.front().database == db);
  io.failFence = false;
  auto retry = log.tick(1);
  KJ_REQUIRE(retry.poll(wait));
  retry.wait(wait);
  wait.poll();
  KJ_REQUIRE(io.fenced(tenantB, old) && io.create.waiting.size() == 2);
  KJ_REQUIRE(io.attempts.back().database == b.database);
  io.create.waiting.at(1)->fulfill();
  wait.poll();
  KJ_REQUIRE(!leaving.poll(wait) && io.bucket.size() == 1 && io.bucket.front().first.database == b.database);
  KJ_REQUIRE(io.durable.size() == 1 && io.durable.begin()->second.database == db);
  io.create.release();
  leaving.wait(wait);
  KJ_REQUIRE(io.attempts.size() == 2 && io.bucket.size() == 2 && io.durable.empty());
}

void retryLostHintDuringDeparture(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 1;
  PartnerLimits limits;
  limits.recoveryUploads = 1;  // Stall departure by filling its slots, even across pages.
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Record b{1, {object, 0}, old, tenantB.number};
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(b.send(log).wait(wait), 1, b.database);
  io.failFence = true;
  { auto lost = log.finish(tenantB, old, successor, {}, 1); }
  wait.poll();
  KJ_REQUIRE(log.activity().pendingFences == 1);
  io.create.hold = true;
  auto leaving = log.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.create.waiting.size() == 1);
  io.failFence = false;
  io.loseHintReply = true;
  log.tick(1).wait(wait);
  wait.poll();
  KJ_REQUIRE(io.fenced(tenantB, old) && io.hintAttempts == 2 && io.attempts.size() == 1);
  KJ_REQUIRE(log.activity().pendingFences == 0 && log.activity().pendingScopes == 1);
  io.loseHintReply = false;
  io.create.hold = false;
  log.tick(2).wait(wait);
  wait.poll();
  KJ_REQUIRE(!leaving.poll(wait) && io.bucket.size() == 1 && io.bucket.front().first.database == b.database);
  KJ_REQUIRE(io.hintAttempts == 3 && io.fenceCalls == 2 && log.activity().pendingScopes == 0);
  KJ_REQUIRE(io.hints.size() == 3 && io.hints.at(1) == io.hints.at(2));
  io.create.release();
  leaving.wait(wait);
  KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty());
}

void restartedScopedRetry(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 1;
  PartnerLimits limits;
  limits.recoveryUploads = 1;  // Stall departure by filling its slots, even across pages.
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Record b{1, {object, 0}, old, tenantB.number};
  {
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    confirmed(Record{1}.send(log).wait(wait), 1);
    confirmed(b.send(log).wait(wait), 1, b.database);
    io.create.hold = true;
    auto leaving = log.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait) && io.closed && io.create.waiting.size() == 1);
    io.loseHintReply = true;
    fails(log.finish(tenantB, old, successor, {}, 1), wait, "lost hint reply");
    KJ_REQUIRE(io.fenced(tenantB, old) && io.durable.size() == 2);
  }
  io.create.release();
  io.loseHintReply = false;
  PartnerLog restarted("peer", io, 30000, io.limit, io, limits);
  io.create.hold = true;
  auto leaving = restarted.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.create.waiting.size() == 1);
  KJ_REQUIRE(restarted.activity().pendingScopes == 0);
  io.create.hold = false;
  restarted.tick(2).wait(wait);
  wait.poll();
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.database == b.database);
  KJ_REQUIRE(!leaving.poll(wait) && io.durable.size() == 1 && io.fenceCalls == 1);
  io.create.release();
  leaving.wait(wait);
  KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty());
}

void oneDiscoverySlot(kj::WaitScope& wait) {
  for (bool sibling : {false, true}) {
    Fake io;
    io.pageSizeLimit = 1;
    io.closed = true;
    io.fences = {{shard, old}, {tenantB, old}};
    auto object = onShard(tenantB.number);
    object.namespaceId = tenantB.namespaceId;
    Record b{1, {object, 0}, old, tenantB.number};
    for (auto& r : {Record{1}, Record{1, facet}, b}) {
      if (r.database == facet && !sibling) continue;
      io.save({r.database, r.shardNumber, old, 1, 0, r.post, {100, pageSize, r.frames}});
    }
    PartnerLimits limits;
    limits.recoveryUploads = limits.pendingScopes = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    io.create.hold = true;
    auto leaving = log.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait) && io.create.waiting.size() == 1 && io.attempts.front().database == db);
    io.create.hold = false;
    log.tick(1).wait(wait);
    wait.poll();
    KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.database == b.database);
    KJ_REQUIRE(!leaving.poll(wait) && io.scopedVisits == 1 && !log.activity().pendingScopes);
    io.create.release();
    leaving.wait(wait);
    KJ_REQUIRE(io.durable.empty() && io.fenceCalls == 0 && io.bucket.size() == 2u + sibling);
  }
}

void discoveryAfterDurableTrim(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 1;
  io.closed = true;
  io.fences = {{shard, old}, {tenantB, old}};
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Database first{object, 0}, second{object, 1};
  for (auto& r : {Record{1}, Record{1, first, old, tenantB.number}, Record{1, second, old, tenantB.number}})
    io.save({r.database, r.shardNumber, old, 1, 0, r.post, {100, pageSize, r.frames}});
  PartnerLimits limits;
  limits.recoveryUploads = limits.pendingScopes = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  io.create.hold = true;
  auto leaving = log.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.create.waiting.size() == 1 && io.attempts.front().database == db);
  io.trimReply.hold = true;
  auto notice = log.uploaded({first, tenantB.number, old, 1}, 1);
  KJ_REQUIRE(!notice.poll(wait) && io.durable.size() == 2);
  io.trimReply.hold = io.create.hold = false;
  log.tick(2).wait(wait);
  wait.poll();
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.database == second);
  KJ_REQUIRE(io.scopedVisits == 1 && !notice.poll(wait) && !leaving.poll(wait));
  io.trimReply.release();
  notice.wait(wait);
  io.create.release();
  leaving.wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 2);
}

void discoveryPastBlockedScope(kj::WaitScope& wait) {
  for (bool deleted : {false, true}) {
    Fake io;
    io.pageSizeLimit = 1;
    io.closed = true;
    io.fences = {{shard, old}, {tenantB, old}};
    auto object = onShard(tenantB.number);
    object.namespaceId = tenantB.namespaceId;
    Record b{1, {object, 0}, old, tenantB.number};
    for (auto& r : {Record{1}, b})
      io.save({r.database, r.shardNumber, old, 1, 0, r.post, {100, pageSize, r.frames}});
    PartnerLimits limits;
    limits.recoveryUploads = limits.pendingScopes = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    if (deleted) {
      log.uploaded({db, shard.number, old, 1}, 1).wait(wait);
      io.status = PartnerNamespace::MARKED_DELETED;
      auto page = io.recover(PartnerScope{shard, old}, {}, 1);
      KJ_REQUIRE(page.positions.size() == 1 && !page.positions.front().firstRetained);
      io.discardGate.hold = true;
    } else {
      io.create.hold = true;
    }
    auto leaving = log.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait));
    if (deleted) {
      KJ_REQUIRE(io.discardGate.waiting.size() == 1);
      log.tick(2).wait(wait);
    } else {
      KJ_REQUIRE(io.create.waiting.size() == 1);
      io.create.hold = false;
      io.unreadable = db;
      fails(log.tick(2), wait, "unreadable partner position");
    }
    wait.poll();
    KJ_REQUIRE(!leaving.poll(wait) && !log.activity().pendingScopes);
    KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.database == b.database);
    io.unreadable.reset();
    io.create.release();
    io.discardGate.release();
    leaving.wait(wait);
    KJ_REQUIRE(io.durable.empty() && io.discards == unsigned(deleted));
  }
}

void resumeBeyondFirstBatch(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 3;
  PartnerLimits limits;
  limits.recoveryUploads = 3;  // Stall departure by filling its slots, even across pages.
  io.closed = true;
  for (unsigned i = 1; i <= 16; ++i) {
    Record a{1, {db.object, i}};
    io.save({a.database, shard.number, old, 1, 0, a.post, {100, pageSize, a.frames}});
  }
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Record b{1, {object, 0}, old, tenantB.number};
  io.save({b.database, tenantB.number, old, 1, 0, b.post, {100, pageSize, b.frames}});
  io.fences.emplace_back(tenantB, old);
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  io.create.hold = true;
  auto leaving = log.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.create.waiting.size() == 3);
  auto visits = io.scanVisits;
  io.create.hold = false;
  log.tick(1).wait(wait);
  KJ_REQUIRE(io.scanVisits == visits + 16 && io.scopedVisits == 0 && io.replays == 3);
  log.tick(2).wait(wait);
  wait.poll();
  KJ_REQUIRE(io.scopedVisits == 1 && io.bucket.size() == 1 && io.bucket.front().first.database == b.database);
  KJ_REQUIRE(!leaving.poll(wait) && io.fenceCalls == 0 && io.replays == 4);
  io.create.release();
  leaving.wait(wait);
  KJ_REQUIRE(io.bucket.size() == 17 && io.durable.empty());
}

void boundedScopes(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 32;
  PartnerLimits limits;
  limits.pendingScopes = 3;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  io.create.hold = true;
  for (uint64_t n = 1; n <= 3; ++n) {
    Term term{n};
    for (unsigned i = 1; i <= 32; ++i) {
      Database database{db.object, i};
      confirmed(Record{1, database, term}.send(log).wait(wait), 1, database, term);
    }
    auto lost = log.finish(shard, term, Term{n + 1}, {}, 1);
    KJ_REQUIRE(!lost.poll(wait) && io.fenced(shard, term));
  }
  for (uint64_t n = 4; n < 260; ++n)
    fails(log.finish(shard, Term{n}, Term{n + 1}, {}, 1), wait, "outstanding partner finishes");
  auto activity = log.activity();
  KJ_REQUIRE(activity.pendingFences == 0 && activity.pendingScopes == 3 && activity.liveStreams == 96);
  // One more page: the first facet append lists the facets held at startup.
  KJ_REQUIRE(io.create.waiting.size() == 2 && io.recoveryPages == 4 && io.fences.size() == 3);
  auto retry = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!retry.poll(wait) && io.recoveryPages == 4);
  io.create.release();
  KJ_REQUIRE(retry.wait(wait).databases.size() == 1);
  wait.poll();
  KJ_REQUIRE(log.activity().pendingScopes == 0 && io.bucket.size() == 96);
  log.finish(shard, Term{4}, successor, {}, 1).wait(wait);
  KJ_REQUIRE(io.fences.size() == 4);
}

void canceledFinish(kj::WaitScope& wait) {
  for (bool failFirst : {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log, 100).wait(wait), 1);
    io.create.hold = io.fence.hold = true;
    {
      auto dropped = log.finish(shard, old, successor, {}, 1);
      KJ_REQUIRE(!dropped.poll(wait) && io.fence.waiting.size() == 1 && io.hints.empty());
    }
    io.failFence = failFirst;
    io.fence.release();
    wait.poll();
    if (failFirst) {
      KJ_REQUIRE(io.attempts.empty() && log.activity().pendingFences == 1);
      io.failFence = false;
      auto retry = log.tick(101);
      KJ_REQUIRE(retry.poll(wait));
      retry.wait(wait);
    }
    // No successor retry and no timeout. Hold the create so a mere
    // background fence without an immediate upload cannot pass.
    wait.poll();
    KJ_REQUIRE(io.fenced(shard, old) && log.activity().pendingFences == 0);
    KJ_REQUIRE(io.hints.size() == 1 && io.attempts.size() == 1 && io.durable.size() == 1);
    io.create.release();
    wait.poll();
    KJ_REQUIRE(io.bucket.size() == 1 && io.durable.empty());
    auto page = log.finish(shard, old, Term{8}, {}, 1).wait(wait);
    KJ_REQUIRE(page.databases == std::vector<Database>{db} && io.attempts.size() == 1);
  }

  Fake retried;
  PartnerLog partner("peer", retried, 30000, retried.limit, retried);
  confirmed(Record{1}.send(partner, 100).wait(wait), 1);
  retried.failFence = true;
  fails(partner.finish(shard, old, successor, {}, 1), wait, "failed fence");
  retried.failFence = false;
  retried.fence.hold = retried.create.hold = true;
  {
    auto batch = partner.tick(101);
    KJ_REQUIRE(!batch.poll(wait) && retried.fence.waiting.size() == 1);
  }
  retried.fence.release();
  wait.poll();
  KJ_REQUIRE(retried.fenced(shard, old) && retried.attempts.size() == 1);
  auto next = partner.tick(102);
  KJ_REQUIRE(next.poll(wait));
  next.wait(wait);
  retried.create.release();
  wait.poll();
  KJ_REQUIRE(retried.bucket.size() == 1 && retried.durable.empty());

  Fake disk;
  {
    PartnerLog log("peer", disk, 30000, disk.limit, disk);
    confirmed(Record{1}.send(log, 200).wait(wait), 1);
    disk.create.hold = true;
    auto lost = log.finish(shard, old, successor, {}, 1);
    KJ_REQUIRE(!lost.poll(wait) && disk.fenced(shard, old) && disk.attempts.size() == 1);
  }
  disk.create.release();
  PartnerLog recovered("peer", disk, 30000, disk.limit, disk);
  recovered.tick(201).wait(wait);
  wait.poll();
  KJ_REQUIRE(disk.bucket.size() == 1 && disk.durable.empty() && disk.attempts.size() == 2);
}

void boundedRecovery(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 32;
  PartnerLimits limits;
  limits.recoveryUploads = 3;
  std::string large;
  while (large.size() + 2 * (24 + pageSize) <= (4u << 20)) large += frame(1, 0, 'a');
  large += frame(1, 1, 'b');
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Record other{1, {object, 7}, old, tenantB.number};
  for (uint64_t i = 1; i <= 256; ++i) {
    if (i == 5) {
      io.fences.emplace_back(tenantB, old);
      io.save({other.database, tenantB.number, old, 1, 0, other.post,
          {100, pageSize, other.frames}}, false, 100);
    }
    Term term{i};
    io.fences.emplace_back(shard, term);
    io.save({db, shard.number, term, 1, 0, checksumBit | 1,
        {100, pageSize, i <= 4 ? large : frame(1, 1, 'b')}}, false, 100);
  }
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  io.hint.hold = true;
  {
    auto canceled = log.tick(101);
    KJ_REQUIRE(!canceled.poll(wait));
  }
  for (uint64_t now = 102; now <= 110; ++now) {
    auto overlap = log.tick(now);
    KJ_REQUIRE(!overlap.poll(wait));
    KJ_REQUIRE(io.hint.waiting.size() == 3 && io.replays == 3 && io.recoveryPages == 1);
    KJ_REQUIRE(log.activity().liveStreams == 32);
  }
  // B is already queued on the same page behind A's held hints. The
  // scoped drain gets to publish B before A frees a single slot.
  auto page = log.finish(tenantB, old, successor, {}, 1);
  KJ_REQUIRE(page.poll(wait));
  KJ_REQUIRE(page.wait(wait).databases == std::vector<Database>{other.database});
  KJ_REQUIRE(io.bucket.size() == 1 && io.hint.waiting.size() == 3);
  auto complete = log.tick(111);
  io.hint.release();
  complete.wait(wait);
  KJ_REQUIRE(io.bucket.size() == 257 && io.hints.size() == 256 && io.durable.empty());
  // The later ticks now retain their deadline. At most one additional
  // scan (nine pages) may follow the original scan and one scoped page.
  KJ_REQUIRE(log.activity().liveStreams == 0 && io.recoveryPages <= 19);
  KJ_REQUIRE(io.replays == 257 && io.scanVisits <= 2 * 257 + 1);
}

void laterTick(kj::WaitScope& wait) {
  for (bool full : {false, true}) {
    for (auto page : {1u, 2u}) {
      Fake io;
      io.pageSizeLimit = page;
      PartnerLog log("peer", io, 30000, io.limit, io);
      auto object = onShard(tenantB.number);
      object.namespaceId = tenantB.namespaceId;
      Database other{object, 0};
      confirmed(Record{1}.send(log, 0).wait(wait), 1);
      confirmed(Record{1, other, old, tenantB.number}.send(log, 1).wait(wait), 1, other);
      io.create.hold = true;
      auto first = log.tick(90000);
      KJ_REQUIRE(!first.poll(wait) && io.attempts.size() == 1 && io.attempts.front().database == db);
      io.create.hold = false;
      io.full = full;
      auto next = log.tick(full ? 90000 : 90001);
      KJ_REQUIRE(next.poll(wait));
      next.wait(wait);
      KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.database == other);
      KJ_REQUIRE(!first.poll(wait) && io.durable.size() == 1);
      io.create.release();
      first.wait(wait);
      KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty() && io.attempts.size() == 2);
    }
  }
}

void queuedFinish(kj::WaitScope& wait) {
  for (bool notice : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.finishUploads = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    auto object = onShard(tenantB.number);
    object.namespaceId = tenantB.namespaceId;
    Database other{object, 5};
    confirmed(Record{1}.send(log).wait(wait), 1);
    confirmed(Record{1, other, old, tenantB.number}.send(log).wait(wait), 1, other);
    if (notice) confirmed(Record{2, other, old, tenantB.number}.send(log).wait(wait), 2, other);
    io.hint.hold = true;
    auto a = log.finish(shard, old, successor, {}, 1);
    KJ_REQUIRE(!a.poll(wait) && io.hint.waiting.size() == 1);
    auto b = log.finish(tenantB, old, successor, {}, 1);
    auto retry = log.finish(tenantB, old, Term{6}, {}, 1);
    KJ_REQUIRE(!b.poll(wait) && !retry.poll(wait) && io.attempts.empty());
    if (notice) {
      io.trimReply.hold = true;
      auto covered = log.uploaded({other, tenantB.number, old, 1}, 1);
      KJ_REQUIRE(!covered.poll(wait) && io.trimReply.waiting.size() == 1);
      // Hold only the reply that covered B's first record.
      io.trimReply.hold = false;
      io.hint.release();
      a.wait(wait);
      wait.poll();
      KJ_REQUIRE(io.attempts.size() == 2 && io.attempts.back().database == other);
      KJ_REQUIRE(io.attempts.back().file.start == 2 && io.attempts.back().file.end == 2);
      io.trimReply.release();
      covered.wait(wait);
    } else {
      // The background publisher covers B without freeing A's slot.
      log.tick(1).wait(wait);
      KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == other);
      KJ_REQUIRE(!a.poll(wait) && b.poll(wait) && retry.poll(wait));
      io.hint.release();
      a.wait(wait);
    }
    KJ_REQUIRE(b.wait(wait).databases == std::vector<Database>{other});
    KJ_REQUIRE(retry.wait(wait).databases == std::vector<Database>{other});
    KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty());
  }
}

void targetAmongLiveStreams(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.flush.hold = true;
  Database left{onShard(1), 12}, right{onShard(99), 12};
  auto before = Record{1, left, old, 1}.send(log);
  auto selected = Record{1}.send(log);
  auto after = Record{1, right, old, 99}.send(log);
  auto page = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!page.poll(wait) && !io.fenced(shard, old));
  io.flush.waiting.at(1)->fulfill();
  confirmed(selected.wait(wait), 1);
  KJ_REQUIRE(page.wait(wait).databases == std::vector<Database>{db});
  KJ_REQUIRE(!before.poll(wait) && !after.poll(wait));
  KJ_REQUIRE(log.activity().settlementVisits == 2);
  io.flush.release();
  confirmed(before.wait(wait), 1, left);
  confirmed(after.wait(wait), 1, right);
}

void isolatedSettlement(kj::WaitScope& wait) {
  for (uint32_t count : {32u, 128u}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    for (uint32_t i = 0; i < count; ++i) {
      Database d{db.object, i + 1};
      confirmed(Record{1, d}.send(log).wait(wait), 1, d);
    }
    KJ_REQUIRE(log.activity().liveStreams == 0);
    io.flush.hold = true;
    for (uint32_t i = 0; i < count; ++i) {
      auto otherShard = i < count / 2 ? 0u : i + 20;
      auto lost = Record{1, {onShard(otherShard), i + 1000}, old, otherShard}.send(log);
      // Give every unrelated operation its own stream.
      KJ_REQUIRE(!lost.poll(wait));
    }
    KJ_REQUIRE(log.activity().liveStreams == count);
    std::string cursor;
    for (uint32_t i = 0; i < count; ++i) {
      auto page = log.finish(shard, old, successor, cursor, 1).wait(wait);
      KJ_REQUIRE(page.databases.size() == 1 && page.databases.front().number == i + 1);
      cursor = page.next;
    }
    auto activity = log.activity();
    KJ_REQUIRE(cursor.empty() && activity.liveStreams == count && activity.pendingFences == 0);
    KJ_REQUIRE(activity.settlementVisits <= 1 && io.scanVisits == count && io.unsynced.size() == count);
    io.flush.release();
    wait.poll();
    KJ_REQUIRE(log.activity().liveStreams == 0 && io.durable.size() == count);
  }
}

void indexedDrains(kj::WaitScope& wait) {
  for (uint64_t count : {32u, 256u}) {
    Fake io;
    io.limit = 800;
    PartnerLog log("peer", io, 30000, io.limit, io);
    for (uint64_t i = 1; i <= count; ++i) {
      confirmed(Record{i}.send(log).wait(wait), i);
      Term previous{100 + i};
      KJ_REQUIRE(log.finish(shard, previous, previous + 1, {}, 1).wait(wait).databases.empty());
      refused(Record{1, db, previous}.send(log).wait(wait), PartnerReply::TERM_OVER);
      Database other{onShard(i + 10), facet.number};
      Record unrelated{1, other, successor, uint32_t(i + 10)};
      confirmed(unrelated.send(log).wait(wait), 1, other, successor);
    }
    // The first facet append listed the facets held at startup, once.
    KJ_REQUIRE(io.scanVisits == 1);
    io.replays = 0;
    auto page = log.finish(shard, old, successor, {}, 1).wait(wait);
    KJ_REQUIRE(page.databases == std::vector<Database>{db});
    KJ_REQUIRE(io.scanVisits == 2 && io.replays == count);
    KJ_REQUIRE(io.bucket.size() == count && io.durable.size() == count);
    KJ_REQUIRE(log.finish(shard, old, Term{9}, {}, 1).wait(wait).databases == page.databases);
    KJ_REQUIRE(io.scanVisits == 2 && io.replays == count);
  }
}

void compressedBatch(kj::WaitScope& wait) {
  Fake io;
  io.uniformRuns = true;
  io.limit = io.recordLimit = 617;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(Record{2}.send(log).wait(wait), 2);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().second.size() == 114);
  auto& bytes = io.bucket.front().second;
  unsigned count = 0;
  auto data = io.read(bytes.size(), [&](uint64_t off, uint64_t len) { return bytes.substr(off, len); },
      [&](uint32_t n, std::string_view image) {
    KJ_REQUIRE(n == count + 1 && image == std::string(pageSize, char(n)));
    ++count;
  });
  KJ_REQUIRE(count == 2 && data.header.first == 1 && data.header.last == 2);
}

void replacedPage(kj::WaitScope& wait) {
  Fake io;
  io.limit = 620;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record second{2};
  second.frames = frame(1, 1, 'z');
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(second.send(log).wait(wait), 2);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().second.size() == 620);
  auto& file = io.bucket.front().first.file;
  KJ_REQUIRE(file.start == 1 && file.end == 2);
}

void overlappingAttempts(kj::WaitScope& wait) {
  constexpr uint64_t piece = 24 + pageSize;
  for (bool common : {false, true}) {
    for (bool cancel : {false, true}) {
      Fake io;
      PartnerLog log("peer", io, 30000, io.limit, io);
      confirmed(Record{1}.send(log).wait(wait), 1);
      Record a{2}, b{2};
      auto first = common ? frame(3, 0, 'c') : std::string();
      auto count = common ? 3u : 2u;
      a.frames = first + frame(1, 0, 'a') + frame(2, count, 'b');
      b.frames = first + frame(2, 0, 'b') + frame(1, count, 'a');
      refused(a.send(log, 1, 0, piece, 0, {}, true).wait(wait), PartnerReply::INVALID);
      refused(a.send(log, 1, 0, piece).wait(wait), PartnerReply::PENDING);
      refused(b.send(log, 2, 0, piece).wait(wait), PartnerReply::PENDING);
      if (common) {
        refused(b.send(log, 3, piece, piece).wait(wait), PartnerReply::PENDING);
        refused(a.send(log, 4, piece, piece).wait(wait), PartnerReply::PENDING);
      }
      io.flush.hold = true;
      auto offset = a.frames.size() - piece;
      if (cancel) {
        a.sending->abandon();
        refused(a.send(log, 5, offset).wait(wait), PartnerReply::INVALID);
        refused(a.send(log, 6, 0, piece).wait(wait), PartnerReply::INVALID);
        KJ_REQUIRE(io.appends == 1);
      }
      std::optional<kj::Promise<PartnerReply>> original;
      if (!cancel) original.emplace(a.send(log, 7, offset));
      auto retry = b.send(log, 8, offset);
      KJ_REQUIRE(!retry.poll(wait) && io.appends == 2 && io.unsynced.size() == 1);
      KJ_REQUIRE(io.unsynced.begin()->second.payload.frames == (cancel ? b.frames : a.frames));
      io.flush.release();
      if (original) confirmed(original->wait(wait), 2);
      confirmed(retry.wait(wait), 2);
      KJ_REQUIRE(io.durable.size() == 2);
      log.tick(90008).wait(wait);
      auto& file = io.bucket.front().second;
      std::map<uint32_t, std::string> pages;
      io.read(file.size(), [&](uint64_t off, uint64_t len) { return file.substr(off, len); },
          [&](uint32_t n, std::string_view image) { pages[n] = image; });
      KJ_REQUIRE(pages.size() == count && pages.at(1) == std::string(pageSize, 'a'));
      KJ_REQUIRE(pages.at(2) == std::string(pageSize, 'b'));
      if (common) { KJ_REQUIRE(pages.at(3) == std::string(pageSize, 'c')); }
    }
  }
}

void abandonedAttempt(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.assemblyCount = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  Record first{1};
  refused(first.send(log, 0, 0, 40).wait(wait), PartnerReply::PENDING);
  auto wrong = first;
  wrong.database = facet;
  refused(wrong.send(log, 1, 40).wait(wait), PartnerReply::INVALID);
  refused(first.send(log, 2, 40).wait(wait), PartnerReply::INVALID);
  first.sending.reset();
  refused(first.send(log, 3, 0, 40).wait(wait), PartnerReply::PENDING);
  first.sending.reset();  // The connection released its capability.
  refused(first.send(log, 4, 0, 40).wait(wait), PartnerReply::PENDING);
  log.tick(90004).wait(wait);
  refused(first.send(log, 90005, 0, 40).wait(wait), PartnerReply::INVALID);
  refused(first.send(log, 90006, 40).wait(wait), PartnerReply::INVALID);
  first.sending.reset();
  refused(first.send(log, 90007, 0, 40).wait(wait), PartnerReply::PENDING);
  confirmed(first.send(log, 90008, 40).wait(wait), 1);
  KJ_REQUIRE(io.appends == 1);
}

void retainedRepeat(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record initial{1};
  initial.frames = frame(1, 0, 'a') + frame(2, 2, 'b');
  confirmed(initial.send(log).wait(wait), 1);
  for (int field = 0; field < 6; ++field) {
    auto retry = initial;
    retry.frames = frame(2, 0, 'b') + frame(1, 2, 'a');
    retry.proven = false;
    if (field == 1) ++retry.time;
    if (field == 2) ++retry.post;
    if (field == 3) retry.frames.back() = 'x';
    if (field == 4) retry.frames = frame(2, 0, 'b') + frame(1, 1, 'a');
    if (field == 5) retry.pre = checksumBit;
    refused(retry.send(log, 1, 0, 536).wait(wait), PartnerReply::PENDING);
    auto done = retry.send(log, 2, 536).wait(wait);
    if (field == 0) confirmed(done, 1);
    else refused(done, PartnerReply::INVALID);
  }
  KJ_REQUIRE(io.appends == 1 && io.durable.begin()->second.payload.frames == initial.frames);
  Record second{2};
  confirmed(second.send(log).wait(wait), 2);
  ++second.pre;
  refused(second.send(log, 3, 0, 100).wait(wait), PartnerReply::PENDING);
  refused(second.send(log, 4, 100).wait(wait), PartnerReply::INVALID);
  log.uploaded({db, shard.number, old, 2}, 5).wait(wait);
  second.sending.reset();
  confirmed(second.send(log, 6, 0, 100).wait(wait), 2);
  KJ_REQUIRE(io.appends == 2 && io.durable.empty());
}

void noticeAcrossBatches(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.stagingBytes = 536;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  confirmed(Record{1}.send(log).wait(wait), 1);
  log.tick(90000).wait(wait);
  confirmed(Record{2}.send(log, 90001).wait(wait), 2);
  confirmed(Record{3}.send(log, 90002).wait(wait), 3);
  io.hint.hold = true;
  auto pending = log.tick(180001);
  KJ_REQUIRE(!pending.poll(wait) && io.attempts.size() == 1);
  log.uploaded({db, shard.number, old, 2}, 180002).wait(wait);
  io.hint.release();
  pending.wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.attempts.size() == 2 && io.attempts.back().file.start == 3);
}

void databaseSlots(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.assemblyBytes = 3 * Record{1}.frames.size() + 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  Record original{1}, retry{1}, otherTerm{1, db, successor}, otherDatabase{1, facet};
  Record extra{1, {onShard(shard.number, 'c'), 0}};
  refused(original.send(log, 0, 0, 1).wait(wait), PartnerReply::PENDING);
  refused(retry.send(log, 1, 0, 1).wait(wait), PartnerReply::PENDING);
  refused(otherTerm.send(log, 2, 0, 1).wait(wait), PartnerReply::FULL);
  refused(otherDatabase.send(log, 3, 0, 1).wait(wait), PartnerReply::PENDING);
  // Only one shared byte remains. The first piece fits, the record does not.
  refused(extra.send(log, 4, 0, 1).wait(wait), PartnerReply::FULL);
  retry.sending->abandon();
  retry.sending->abandon();
  otherTerm.sending.reset();
  refused(otherTerm.send(log, 5, 0, 1).wait(wait), PartnerReply::PENDING);
  refused(retry.send(log, 6, 1).wait(wait), PartnerReply::INVALID);
  Record third{1, db, Term{101}};
  otherDatabase.sending.reset();
  refused(third.send(log, 7, 0, 1).wait(wait), PartnerReply::FULL);
  io.flush.hold = true;
  auto writing = original.send(log, 8, 1);
  KJ_REQUIRE(!writing.poll(wait) && io.appends == 1);
  // Complete assembly frees the slot immediately. Losing the capability
  // does not cancel a write already submitted to disk.
  original.sending.reset();
  third.sending.reset();
  refused(third.send(log, 9, 0, 1).wait(wait), PartnerReply::PENDING);
  io.flush.release();
  confirmed(writing.wait(wait), 1);
  auto close = log.finish(shard, successor, Term{6}, {}, 1);
  refused(otherTerm.send(log, 10, 1).wait(wait), PartnerReply::TERM_OVER);
  Record fresh{1, db, Term{102}};
  refused(fresh.send(log, 11, 0, 1).wait(wait), PartnerReply::PENDING);
  close.wait(wait);
  confirmed(third.send(log, 12, 1).wait(wait), 1, db, third.term);
  log.uploaded({db, shard.number, fresh.term, 1}, 13).wait(wait);
  refused(fresh.send(log, 14, 1).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 2);
}

void stalledDiskBudget(kj::WaitScope& wait) {
  for (bool byCount : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.duplicateWaiters = 1;
    Record first{1}, second{1, facet}, third{1, {db.object, 77}};
    auto bytes = first.frames.size();
    if (byCount) limits.assemblyCount = 1;
    else limits.assemblyBytes = bytes;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    auto charged = [&](unsigned count) {
      auto usage = log.activity();
      KJ_REQUIRE(usage.retainedAppends == count && usage.retainedBytes == bytes * count);
    };
    io.flush.hold = true;
    refused(first.send(log, 0, 0, 1).wait(wait), PartnerReply::PENDING);
    charged(1);
    auto held = first.send(log, 0, 1);
    KJ_REQUIRE(!held.poll(wait));
    charged(1);
    first.sending.reset();
    charged(1);
    auto full = second.send(log);
    KJ_REQUIRE(full.poll(wait));
    refused(full.wait(wait), PartnerReply::FULL);
    {
      auto lost = first.send(log);
      KJ_REQUIRE(!lost.poll(wait));
    }
    auto duplicate = first.send(log);
    KJ_REQUIRE(!duplicate.poll(wait));
    auto excess = first.send(log);
    KJ_REQUIRE(excess.poll(wait));
    refused(excess.wait(wait), PartnerReply::FULL);
    KJ_REQUIRE(io.appends == 1);
    charged(1);
    io.flush.release();
    confirmed(held.wait(wait), 1);
    confirmed(duplicate.wait(wait), 1);
    charged(0);

    io.flush.hold = true;
    auto single = second.send(log);
    KJ_REQUIRE(!single.poll(wait));
    charged(1);
    refused(third.send(log, 0, 0, 1).wait(wait), PartnerReply::FULL);
    io.failFlush = true;
    io.flush.release();
    fails(kj::mv(single), wait, "failed flush");
    charged(0);
    io.failFlush = false;
    confirmed(third.send(log).wait(wait), 1, third.database);
    charged(0);
    KJ_REQUIRE(io.appends == 3 && io.durable.size() == 2);
  }
}

void encoderChange(kj::WaitScope& wait) {
  Fake io;
  io.recordLimit = 617;
  io.limit = 620;
  {
    PartnerLog original("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(original).wait(wait), 1);
  }
  TestCodec larger;
  larger.extraByte = true;
  {
    PartnerLog restarted("peer", io, 30000, io.limit, larger);
    fails(restarted.finish(shard, old, successor, {}, 1), wait, "single partner commit");
    KJ_REQUIRE(io.fenced(shard, old) && io.attempts.empty() && io.durable.size() == 1);
    KJ_REQUIRE(io.streams.front().uploadedThrough == 0 && io.hints.empty());
  }
  {
    PartnerLog retry("peer", io, 30000, io.limit, larger);
    refused(Record{2}.send(retry).wait(wait), PartnerReply::TERM_OVER);
    fails(retry.finish(shard, old, Term{7}, {}, 1), wait, "single partner commit");
    fails(retry.leavePermanently(), wait, "single partner commit");
    KJ_REQUIRE(io.fenced(shard, old) && io.closed && io.durable.size() == 1);
    KJ_REQUIRE(io.streams.front().uploadedThrough == 0 && io.bucket.empty());
  }
  PartnerLog compatible("peer", io, 30000, io.limit, io);
  refused(Record{1}.send(compatible).wait(wait), PartnerReply::ADMISSION_CLOSED);
  auto page = compatible.finish(shard, old, Term{8}, {}, 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector<Database>{db} && io.fenced(shard, old));
  compatible.leavePermanently().wait(wait);
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().second.size() == 620 && io.durable.empty());
}

void delayedChecksum(kj::WaitScope& wait) {
  for (bool stopBeforeTrim : {false, true}) {
    Fake io;
    {
      PartnerLog log("peer", io, 30000, io.limit, io);
      io.flush.hold = true;
      auto one = Record{1}.send(log);
      log.uploaded({db, shard.number, old, 1}, 1).wait(wait);
      KJ_REQUIRE(!io.streams.front().uploadedChecksum);
      io.evidence.hold = stopBeforeTrim;
      io.flush.release();
      if (stopBeforeTrim) {
        KJ_REQUIRE(!one.poll(wait) && io.durable.size() == 1);
      } else {
        confirmed(one.wait(wait), 1);
      }
    }
    io.evidence.release();
    PartnerLog restarted("peer", io, 30000, io.limit, io);
    restarted.tick(5).wait(wait);
    KJ_REQUIRE(io.durable.empty() && io.streams.front().uploadedChecksum == Record{1}.post);
    Record wrong{2};
    ++wrong.pre;
    refused(wrong.send(restarted).wait(wait), PartnerReply::INVALID);
    confirmed(Record{2}.send(restarted).wait(wait), 2);
    restarted.leavePermanently().wait(wait);
    KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.file.start == 2);
  }
}

void pendingPredecessor(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.flush.hold = true;
  auto first = Record{1}.send(log);
  log.uploaded({db, shard.number, old, 1}, 1).wait(wait);
  Record wrong{2};
  ++wrong.pre;
  auto rejected = wrong.send(log);
  KJ_REQUIRE(rejected.poll(wait) && io.appends == 1);
  refused(rejected.wait(wait), PartnerReply::INVALID);
  wrong.proven = true;
  refused(wrong.send(log).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 1 && io.attempts.empty());
  io.flush.release();
  confirmed(first.wait(wait), 1);
}

void learnedDuringHint(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  log.uploaded({db, shard.number, old, 1}, 0).wait(wait);
  Record wrong{2};
  ++wrong.pre;
  confirmed(wrong.send(log).wait(wait), 2);
  // The bucket read agrees, so publication reaches the hint.
  io.files["1-1"].checksum = wrong.pre;
  io.hint.hold = true;
  auto pending = log.tick(90000);
  KJ_REQUIRE(!pending.poll(wait) && io.attempts.empty());
  // The disk learns the boundary before any completion reaches the log.
  Record first{1};
  io.save({db, shard.number, old, 1, first.pre, first.post, {first.time, pageSize, first.frames}});
  io.hint.release();
  fails(kj::mv(pending), wait, "broken partner chain");
  KJ_REQUIRE(io.attempts.empty() && io.streams.front().uploadedThrough == 1);
  fails(log.finish(shard, old, successor, {}, 1), wait, "broken partner chain");
  KJ_REQUIRE(io.durable.size() == 1 && io.durable.begin()->second.number == 2);
}

void proofAtBoundary(kj::WaitScope& wait) {
  Fake io;
  Record next{2};
  next.proven = true;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    log.uploaded({db, shard.number, old, 1}, 0).wait(wait);
    KJ_REQUIRE(!io.streams.front().uploadedChecksum);
    confirmed(next.send(log).wait(wait), 2);
  }
  KJ_REQUIRE(io.streams.front().uploadedChecksum == next.pre);
  PartnerLog recovered("peer", io, 30000, io.limit, io);
  // The proof carries no page size at 1. No PUT before the bucket read.
  io.imageRead.hold = true;
  auto leaving = recovered.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.listed == 1 && io.attempts.empty());
  io.imageRead.release();
  leaving.wait(wait);
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.file.start == 2);
}

void overlappingProofs(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  Record two{2}, three{3};
  two.proven = three.proven = true;
  io.evidence.hold = true;
  auto a = two.send(log);
  KJ_REQUIRE(!a.poll(wait) && io.evidence.waiting.size() == 1);
  auto upload = log.tick(90000);
  KJ_REQUIRE(!upload.poll(wait));
  auto b = three.send(log);
  KJ_REQUIRE(!b.poll(wait) && io.attempts.empty() && io.durable.size() == 3);
  io.evidence.release();
  upload.wait(wait);
  confirmed(a.wait(wait), 3);
  confirmed(b.wait(wait), 3);
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 1);
  KJ_REQUIRE(io.bucket.front().first.file.start == 3 && io.bucket.front().first.file.end == 3);
  KJ_REQUIRE(io.streams.front().uploadedChecksum == three.post);
}

void sizeChange(kj::WaitScope& wait) {
  Fake io;
  Record one{1}, two{2};
  two.wirePageSize = 1024;
  two.frames = frame(1, 0, 'B') + std::string(512, 'B') + frame(2, 2, 'C') + std::string(512, 'C');
  auto incomplete = two;
  incomplete.frames = frame(1, 2, 'B') + std::string(512, 'B');
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(one.send(log).wait(wait), 1);
    refused(incomplete.send(log).wait(wait), PartnerReply::INVALID);
    confirmed(two.send(log).wait(wait), 2);
    io.create.hold = true;
    auto upload = log.tick(90000);
    KJ_REQUIRE(!upload.poll(wait) && io.attempts.size() == 1);
    confirmed(two.send(log).wait(wait), 2);
    KJ_REQUIRE(io.appends == 2 && io.attempts.size() == 1);
    io.create.release();
    upload.wait(wait);
    KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty());
    uint64_t previous = 0;
    for (auto& [key, bytes] : io.bucket) {
      auto n = key.file.start;
      uint32_t pages = 0;
      auto data = io.read(bytes.size(), [&](uint64_t off, uint64_t len) { return bytes.substr(off, len); },
          [&](uint32_t page, std::string_view image) {
        ++pages;
        KJ_REQUIRE(page == pages && image == std::string(n * 512, n == 1 ? char(1) : char('A' + page)));
      });
      KJ_REQUIRE(n == key.file.end && data.header.pageSize == 512 * n && data.header.pageCount == n);
      KJ_REQUIRE(data.header.first == n && data.header.last == n && pages == n);
      KJ_REQUIRE(data.header.preChecksum == previous && data.trailer.postChecksum == (checksumBit | n));
      previous = data.trailer.postChecksum;
    }
  }
  PartnerLog restarted("peer", io, 30000, io.limit, io);
  Record three{3};
  refused(three.send(restarted).wait(wait), PartnerReply::INVALID);
  three.wirePageSize = 1024;
  three.frames = incomplete.frames;
  confirmed(three.send(restarted).wait(wait), 3);

  Fake late;
  PartnerLog racing("peer", late, 30000, late.limit, late);
  late.flush.hold = true;
  auto prior = one.send(racing);
  racing.uploaded({db, shard.number, old, 1}, 0).wait(wait);
  auto invalid = incomplete.send(racing);
  KJ_REQUIRE(invalid.poll(wait));
  refused(invalid.wait(wait), PartnerReply::INVALID);
  late.flush.release();
  confirmed(prior.wait(wait), 1);

  Fake replay;
  replay.save({db, shard.number, old, 1, one.pre, one.post, {one.time, pageSize, one.frames}});
  replay.save({db, shard.number, old, 2, two.pre, two.post, {two.time, 1024, incomplete.frames}});
  PartnerLog recovered("peer", replay, 30000, replay.limit, replay);
  fails(recovered.leavePermanently(), wait, "incomplete partner layout");
  KJ_REQUIRE(replay.bucket.size() == 1 && replay.attempts.size() == 1 && replay.durable.size() == 1);
}

void boundedTransfers(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.assemblyBytes = 2 * Record{1}.frames.size();
  limits.assemblyCount = 3;
  limits.assemblyIdleMs = 40;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  Record first{1}, second{1, facet}, third{1, {db.object, 33}};
  refused(first.send(log, 1, 0, 20).wait(wait), PartnerReply::PENDING);
  refused(second.send(log, 2, 0, 10).wait(wait), PartnerReply::PENDING);
  refused(third.send(log, 3, 0, 1).wait(wait), PartnerReply::FULL);
  log.uploaded({db, shard.number, old, 1}, 4).wait(wait);
  refused(first.send(log, 5, 20).wait(wait), PartnerReply::INVALID);
  first.sending.reset();
  confirmed(first.send(log, 5, 0, 20).wait(wait), 1);
  third.sending.reset();
  refused(third.send(log, 6, 0, 10).wait(wait), PartnerReply::PENDING);
  log.tick(41).wait(wait);
  refused(second.send(log, 41, 10, 5).wait(wait), PartnerReply::PENDING);
  log.tick(46).wait(wait);
  refused(third.send(log, 46, 10).wait(wait), PartnerReply::INVALID);
  confirmed(second.send(log, 46, 15).wait(wait), 1, facet);
  refused(first.send(log, 46, 20).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 1);
  std::vector<std::shared_ptr<PartnerAttempt>> held;
  for (uint32_t i = 1; i <= 1000; ++i) {
    Record r{1, {db.object, i + 50}};
    refused(r.send(log, 50, 0, 30).wait(wait), PartnerReply::PENDING);
    held.push_back(r.sending);
    log.uploaded({r.database, shard.number, old, 1}, 51).wait(wait);
  }
  KJ_REQUIRE(io.appends == 1 && io.durable.size() == 1);

  Fake byCount;
  limits.assemblyCount = 1;
  PartnerLog one("peer", byCount, 30000, byCount.limit, byCount, limits);
  first.sending.reset();
  second.sending.reset();
  refused(first.send(one, 0, 0, 1).wait(wait), PartnerReply::PENDING);
  refused(second.send(one, 0, 0, 1).wait(wait), PartnerReply::FULL);
  one.tick(40).wait(wait);
  second.sending.reset();
  refused(second.send(one, 40, 0, 1).wait(wait), PartnerReply::PENDING);
}

void ambiguousCreate(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.loseCreateReply = true;
  fails(log.tick(90000), wait, "create timed out");
  KJ_REQUIRE(io.delayedCreate.has_value() && io.bucket.empty() && io.durable.size() == 1);
  io.loseCreateReply = false;
  io.bucket.push_back(std::move(*io.delayedCreate));
  io.unknownExistence = true;
  fails(log.tick(90001), wait, "unresolved existence");
  KJ_REQUIRE(io.durable.size() == 1 && io.bucket.size() == 1);
  io.unknownExistence = false;
  log.tick(90002).wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 1 && io.attempts.size() == 3);
  for (auto& key : io.attempts) KJ_REQUIRE(key == io.bucket.front().first);
}

void noticeDuringHint(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.hint.hold = true;
  auto tick = log.tick(90000);
  KJ_REQUIRE(!tick.poll(wait) && io.attempts.empty());
  log.uploaded({db, shard.number, old, 1}, 90001).wait(wait);
  io.hint.release();
  tick.wait(wait);
  KJ_REQUIRE(io.attempts.empty() && io.durable.empty());
}

void failures(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
    io.failFence = true;
    fails(log.finish(shard, old, successor, {}, 20), wait, "failed fence");
    KJ_REQUIRE(!io.fenced(shard, old) && io.durable.size() == 1);
    refused(Record{2}.send(log).wait(wait), PartnerReply::TERM_OVER);
    io.failFence = false;
    io.failCreate = true;
    fails(log.finish(shard, old, successor, {}, 20), wait, "create timed out");
    KJ_REQUIRE(io.fenced(shard, old) && io.durable.size() == 1);
  }
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    refused(Record{2}.send(log).wait(wait), PartnerReply::TERM_OVER);
    io.failCreate = false;
    io.failEvidence = true;
    fails(log.finish(shard, old, successor, {}, 20), wait, "failed to remember");
    KJ_REQUIRE(io.bucket.size() == 1 && io.durable.size() == 1);
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.failEvidence = false;
  auto answer = log.finish(shard, old, successor, {}, 20).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{db});
  KJ_REQUIRE(io.bucket.size() == 1 && io.durable.empty());
}

void noticesAndSilence(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log, 20).wait(wait), 1);
    confirmed(Record{1, facet}.send(log, 25).wait(wait), 1, facet);
    confirmed(Record{1, db, successor}.send(log, 30).wait(wait), 1, db, successor);
    confirmed(Record{2}.send(log, 50000).wait(wait), 2);
    log.uploaded({facet, shard.number, old, 1}, 50010).wait(wait);
    KJ_REQUIRE(io.durable.size() == 3);
    log.tick(90019).wait(wait);
    KJ_REQUIRE(io.attempts.empty());
    log.tick(90020).wait(wait);
    KJ_REQUIRE(io.bucket.size() == 1 && io.durable.size() == 1);
    FileKey expected{db, {File::SMALL_LOG, 1, 2, old}};
    KJ_REQUIRE(io.bucket.front().first == expected);
    log.uploaded({db, shard.number, successor, 1}, 90021).wait(wait);
    KJ_REQUIRE(io.durable.empty());
    log.uploaded({db, shard.number, successor, 10}, 90022).wait(wait);
    log.uploaded({db, shard.number, successor, 3}, 90023).wait(wait);
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{11, db, successor}.send(log, 100000).wait(wait), 11, db, successor);
  confirmed(Record{12, db, successor}.send(log, 105000).wait(wait), 12, db, successor);
  confirmed(Record{13, db, successor}.send(log, 106000).wait(wait), 13, db, successor);
  log.uploaded({db, shard.number, successor, 12}, 110000).wait(wait);
  confirmed(Record{13, db, successor}.send(log, 111000).wait(wait), 13, db, successor);
  log.tick(199999).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 1 && io.durable.size() == 1);
  log.tick(200000).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty());
}

void limitsAndPressure(kj::WaitScope& wait) {
  Fake io;
  io.limit = 2 * (24 + pageSize);
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(Record{2}.send(log).wait(wait), 2);
  confirmed(Record{3}.send(log).wait(wait), 3);

  for (auto request : {617u, 619u, 620u}) {
    Fake small;
    small.recordLimit = 617;
    small.limit = request;
    PartnerLog limited("peer", small, 30000, request, small);
    if (request < 620) {
      refused(Record{1}.send(limited).wait(wait), PartnerReply::INVALID);
      KJ_REQUIRE(small.appends == 0 && small.durable.empty());
    } else {
      confirmed(Record{1}.send(limited).wait(wait), 1);
      limited.leavePermanently().wait(wait);
      KJ_REQUIRE(small.bucket.size() == 1 && small.bucket.front().second.size() == 620);
    }
  }
  io.create.hold = io.full = true;
  auto refusedWrite = Record{4}.send(log, 1);
  wait.poll();
  KJ_REQUIRE(io.attempts.size() == 1 && io.durable.size() == 3 && io.appends == 4);
  io.create.release();
  refused(refusedWrite.wait(wait), PartnerReply::DISK_FULL);
  wait.poll();
  KJ_REQUIRE(io.bucket.size() == 3 && io.durable.empty() && io.hints.size() == 3);
  for (size_t i = 0; i < io.bucket.size(); ++i) {
    auto& file = io.bucket[i].first.file;
    KJ_REQUIRE(file.start == i + 1 && file.end == i + 1 && file.term == old);
  }
  refused(Record{4}.send(log, 90002).wait(wait), PartnerReply::DISK_FULL);
  io.full = false;
  confirmed(Record{4}.send(log, 90003).wait(wait), 4);
  io.full = io.failCreate = true;
  refused(Record{5}.send(log, 90004).wait(wait), PartnerReply::DISK_FULL);
  wait.poll();
  KJ_REQUIRE(io.durable.size() == 1 && io.attempts.size() == 5);
  io.failCreate = false;
  log.tick(90005).wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 4);
}

void pressureAfterDeletion(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.flush.hold = true;
  auto pending = Record{2}.send(log);
  KJ_REQUIRE(!pending.poll(wait) && log.activity().retainedAppends == 1);
  // A full disk must trigger recovery even while the worker still owns
  // credit. Observe the flush borrow and the start of the deletion
  // barrier directly, independently of that longer-lived reservation.
  io.discardGate.hold = true;
  bool scannedWhileWriting = false;
  io.beforeScan = [&] { scannedWhileWriting |= !io.unsynced.empty() || io.discardRequests != 1; };
  io.status = PartnerNamespace::MARKED_DELETED;
  io.full = io.failFlush = true;
  io.flush.release();
  KJ_REQUIRE(!pending.poll(wait) && io.recoveryPages == 1 && io.discardRequests == 1);
  KJ_REQUIRE(!scannedWhileWriting && io.unsynced.empty() && log.activity().retainedAppends == 1);
  io.discardGate.release();
  refused(pending.wait(wait), PartnerReply::DISK_FULL);
  wait.poll();
  KJ_REQUIRE(!scannedWhileWriting && io.recoveryPages == 1 && !log.activity().retainedAppends);
  KJ_REQUIRE(io.discards == 1 && io.rows.empty() && io.unsynced.empty() && io.attempts.empty());
}

void pressureAcrossFailedScan(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.create.hold = io.full = true;
  refused(Record{2}.send(log).wait(wait), PartnerReply::DISK_FULL);
  wait.poll();
  KJ_REQUIRE(io.recoveryPages == 1 && io.create.waiting.size() == 1);
  io.full = false;
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Database other{object, 0};
  confirmed(Record{1, other, old, tenantB.number}.send(log, 10).wait(wait), 1, other);
  io.flush.hold = io.failFlush = true;
  auto write = Record{2}.send(log, 11);
  KJ_REQUIRE(!write.poll(wait));
  io.full = true;
  io.flush.release();
  refused(write.wait(wait), PartnerReply::DISK_FULL);
  KJ_REQUIRE(io.recoveryPages == 1 && io.bucket.empty());
  io.full = false;
  io.loseCreateFor = db;
  io.create.release();
  wait.poll();
  KJ_REQUIRE(io.delayedCreate.has_value() && io.recoveryPages == 2 && io.durable.size() == 1);
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.database == other);
  io.loseCreateFor.reset();
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty());
}

void pressureAfterWorker(kj::WaitScope& wait) {
  for (bool retry : {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.copyToWorker = io.failFlush = io.flush.hold = io.workerGate.hold = true;
    auto write = Record{1}.send(log, 10);
    KJ_REQUIRE(!write.poll(wait));
    io.full = true;
    io.flush.release();
    KJ_REQUIRE(!write.poll(wait) && io.recoveryPages == 1 && io.durable.empty() && io.worker.has_value());
    std::optional<kj::Promise<void>> tick;
    if (retry) {
      io.failSettlement = true;
      io.workerGate.release();
      fails(kj::mv(write), wait, "worker barrier failed");
      wait.poll();
      KJ_REQUIRE(io.recoveryPages == 2 && io.durable.empty());
      io.failSettlement = false;
      io.workerGate.hold = true;
      tick.emplace(log.tick(11));
      KJ_REQUIRE(!tick->poll(wait) && io.recoveryPages == 3 && io.durable.empty());
    }
    io.persistWorker = true;
    io.workerGate.release();
    if (retry) tick->wait(wait);
    else refused(write.wait(wait), PartnerReply::DISK_FULL);
    wait.poll();
    KJ_REQUIRE(io.full && io.bucket.size() == 1 && io.durable.empty() && !io.worker);
    KJ_REQUIRE(io.recoveryPages == 2u + 2u * retry && io.settlements == 1u + retry);
  }
}

void lostBarrierUnderPressure(kj::WaitScope& wait) {
  for (bool retry : {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.copyToWorker = io.failFlush = io.flush.hold = io.workerGate.hold = true;
    Record seventh{7};
    seventh.proven = true;
    auto write = seventh.send(log, 10);
    KJ_REQUIRE(!write.poll(wait));
    io.full = true;
    io.flush.release();
    KJ_REQUIRE(!write.poll(wait) && io.recoveryPages == 1 && io.worker.has_value());
    std::optional<kj::Promise<void>> tick;
    if (retry) {
      io.failSettlement = true;
      io.workerGate.release();
      fails(kj::mv(write), wait, "worker barrier failed");
      wait.poll();
      io.failSettlement = false;
      io.workerGate.hold = true;
      tick.emplace(log.tick(11));
      KJ_REQUIRE(!tick->poll(wait));
    }
    KJ_REQUIRE(io.durable.empty() && io.bucket.empty() && io.attempts.empty());
    io.persistWorker = io.loseSettlementReply = io.create.hold = true;
    io.workerGate.release();
    if (retry) fails(kj::mv(*tick), wait, "lost worker barrier reply");
    else fails(kj::mv(write), wait, "lost worker barrier reply");
    io.full = false;
    wait.poll();
    KJ_REQUIRE(io.streams.size() == 1 && io.streams.front().firstReceiptMs == 10);
    KJ_REQUIRE(io.streams.front().uploadedThrough == 6 && io.streams.front().durable.through == 7);
    KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().file.start == 7);
    KJ_REQUIRE(log.activity().retainedAppends == 1 && !io.worker);
    io.create.release();
    wait.poll();
    KJ_REQUIRE(io.bucket.size() == 1 && io.durable.empty());
    io.loseSettlementReply = false;
    log.tick(12).wait(wait);
    KJ_REQUIRE(!log.activity().retainedAppends && io.attempts.size() == 1);
  }
}

void pressureDuringFlush(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.flush.hold = true;
  auto second = Record{2}.send(log);
  KJ_REQUIRE(!second.poll(wait) && io.unsynced.size() == 1);
  io.full = io.failFlush = true;
  io.flush.release();
  refused(second.wait(wait), PartnerReply::DISK_FULL);
  wait.poll();
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.file.end == 1);
  KJ_REQUIRE(io.durable.empty() && io.unsynced.empty());
  io.full = io.failFlush = false;
  confirmed(Record{2}.send(log).wait(wait), 2);
  io.full = true;
  log.tick(1).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty());
}

void retryTrim(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.failEvidence = true;
  fails(log.tick(90000), wait, "failed to remember");
  KJ_REQUIRE(io.durable.size() == 1 && io.bucket.size() == 1);
  io.failEvidence = false;
  log.tick(90001).wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 1);
  KJ_REQUIRE(log.finish(shard, old, successor, {}, 1).wait(wait).databases == std::vector<Database>{db});
}

void orderedUploads(kj::WaitScope& wait) {
  Fake io;
  io.limit = 800;
  PartnerLog log("peer", io, 30000, io.limit, io);
  for (uint64_t n = 1; n <= 3; ++n) confirmed(Record{n}.send(log).wait(wait), n);
  io.create.hold = true;
  auto first = log.tick(90000);
  KJ_REQUIRE(!first.poll(wait) && io.attempts.size() == 1);
  KJ_REQUIRE(io.attempts.front().file.start == 1 && io.bucket.empty());
  io.create.waiting.at(0)->fulfill();
  KJ_REQUIRE(!first.poll(wait) && io.attempts.size() == 2);
  KJ_REQUIRE(io.attempts.back().file.start == 2 && io.bucket.size() == 1);
  io.failCreate = true;
  io.create.release();
  fails(kj::mv(first), wait, "create timed out");
  KJ_REQUIRE(io.attempts.size() == 2 && io.durable.size() == 2 && io.bucket.size() == 1);
  io.failCreate = false;
  log.tick(90001).wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 3 && io.attempts.size() == 4);
  KJ_REQUIRE(io.attempts[2] == io.attempts[1] && io.attempts[3].file.start == 3);
}

void noticeDuringCreate(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
    io.create.hold = true;
    auto tick = log.tick(90000);
    KJ_REQUIRE(!tick.poll(wait));
    log.uploaded({db, shard.number, old, 1}, 90001).wait(wait);
    io.create.release();
    tick.wait(wait);
    KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 1);
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  auto answer = log.finish(shard, old, successor, {}, 20).wait(wait);
  KJ_REQUIRE(answer.databases.empty() && io.durable.empty());
}

void lateCompletion(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.create.hold = true;
  auto tick = log.tick(90000);
  KJ_REQUIRE(!tick.poll(wait));
  io.flush.hold = true;
  auto second = Record{2}.send(log, 90001);
  auto finish = log.finish(shard, old, successor, {}, 20);
  KJ_REQUIRE(!finish.poll(wait));
  io.flush.release();
  confirmed(second.wait(wait), 2);
  KJ_REQUIRE(!finish.poll(wait));
  io.create.release();
  tick.wait(wait);
  KJ_REQUIRE(finish.wait(wait).databases == std::vector<Database>{db});
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 2 && io.bucket.back().first.file.end == 2);
}

void maximumCommit(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.files["max"] = {1, UINT64_MAX - 1, checksumBit | (UINT64_MAX - 1), pageSize};
  log.uploaded({db, shard.number, successor, UINT64_MAX - 1}, 0).wait(wait);
  confirmed(Record{UINT64_MAX, db, successor}.send(log).wait(wait), UINT64_MAX, db, successor);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.bucket.back().first.file.start == UINT64_MAX);
}

void firstLogChecks(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record first{1};
  for (uint32_t size : {0u, 256u, 768u, 131072u}) {
    first.wirePageSize = size;
    refused(first.send(log).wait(wait), PartnerReply::INVALID);
  }
  Record jump{7};
  jump.proven = true;
  jump.pre = 0;
  refused(jump.send(log).wait(wait), PartnerReply::INVALID);
  first.wirePageSize = pageSize;
  first.frames = frame(0x40000000u / pageSize + 1, 1, 'x');
  refused(first.send(log).wait(wait), PartnerReply::INVALID);
  first.frames = frame(1, 1, 'a');
  first.pre = checksumBit;
  refused(first.send(log).wait(wait), PartnerReply::INVALID);
  first.pre = 0;
  first.post = 1;
  refused(first.send(log).wait(wait), PartnerReply::INVALID);
  first.post = checksumBit | 1;
  first.frames = frame(2, 2, 'b');
  refused(first.send(log).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 0);
  first.frames = frame(2, 0, 'b') + frame(1, 2, 'a');
  confirmed(first.send(log).wait(wait), 1);
  Record second{2};
  second.pre = 0;
  refused(second.send(log).wait(wait), PartnerReply::INVALID);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.appends == 1 && io.bucket.size() == 1);
  auto& bytes = io.bucket.front().second;
  std::map<uint32_t, std::string> pages;
  auto result = io.read(bytes.size(), [&](uint64_t off, uint64_t len) { return bytes.substr(off, len); },
      [&](uint32_t n, std::string_view image) { pages[n] = image; });
  KJ_REQUIRE(result.header.first == 1 && result.header.last == 1 && result.header.preChecksum == 0);
  KJ_REQUIRE(result.trailer.postChecksum == first.post && result.header.pageCount == 2);
  KJ_REQUIRE(pages.at(1) == std::string(pageSize, 'a') && pages.at(2) == std::string(pageSize, 'b'));
}

// Bit-at-a-time CRC-64/ISO over the page number and image. Reconstruct
// the sample database independently of the checksums echoed by the fake.
uint64_t sampleChecksum(const std::map<uint32_t, std::string>& images) {
  uint64_t combined = checksumBit;
  for (auto& [n, image] : images) {
    std::string input;
    put32(input, n);
    input += image;
    uint64_t crc = UINT64_MAX;
    for (unsigned char b : input) {
      crc ^= b;
      for (unsigned bit = 0; bit < 8; ++bit)
        crc = (crc >> 1) ^ ((crc & 1) ? 0xd800000000000000ull : 0);
    }
    combined = checksumBit | (combined ^ ~crc);
  }
  return combined;
}

// Independently generated superfly/ltx v0.5.2 vectors from #590. These
// check what reaches the codec. File parsing belongs to integration.
void referenceInputs(kj::WaitScope& wait) {
  Fake io;
  io.limit = 140000;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record first{1};
  first.frames = frame(2, 0, 'B') + frame(1, 2, 'A');
  first.time = 1700000000123;
  first.post = 0xad2dffe333333333ull;
  confirmed(first.send(log).wait(wait), 1);
  log.tick(90000).wait(wait);

  auto& initial = io.bucket.front().second;
  std::map<uint32_t, std::string> images;
  auto snapshot = io.read(initial.size(), [&](uint64_t off, uint64_t len) { return initial.substr(off, len); },
      [&](uint32_t n, std::string_view image) { images[n] = image; });
  KJ_REQUIRE(snapshot.header.preChecksum == 0 && snapshot.trailer.postChecksum == sampleChecksum(images));
  Record second{2}, third{3};
  second.pre = second.post = third.pre = first.post;
  second.frames = frame(2, 2, 'B');
  third.time = 1700000001123;
  third.post = 0xdaae75b17a6d5ba6ull;
  third.frames = frame(2, 2, 0);
  for (size_t i = 0; i < pageSize; ++i) third.frames[24 + i] = char((i * i) >> 3);
  confirmed(second.send(log).wait(wait), 2);
  confirmed(third.send(log).wait(wait), 3);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 2);
  auto& bytes = io.bucket.back().second;
  unsigned count = 0;
  auto sample = io.read(bytes.size(), [&](uint64_t off, uint64_t len) { return bytes.substr(off, len); },
      [&](uint32_t n, std::string_view image) {
    KJ_REQUIRE(n == 2 && image == third.frames.substr(24));
    images[n] = image;
    ++count;
  });
  KJ_REQUIRE(count == 1 && sample.header.first == 2 && sample.header.last == 3);
  KJ_REQUIRE(sample.header.preChecksum == 0xad2dffe333333333ull);
  KJ_REQUIRE(sample.trailer.postChecksum == 0xdaae75b17a6d5ba6ull);
  KJ_REQUIRE(sample.trailer.postChecksum == sampleChecksum(images));

  Record boundary{7, facet};
  boundary.wirePageSize = 65536;
  boundary.proven = true;
  boundary.pre = 0xfa5e2a4dfdf12cb0ull;
  boundary.post = 0x951761a9bf74c5caull;
  boundary.time = 1700000007123;
  boundary.frames.clear();
  for (uint32_t n : {16384u, 16386u}) {
    put32(boundary.frames, n);
    put32(boundary.frames, n == 16384 ? 0 : n);
    boundary.frames.append(16, 0);
    boundary.frames.append(65536, n == 16384 ? 'L' : 'R');
  }
  confirmed(boundary.send(log).wait(wait), 7, facet);
  io.files["6-6"] = {6, 6, boundary.pre, 65536};
  log.tick(90000).wait(wait);
  auto& file = io.bucket.back().second;
  std::vector<uint32_t> pages;
  auto lock = io.read(file.size(), [&](uint64_t off, uint64_t len) { return file.substr(off, len); },
      [&](uint32_t n, std::string_view image) {
    pages.push_back(n);
    KJ_REQUIRE(image == std::string(65536, n == 16384 ? 'L' : 'R'));
  });
  KJ_REQUIRE(pages.size() == 2 && pages.front() == 16384 && pages.back() == 16386);
  KJ_REQUIRE(lock.header.preChecksum == boundary.pre && lock.trailer.postChecksum == boundary.post);
}

void packedPages(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record first{1}, second{2}, third{3};
  first.frames = frame(4, 0, 'd') + frame(2, 0, 'b') + frame(3, 0, 'z') + frame(1, 4, 'a');
  second.frames = frame(2, 0, 'x') + frame(2, 2, 'B');
  third.frames = frame(3, 3, 'c');
  confirmed(first.send(log).wait(wait), 1);
  confirmed(second.send(log).wait(wait), 2);
  confirmed(third.send(log).wait(wait), 3);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 1);
  auto& key = io.bucket.front().first;
  KJ_REQUIRE(key.file.start == 1 && key.file.end == 3 && key.file.term == old);
  auto& bytes = io.bucket.front().second;
  std::map<uint32_t, std::string> pages;
  auto data = io.read(bytes.size(), [&](uint64_t off, uint64_t len) { return bytes.substr(off, len); },
      [&](uint32_t n, std::string_view bytes) { pages[n] = bytes; });
  KJ_REQUIRE(data.header.pageSize == pageSize && data.header.pageCount == 3);
  KJ_REQUIRE(data.header.first == first.number && data.header.last == third.number);
  KJ_REQUIRE(data.header.preChecksum == 0 && data.trailer.postChecksum == third.post);
  KJ_REQUIRE(data.header.timestampMs == third.time && pages.size() == 3);
  KJ_REQUIRE(pages.at(1) == std::string(pageSize, 'a') && pages.at(2) == std::string(pageSize, 'B'));
  KJ_REQUIRE(pages.at(3) == std::string(pageSize, 'c'));
}

// Even a broken disk replay must not publish a log beyond a gap.
void damagedReplay(kj::WaitScope& wait) {
  Fake io;
  io.stream({db, shard.number, old, 0});
  io.save({db, shard.number, old, 2, checksumBit | 1, checksumBit | 2, {123, pageSize, frame(1, 1, 'x')}});
  PartnerLog log("peer", io, 30000, io.limit, io);
  gap(Record{3}.send(log).wait(wait), 0);
  fails(log.tick(90000), wait, "cannot upload across");
  fails(log.finish(shard, old, successor, {}, 1), wait, "cannot upload across");
  KJ_REQUIRE(io.durable.size() == 1 && io.attempts.empty() && io.streams.front().uploadedThrough == 0);
  log.uploaded({db, shard.number, old, 1}, 100).wait(wait);
  auto answer = log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{db} && io.bucket.size() == 1);
  KJ_REQUIRE(io.bucket.front().first.file.start == 2 && io.streams.front().notifiedThrough == 1);
}

// A disk position alone cannot authorize a successful takeover when
// the corresponding unuploaded suffix is missing from replay.
void missingSuffix(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
  }
  io.omitReplay = true;
  PartnerLog recovered("peer", io, 30000, io.limit, io);
  fails(Record{2}.send(recovered), wait, "incomplete partner replay");
  fails(recovered.finish(shard, old, successor, {}, 1), wait, "incomplete partner replay");
  KJ_REQUIRE(io.appends == 1 && io.durable.size() == 1 && io.attempts.empty());
  io.omitReplay = false;
  auto answer = recovered.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{db} && io.bucket.size() == 1);
}

Database otherTenant(uint32_t number = 0) {
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  return {object, number};
}

void proofBeforeMark(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  io.deletedFacets.insert(Fake::markOf(facet));
  io.create.hold = io.discardGate.hold = io.markGate.hold = true;
  io.holdMark = 1;
  auto answer = log.finish(shard, old, successor, {}, 2);
  KJ_REQUIRE(!answer.poll(wait) && io.create.waiting.size() == 1 && io.markGate.waiting.size() == 1);
  log.uploaded({facet, shard.number, old, 1}, 1).wait(wait);
  io.markGate.release();
  KJ_REQUIRE(!answer.poll(wait) && io.settleRequests == 1 && !io.settles);
  io.create.release();
  wait.poll();
  KJ_REQUIRE(io.bucket.size() == 1 && !io.settles && !answer.poll(wait));
  io.discardGate.release();
  KJ_REQUIRE(answer.wait(wait).databases == std::vector{db} && io.settles == 1);
}

void noticeBehindFirstTrim(kj::WaitScope& wait) {
  for (bool reply : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.stagingBytes = 536;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    for (uint64_t n = 1; n <= 3; ++n) confirmed(Record{n}.send(log).wait(wait), n);
    auto& held = reply ? io.trimReply : io.evidence;
    held.hold = io.create.hold = true;
    auto answer = log.finish(shard, old, successor, {}, 1);
    KJ_REQUIRE(!answer.poll(wait) && io.attempts.size() == 1);
    io.create.waiting.front()->fulfill();
    KJ_REQUIRE(!answer.poll(wait) && held.waiting.size() == 1 && io.attempts.size() == 2);
    auto notice = log.uploaded({db, shard.number, old, 3}, 1);
    KJ_REQUIRE(!notice.poll(wait) && !io.streams.front().notifiedThrough);
    io.create.release();
    wait.poll();
    KJ_REQUIRE(io.bucket.size() == 2 && io.attempts.size() == 2 && io.hintAttempts == 2);
    KJ_REQUIRE(!answer.poll(wait) && io.durable.size() == (reply ? 2 : 3));
    held.release();
    notice.wait(wait);
    KJ_REQUIRE(answer.wait(wait).databases.empty() && io.durable.empty());
    KJ_REQUIRE(io.streams.front().notifiedThrough == 3 && io.attempts.size() == 2);
  }
}

void retryAfterSecondPut(kj::WaitScope& wait) {
  for (bool late : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.assemblyCount = 1;
    limits.stagingBytes = 536;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    Record retry{2}, b{1, otherTenant(), old, tenantB.number};
    confirmed(Record{1}.send(log).wait(wait), 1);
    confirmed(Record{2}.send(log).wait(wait), 2);
    if (!late) refused(retry.send(log, 89999, 0, 100).wait(wait), PartnerReply::PENDING);
    io.create.hold = io.trimReply.hold = true;
    auto scan = log.tick(90000);
    KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == 1);
    PartnerPosition pos{db, shard.number, old, 1};
    auto notice = log.uploaded(pos, 90001);
    KJ_REQUIRE(!notice.poll(wait) && io.streams.front().notifiedThrough == 1);
    KJ_REQUIRE(log.activity().retainedAppends == unsigned(!late));
    io.create.release();
    wait.poll();
    KJ_REQUIRE(io.bucket.size() == 2 && io.durable.size() == 1);
    if (late) refused(retry.send(log, 90002, 0, 100).wait(wait), PartnerReply::PENDING);
    KJ_REQUIRE(log.activity().retainedAppends == unsigned(late));
    log.uploaded(pos, 90002).wait(wait);
    KJ_REQUIRE(!log.activity().retainedAppends && !log.activity().retainedBytes);
    refused(b.send(log, 90003, 0, 100).wait(wait), PartnerReply::PENDING);
    KJ_REQUIRE(log.activity().retainedAppends == 1 && !notice.poll(wait));
    io.trimReply.release();
    notice.wait(wait);
    scan.wait(wait);
    confirmed(b.send(log, 90004, 100).wait(wait), 1, b.database);
  }
}

void finishBeforeQueuedTimer(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.recoveryUploads = limits.finishUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto b = otherTenant(1);
  for (auto d : {db, facet}) confirmed(Record{1, d}.send(log).wait(wait), 1, d);
  io.create.hold = true;
  auto scan = log.tick(90000);
  KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == 1 && log.activity().queuedUploads == 1);
  confirmed(Record{1, db, successor}.send(log).wait(wait), 1, db, successor);
  confirmed(Record{1, b, old, tenantB.number}.send(log).wait(wait), 1, b);
  auto busy = log.finish(shard, successor, Term{6}, {}, 1);
  KJ_REQUIRE(!busy.poll(wait) && io.attempts.size() == 2);
  auto answer = log.finish(tenantB, old, successor, {}, 1);
  KJ_REQUIRE(!answer.poll(wait) && log.activity().queuedUploads == 2);
  io.create.waiting.front()->fulfill();
  KJ_REQUIRE(!answer.poll(wait) && io.attempts.size() == 3 && io.attempts.back().database == b);
  io.create.waiting.at(2)->fulfill();
  KJ_REQUIRE(answer.poll(wait) && !busy.poll(wait) && io.attempts.back().database == facet);
  io.create.release();
  answer.wait(wait);
  busy.wait(wait);
  scan.wait(wait);
  KJ_REQUIRE(io.attempts.size() == 4 && log.activity().slotHandoffs == 2);
}

void queuedBeforeFreshVisit(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 1;
  PartnerLimits limits;
  limits.recoveryUploads = limits.finishUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto c = otherTenant(1), d = otherTenant(2);
  confirmed(Record{1}.send(log).wait(wait), 1);
  for (auto item : {c, d})
    confirmed(Record{1, item, old, tenantB.number}.send(log).wait(wait), 1, item);
  io.create.hold = true;
  auto busy = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!busy.poll(wait) && io.attempts.size() == 1);
  auto answer = log.finish(tenantB, old, successor, {}, 2);
  KJ_REQUIRE(!answer.poll(wait) && log.activity().queuedUploads == 1);
  io.backgroundOrder = {2, 1, 0};
  auto scan = log.tick(1);
  KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == 2 && io.attempts.back().database == c);
  io.create.waiting.at(1)->fulfill();
  KJ_REQUIRE(!answer.poll(wait) && io.attempts.size() == 3 && io.attempts.back().database == d);
  io.create.release();
  scan.wait(wait);
  answer.wait(wait);
  busy.wait(wait);
  KJ_REQUIRE(io.attempts.size() == 3);
}

void parkedTrimProgress(kj::WaitScope& wait) {
  for (bool early : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.recoveryUploads = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    io.pageSizeLimit = 32;
    confirmed(Record{1}.send(log).wait(wait), 1);
    io.trimReply.hold = true;
    auto first = log.tick(90000);
    KJ_REQUIRE(!first.poll(wait) && io.trimReply.waiting.size() == 1);
    for (uint32_t i = 1; i <= 32; ++i) {
      Database d{db.object, i};
      confirmed(Record{1, d}.send(log).wait(wait), 1, d);
    }
    auto second = log.tick(90001);
    KJ_REQUIRE(!second.poll(wait) && io.trimReply.waiting.size() == 33);
    auto releasePieces = [&] {
      for (uint32_t i = 1; i < 32; ++i) io.trimReply.waiting.at(i)->fulfill();
      wait.poll();
    };
    if (early) releasePieces();
    Database d{db.object, 33};
    confirmed(Record{1, d}.send(log).wait(wait), 1, d);
    auto third = log.tick(90002);
    KJ_REQUIRE(!third.poll(wait) && io.trimReply.waiting.size() == 34);
    auto b = otherTenant();
    confirmed(Record{1, b, old, tenantB.number}.send(log).wait(wait), 1, b);
    io.trimReply.hold = false;
    auto due = log.tick(90003);
    if (!early) releasePieces();
    // The new walk can yield its place as soon as both sets of
    // outstanding replies fit. No additional timer or full join.
    wait.poll();
    KJ_REQUIRE(io.attempts.size() == 35 && !second.poll(wait));
    io.trimReply.waiting.at(32)->fulfill();
    wait.poll();
    KJ_REQUIRE(second.poll(wait) && !third.poll(wait) && !first.poll(wait));
    KJ_REQUIRE(io.attempts.size() == 35 && io.attempts.back().database == b);
    io.trimReply.release();
    first.wait(wait);
    second.wait(wait);
    third.wait(wait);
    due.wait(wait);
  }
}

void dueDuringRunningPublisher(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.recoveryUploads = 2;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.create.hold = true;
  auto first = log.tick(90000);
  KJ_REQUIRE(!first.poll(wait) && io.attempts.size() == 1);
  confirmed(Record{2}.send(log, 90001).wait(wait), 2);
  auto due = log.tick(180001);
  wait.poll();
  KJ_REQUIRE(io.attempts.size() == 1);
  io.trimReply.hold = true;
  io.create.release();
  wait.poll();
  KJ_REQUIRE(io.attempts.size() == 2 && io.attempts.back().file.start == 2);
  KJ_REQUIRE(io.trimReply.waiting.size() == 1 && io.durable.size() == 1);
  io.trimReply.release();
  first.wait(wait);
  due.wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.trims == 2);
}

void pastFullTrimPage(kj::WaitScope& wait) {
  for (bool scoped : {false, true}) {
    Fake io;
    io.pageSizeLimit = 32;
    PartnerLimits limits;
    limits.recoveryUploads = limits.finishUploads = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    for (uint32_t i = 1; i <= 32; ++i) {
      Database d{db.object, i};
      confirmed(Record{1, d}.send(log).wait(wait), 1, d);
    }
    auto b = scoped ? db : otherTenant();
    confirmed(Record{1, b, old, scoped ? shard.number : tenantB.number}.send(log).wait(wait), 1, b);
    io.trimReply.hold = true;
    auto drain = scoped ? log.finish(shard, old, successor, {}, 33).ignoreResult() : log.tick(90000);
    KJ_REQUIRE(!drain.poll(wait) && io.trimReply.waiting.size() >= 32);
    KJ_REQUIRE(io.attempts.size() == 33 && io.attempts.back().database == b);
    io.trimReply.release();
    drain.wait(wait);
    KJ_REQUIRE(io.durable.empty() && io.attempts.size() == 33);
  }
}

void noticeDuringSettlement(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  io.deletedFacets.insert(Fake::markOf(facet));
  io.discardGate.hold = true;
  auto answer = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!answer.poll(wait) && io.settleRequests == 1 && io.streams.front().closedThrough == 1);
  for (auto time : {1, 2}) log.uploaded({facet, shard.number, old, 1}, time).wait(wait);
  KJ_REQUIRE(!io.streams.front().settledThrough && !answer.poll(wait));
  io.discardGate.release();
  KJ_REQUIRE(answer.wait(wait).databases.empty() && io.streams.front().settledThrough == 1);
}

void coverageAcrossBatch(kj::WaitScope& wait) {
  for (bool delayed : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.stagingBytes = 536;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    for (uint64_t i = 1; i <= 3; ++i) confirmed(Record{i}.send(log).wait(wait), i);
    io.create.hold = true;
    auto answer = log.finish(shard, old, successor, {}, 1);
    KJ_REQUIRE(!answer.poll(wait) && io.attempts.size() == 1 && io.attempts.front().file.end == 1);
    io.trimReply.hold = delayed;
    auto notice = log.uploaded({db, shard.number, old, 2}, 1);
    KJ_REQUIRE(notice.poll(wait) != delayed);
    io.trimReply.hold = false;
    KJ_REQUIRE(io.durable.size() == 1);
    io.create.release();
    wait.poll();
    KJ_REQUIRE(io.attempts.size() == 2 && io.attempts.back().file.start == 3);
    io.trimReply.release();
    notice.wait(wait);
    KJ_REQUIRE(answer.wait(wait).databases == std::vector{db});
    KJ_REQUIRE(io.attempts.size() == 2 && io.durable.empty());
  }
}

void releaseCoveredPieces(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.assemblyCount = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  Record a{1}, b{1, otherTenant(), old, tenantB.number};
  refused(a.send(log, 0, 0, 100).wait(wait), PartnerReply::PENDING);
  io.trimReply.hold = true;
  PartnerPosition pos{db, shard.number, old, 1};
  auto first = log.uploaded(pos, 1);
  KJ_REQUIRE(!first.poll(wait) && io.trimReply.waiting.size() == 1 && log.activity().retainedAppends == 1);
  log.uploaded(pos, 2).wait(wait);
  KJ_REQUIRE(!log.activity().retainedAppends && !log.activity().retainedBytes && !first.poll(wait));
  refused(b.send(log, 3, 0, 100).wait(wait), PartnerReply::PENDING);
  io.trimReply.release();
  first.wait(wait);
  confirmed(b.send(log, 4, 100).wait(wait), 1, b.database);
}

void spareJoinsQueue(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.recoveryUploads = 2;
  limits.finishUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto b = otherTenant(1);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  io.create.hold = true;
  auto timer = log.tick(90000);
  KJ_REQUIRE(!timer.poll(wait) && io.attempts.size() == 1);
  Shard sibling{shard.namespaceId, shard.number + 1};
  Database root{onShard(sibling.number), 0};
  confirmed(Record{1, root, old, sibling.number}.send(log, 90000).wait(wait), 1, root);
  confirmed(Record{1, b, old, tenantB.number}.send(log, 90000).wait(wait), 1, b);
  io.hint.hold = true;
  auto a = log.finish(sibling, old, successor, {}, 1);
  KJ_REQUIRE(!a.poll(wait) && io.hint.waiting.size() == 1);
  auto answer = log.finish(tenantB, old, successor, {}, 1);
  KJ_REQUIRE(!answer.poll(wait) && log.activity().queuedUploads == 1);
  io.create.hold = false;
  auto spare = log.tick(90001);
  KJ_REQUIRE(answer.poll(wait) && !timer.poll(wait) && !a.poll(wait));
  KJ_REQUIRE(answer.wait(wait).databases == std::vector{b} && io.attempts.back().database == b);
  io.create.release();
  io.hint.release();
  timer.wait(wait);
  a.wait(wait);
  spare.wait(wait);
}

void scopedOrderFirst(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.recoveryUploads = limits.finishUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto c = otherTenant(1), d = otherTenant(2);
  confirmed(Record{1}.send(log).wait(wait), 1);
  for (auto database : {c, d})
    confirmed(Record{1, database, old, tenantB.number}.send(log).wait(wait), 1, database);
  io.pageSizeLimit = 3;
  io.backgroundOrder = {0, 2, 1};
  io.create.hold = true;
  auto a = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!a.poll(wait) && io.attempts.size() == 1);
  auto b = log.finish(tenantB, old, successor, {}, 2);
  KJ_REQUIRE(!b.poll(wait) && log.activity().queuedUploads == 2);
  auto scan = log.tick(1);
  KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == 2 && io.attempts[1].database == c);
  io.create.waiting.at(1)->fulfill();
  KJ_REQUIRE(!b.poll(wait) && io.attempts.size() == 3 && io.attempts[2].database == d);
  io.create.release();
  b.wait(wait);
  scan.wait(wait);
  a.wait(wait);
  KJ_REQUIRE(log.activity().queuedUploads == 2 && io.attempts.size() == 3);
}

void tickDuringSpareTrim(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.recoveryUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto b = otherTenant(1);
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(Record{1, facet}.send(log, 1).wait(wait), 1, facet);
  confirmed(Record{1, b, old, tenantB.number}.send(log, 2).wait(wait), 1, b);
  io.pageSizeLimit = 3;
  io.create.hold = true;
  auto first = log.tick(90000);
  KJ_REQUIRE(!first.poll(wait) && io.attempts.size() == 1);
  auto second = log.tick(90001);
  KJ_REQUIRE(!second.poll(wait));
  io.create.waiting.front()->fulfill();
  first.wait(wait);
  wait.poll();  // Let the next slot complete its successor check.
  KJ_REQUIRE(io.attempts.size() == 2 && io.attempts.back().database == facet);
  io.trimReply.hold = true;
  io.create.release();
  wait.poll();
  KJ_REQUIRE(io.trimReply.waiting.size() == 1);
  io.trimReply.hold = false;
  auto third = log.tick(90002);
  wait.poll();
  KJ_REQUIRE(io.attempts.size() == 3 && io.attempts.back().database == b);
  io.trimReply.release();
  second.wait(wait);
  third.wait(wait);
}

void tickBeforeSlotReturn(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.recoveryUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.create.hold = true;
  auto first = log.tick(90000);
  KJ_REQUIRE(!first.poll(wait) && io.attempts.size() == 1);
  confirmed(Record{2}.send(log, 90001).wait(wait), 2);
  auto due = log.tick(180001);
  KJ_REQUIRE(!due.poll(wait));
  io.evidence.hold = true;
  io.create.release();
  wait.poll();
  KJ_REQUIRE(io.evidence.waiting.size() == 1 && io.attempts.size() == 2 && io.attempts.back().file.start == 2);
  io.evidence.release();
  first.wait(wait);
  due.wait(wait);
  // The busy tick joined the first scan. Its saved check is log-owned.
  wait.poll();
  KJ_REQUIRE(io.durable.empty() && io.trims == 2);
}

void yieldDuringPriorityWalk(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 32;
  PartnerLog log("peer", io, 30000, io.limit, io);
  for (uint32_t n = 1; n <= 1024; ++n) {
    Record row{1, {db.object, n}};
    io.save({row.database, shard.number, old, 1, 0, row.post, {100, pageSize, row.frames}}, false, 1);
  }
  auto ready = kj::evalLater([&] { return io.recoveryPages; });
  auto tick = log.tick(2);
  // Bound the work before a ready callback by pages, independent of
  // journal size. Allow one more page for the promise continuation.
  KJ_REQUIRE(ready.wait(wait) <= 2);
  tick.wait(wait);
  KJ_REQUIRE(io.recoveryPages == 64 && io.attempts.empty());
}

void cleanupBeforeTimerPass(kj::WaitScope& wait) {
  // A primary walk must finish its overflow after making progress on
  // live uploads, even if no later tick arrives.
  for (uint32_t count : {32u, 35u, 97u}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    auto b = otherTenant();
    confirmed(Record{1, b, old, tenantB.number}.send(log).wait(wait), 1, b);
    for (uint32_t n = 1; n <= count; ++n) {
      Record row{1, {db.object, n}};
      // An unfenced deletion near the start can overflow on the timer
      // pass after a later fenced page has already overflowed.
      auto term = count == 97 && n == 1 ? successor : old;
      io.save({row.database, shard.number, term, 1, 0, row.post, {100, pageSize, row.frames}});
    }
    io.fences.emplace_back(shard, old);
    io.status = PartnerNamespace::MARKED_DELETED;
    io.discardGate.hold = io.create.hold = true;
    auto scan = log.tick(90000);
    wait.poll();
    KJ_REQUIRE(io.discardRequests == 32 && io.attempts.size() == 1 && io.attempts.front().database == b);
    if (count > 32) {
      io.discardGate.waiting.front()->fulfill();
      KJ_REQUIRE(!scan.poll(wait) && io.discards == 1 && io.discardRequests == 33);
    }
    io.discardGate.release();
    KJ_REQUIRE(!scan.poll(wait));
    KJ_REQUIRE(io.discards == count && io.discardRequests == count);
    io.create.release();
    scan.wait(wait);
    KJ_REQUIRE(io.rows.size() == 1);
  }
}

void observedCoverage(kj::WaitScope& wait) {
  enum Scenario { LOST, DELAYED, RUNNING };
  for (auto scenario : {LOST, DELAYED, RUNNING}) {
    bool running = scenario == RUNNING;
    Fake io;
    PartnerLimits limits;
    limits.finishUploads = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    auto b = otherTenant(5);
    confirmed(Record{1}.send(log).wait(wait), 1);
    confirmed(Record{1, b, old, tenantB.number}.send(log).wait(wait), 1, b);
    io.hint.hold = true;
    auto a = log.finish(shard, old, successor, {}, 1);
    KJ_REQUIRE(!a.poll(wait) && io.hint.waiting.size() == 1);
    auto first = log.finish(tenantB, old, successor, {}, 1);
    KJ_REQUIRE(!first.poll(wait) && io.attempts.empty());
    if (running) {
      io.create.hold = true;
      auto recovery = log.tick(1);
      KJ_REQUIRE(!recovery.poll(wait) && io.create.waiting.size() == 1);
      log.uploaded({facet, shard.number, old, 1}, 1).wait(wait);
      KJ_REQUIRE(!first.poll(wait));
    }
    auto retry = log.finish(tenantB, old, Term{6}, {}, 1);
    io.trimReply.hold = scenario == DELAYED;
    io.loseTrimReply = scenario == LOST;
    PartnerPosition proof{b, tenantB.number, old, 1};
    auto notice = log.uploaded(proof, 2);
    if (!running) {
      if (scenario == LOST) {
        fails(kj::mv(notice), wait, "lost trim reply");
        io.loseTrimReply = false;
      } else {
        KJ_REQUIRE(!notice.poll(wait) && io.trimReply.waiting.size() == 1);
      }
      KJ_REQUIRE(!first.poll(wait) && !retry.poll(wait));
      auto repeated = log.uploaded(proof, 3);
      KJ_REQUIRE(repeated.poll(wait));
      repeated.wait(wait);
    }
    KJ_REQUIRE(first.poll(wait) && retry.poll(wait) && !a.poll(wait));
    KJ_REQUIRE(first.wait(wait).databases.empty() && retry.wait(wait).databases.empty());
    KJ_REQUIRE(io.attempts.size() == unsigned(running));
    io.trimReply.release();
    if (scenario != LOST) notice.wait(wait);
    io.create.release();
    io.hint.release();
    a.wait(wait);
  }
}

// The repeat can use durable coverage before the original reply arrives.
// That proof does not discharge a restarted holder's mark read (§6.1).
void repeatedNoticeAfterRestart(kj::WaitScope& wait) {
  for (bool lost : {false, true}) {
    Fake io;
    {
      PartnerLog log("peer", io, 30000, io.limit, io);
      confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
      confirmed(Record{2, facet}.send(log).wait(wait), 2, facet);
      io.deletedFacets.insert(Fake::markOf(facet));
      io.failClose = true;
      fails(log.tick(90000), wait, "closure failed");
    }
    io.failClose = false;
    PartnerLog log("peer", io, 30000, io.limit, io);
    PartnerPosition proof{facet, shard.number, old, 2};
    io.loseTrimReply = lost;
    io.trimReply.hold = !lost;
    auto first = log.uploaded(proof, 90001);
    if (lost) {
      fails(kj::mv(first), wait, "lost trim reply");
      io.loseTrimReply = false;
    } else {
      KJ_REQUIRE(!first.poll(wait) && io.trimReply.waiting.size() == 1);
    }
    auto repeat = log.uploaded(proof, 90002);
    KJ_REQUIRE(repeat.poll(wait));
    repeat.wait(wait);
    KJ_REQUIRE(io.trims == 1 && io.active.empty() && io.durable.empty() && io.markReads == 1);
    io.holdMark = 2;
    io.markGate.hold = true;
    refused(Record{2, facet}.send(log).wait(wait), PartnerReply::FULL);
    refused(Record{3, facet}.send(log).wait(wait), PartnerReply::FULL);
    KJ_REQUIRE(io.markReads == 2 && io.markGate.waiting.size() == 1 && io.appends == 2);
    io.markGate.release();
    wait.poll();
    KJ_REQUIRE(io.settles == 1 && io.streams.front().settledThrough == 2);
    if (!lost) {
      io.trimReply.release();
      first.wait(wait);
    }
    refused(Record{2, facet}.send(log).wait(wait), PartnerReply::INVALID);
    refused(Record{3, facet}.send(log).wait(wait), PartnerReply::INVALID);
    KJ_REQUIRE(io.trims == 1 && io.appends == 2 && io.durable.empty());
  }
}

void deadlineBehindHint(kj::WaitScope& wait) {
  for (bool busy : {false, true}) {
    for (bool pressure : {false, true}) {
      Fake io;
      io.pageSizeLimit = 32;
      PartnerLimits limits;
      limits.recoveryUploads = busy ? 1 : 2;
      PartnerLog log("peer", io, 30000, io.limit, io, limits);
      auto b = otherTenant(1);
      confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
      confirmed(Record{1}.send(log, 1).wait(wait), 1);
      confirmed(Record{1, b, old, tenantB.number}.send(log, 1).wait(wait), 1, b);
      io.create.hold = true;
      auto first = log.tick(90000);
      KJ_REQUIRE(!first.poll(wait) && io.attempts.size() == 1);
      io.create.hold = false;
      io.full = pressure;
      io.loseHintReply = true;
      {
        auto canceled = log.tick(pressure ? 90000 : 90001);
        if (busy) { KJ_REQUIRE(!canceled.poll(wait)); }
      }
      io.full = false;
      if (busy) {
        auto stale = log.tick(89999);
        io.create.release();
      }
      wait.poll();
      KJ_REQUIRE(io.hintAttempts >= 1 && io.attempts.size() == 2 && io.attempts.back().database == b);
      if (!busy) { KJ_REQUIRE(!first.poll(wait)); }
      io.create.release();
      wait.poll();
      io.loseHintReply = false;
      log.tick(90002).wait(wait);
      KJ_REQUIRE(io.durable.empty());
    }
  }
}

void eitherSlotReturns(kj::WaitScope& wait) {
  for (bool releaseFirst : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.recoveryUploads = 2;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    auto b = otherTenant(1);
    confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
    confirmed(Record{1}.send(log, 1).wait(wait), 1);
    confirmed(Record{1, b, old, tenantB.number}.send(log, 2).wait(wait), 1, b);
    io.create.hold = true;
    auto first = log.tick(90000);
    KJ_REQUIRE(!first.poll(wait) && io.attempts.size() == 1);
    auto second = log.tick(90001);
    KJ_REQUIRE(!second.poll(wait) && io.attempts.size() == 2);
    {
      auto lost = log.tick(90002);
      KJ_REQUIRE(!lost.poll(wait));
    }
    io.create.waiting.at(releaseFirst ? 0 : 1)->fulfill();
    wait.poll();
    KJ_REQUIRE(io.attempts.size() == 3 && io.attempts.back().database == b);
    io.create.release();
    first.wait(wait);
    second.wait(wait);
    wait.poll();
    KJ_REQUIRE(io.durable.empty());
  }
}

void cleanupBehindDeadline(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 1;
  PartnerLimits limits;
  limits.recoveryUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto b = otherTenant();
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(Record{1, b, old, tenantB.number}.send(log, 1).wait(wait), 1, b);
  io.status = PartnerNamespace::MARKED_DELETED;
  io.discardGate.hold = true;
  auto first = log.tick(1);
  KJ_REQUIRE(!first.poll(wait) && io.discardRequests == 1);
  for (uint32_t i = 1; i <= 100; ++i) {
    Record row{1, {db.object, i}};
    io.save({row.database, shard.number, old, 1, 0, row.post, {100, pageSize, row.frames}});
    auto canceled = log.tick(i + 1);
    wait.poll();
  }
  KJ_REQUIRE(io.discardRequests >= 2 && io.discardRequests <= 32 && io.attempts.empty());
  auto due = log.tick(90001);
  wait.poll();
  KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == b);
  KJ_REQUIRE(log.activity().liveStreams <= 32 && !first.poll(wait));
  io.discardGate.release();
  first.wait(wait);
  due.wait(wait);
  log.tick(90002).wait(wait);
  KJ_REQUIRE(io.rows.size() == 1 && log.activity().liveStreams == 0);
}

void nextPageDuringTrim(kj::WaitScope& wait) {
  for (bool scoped : {false, true}) {
    for (bool reply : {false, true}) {
      Fake io;
      io.pageSizeLimit = 1;
      PartnerLimits limits;
      limits.recoveryUploads = limits.finishUploads = 1;
      PartnerLog log("peer", io, 30000, io.limit, io, limits);
      auto b = scoped ? facet : otherTenant();
      confirmed(Record{1}.send(log).wait(wait), 1);
      confirmed(Record{1, b, old, scoped ? shard.number : tenantB.number}.send(log).wait(wait), 1, b);
      auto& trim = reply ? io.trimReply : io.evidence;
      io.create.hold = trim.hold = true;
      auto drain = scoped ? log.finish(shard, old, successor, {}, 2).ignoreResult() : log.tick(90000);
      KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == 1 && io.attempts.front().database == db);
      KJ_REQUIRE(trim.waiting.empty());
      io.create.waiting.front()->fulfill();
      KJ_REQUIRE(!drain.poll(wait) && trim.waiting.size() == 1);
      KJ_REQUIRE(io.attempts.size() == 2 && io.attempts.back().database == b);
      KJ_REQUIRE(io.durable.size() == (reply ? 1 : 2));
      trim.release();
      io.create.release();
      drain.wait(wait);
      KJ_REQUIRE(io.attempts.size() == 2 && io.durable.empty());
    }
  }
}

void timerOnlyFirstPage(kj::WaitScope& wait) {
  for (auto size : {1u, 2u, 5u}) {
    for (bool closed : {true, false}) {
      Fake io;
      io.pageSizeLimit = size;
      PartnerLimits limits;
      limits.recoveryUploads = 1;
      PartnerLog log("peer", io, 30000, io.limit, io, limits);
      for (auto i : {1u, 2u, 3u, 4u}) {
        auto database = otherTenant(i);
        confirmed(Record{1, database, old, tenantB.number}.send(log).wait(wait), 1, database);
      }
      confirmed(Record{1}.send(log).wait(wait), 1);
      if (closed) io.fences.emplace_back(tenantB, old);
      io.backgroundOrder = {4, 0, 1, 2, 3};
      io.create.hold = true;
      auto drain = log.tick(90000);
      for (unsigned i = 0; i < 5; ++i) {
        KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == i + 1);
        auto index = closed ? (i + 1) % 5 : i;
        KJ_REQUIRE(io.attempts.back().database == (index ? otherTenant(index) : db));
        io.create.waiting.at(i)->fulfill();
      }
      drain.wait(wait);
      KJ_REQUIRE(io.attempts.size() == 5 && io.durable.empty());
    }
  }
}

void dueDuringTrim(kj::WaitScope& wait) {
  for (bool reply : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.recoveryUploads = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    confirmed(Record{1}.send(log).wait(wait), 1);
    auto& trim = reply ? io.trimReply : io.evidence;
    trim.hold = true;
    auto first = log.tick(90000);
    KJ_REQUIRE(!first.poll(wait) && io.bucket.size() == 1 && trim.waiting.size() == 1);
    // Rechecking the already published target has nothing to send.
    auto same = log.tick(90000);
    KJ_REQUIRE(same.poll(wait) && io.attempts.size() == 1);
    same.wait(wait);
    confirmed(Record{2}.send(log, 90001).wait(wait), 2);
    if (reply) {
      // Once the first trim is durable the receipt clock starts at 90001.
      log.tick(180000).wait(wait);
      KJ_REQUIRE(io.attempts.size() == 1);
    }
    auto due = log.tick(180001);
    wait.poll();
    KJ_REQUIRE(io.attempts.size() == 2 && io.attempts.back().file.start == 2);
    KJ_REQUIRE(trim.waiting.size() == 1 && io.durable.size() == (reply ? 1 : 2));
    KJ_REQUIRE(io.streams[0].uploadedThrough == unsigned(reply));
    if (!reply) { KJ_REQUIRE(!first.poll(wait)); }
    trim.release();
    first.wait(wait);
    due.wait(wait);
    KJ_REQUIRE(io.durable.empty() && io.trims == 2 && io.attempts.size() == 2);
  }
}

void closedBeforeTimer(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 3;
  PartnerLimits limits;
  limits.recoveryUploads = 2;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  for (auto database : {otherTenant(3), otherTenant(4), otherTenant(1), otherTenant(2)})
    confirmed(Record{1, database, old, tenantB.number}.send(log).wait(wait), 1, database);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.fences.emplace_back(tenantB, old);
  io.backgroundOrder = {0, 1, 4, 2, 3};
  io.create.hold = true;
  auto drain = log.tick(90000);
  KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == 2);
  for (auto n : {1u, 2u, 3u}) {
    io.create.waiting.at(n)->fulfill();
    KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == n + 2);
    KJ_REQUIRE(io.attempts.back().database == (n == 3 ? db : otherTenant(n)));
  }
  io.create.release();
  drain.wait(wait);
}

void nextTargetDuringTrim(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.evidence.hold = true;
  auto first = log.tick(90000);
  KJ_REQUIRE(!first.poll(wait) && io.bucket.size() == 1);
  confirmed(Record{2}.send(log, 90001).wait(wait), 2);
  auto finish = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!finish.poll(wait) && io.attempts.size() == 2 && io.durable.size() == 2);
  io.evidence.release();
  first.wait(wait);
  finish.wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.attempts.size() == 2);
}

void scanOrder(kj::WaitScope& wait) {
  for (bool scoped : {false, true}) {
    for (bool reverse : {false, true}) {
      Fake io;
      PartnerLimits limits;
      limits.recoveryUploads = limits.finishUploads = 2;
      PartnerLog log("peer", io, 30000, io.limit, io, limits);
      auto b = otherTenant(1), c = otherTenant(2);
      for (auto database : {otherTenant(3), otherTenant(4), c, b})
        confirmed(Record{1, database, old, tenantB.number}.send(log).wait(wait), 1, database);
      confirmed(Record{1}.send(log).wait(wait), 1);
      auto& order = scoped ? io.scopedOrder : io.backgroundOrder;
      if (!reverse) order = {0, 1, 3, 2, 4};
      io.create.hold = true;
      if (!scoped) io.fences.emplace_back(tenantB, old);
      auto drain = scoped ? log.finish(tenantB, old, successor, {}, 4).ignoreResult() : log.tick(90000);
      KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == 2);
      io.create.waiting.at(1)->fulfill();
      KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == 3);
      KJ_REQUIRE(io.attempts[2].database == (reverse ? c : b));
      io.create.waiting.at(2)->fulfill();
      KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == 4);
      KJ_REQUIRE(io.attempts[3].database == (reverse ? b : c));
      io.create.waiting.at(3)->fulfill();
      KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == (scoped ? 4 : 5));
      if (!scoped) { KJ_REQUIRE(io.attempts.back().database == db); }
      io.create.release();
      drain.wait(wait);
    }
  }
}

void overlappingScans(kj::WaitScope& wait) {
  for (bool reverse : {false, true}) {
    for (bool early : {false, true}) {
      Fake io;
      PartnerLimits limits;
      limits.recoveryUploads = limits.finishUploads = 1;
      PartnerLog log("peer", io, 30000, io.limit, io, limits);
      auto b = otherTenant(1), c = otherTenant(2);
      confirmed(Record{1}.send(log).wait(wait), 1);
      confirmed(Record{1, facet, successor}.send(log).wait(wait), 1, facet, successor);
      for (auto database : {c, b})
        confirmed(Record{1, database, old, tenantB.number}.send(log).wait(wait), 1, database);
      io.fences.emplace_back(tenantB, old);
      io.pageSizeLimit = 4;
      (reverse ? io.backgroundOrder : io.scopedOrder) = {0, 1, 3, 2};
      io.create.hold = true;
      auto a = log.finish(shard, old, successor, {}, 1);
      KJ_REQUIRE(!a.poll(wait));
      // Fill recovery with a different, closed stream.
      io.fences.emplace_back(shard, successor);
      auto scan = log.tick(1);
      KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == 2);
      auto before = log.activity();
      KJ_REQUIRE(before.queuedUploads == 2);
      if (early) {
        io.create.waiting.at(1)->fulfill();
        KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == 3);
      }
      auto second = log.finish(tenantB, old, successor, {}, 2);
      KJ_REQUIRE(!second.poll(wait));
      KJ_REQUIRE(log.activity().queuedUploads == before.queuedUploads);
      if (!early) io.create.waiting.at(0)->fulfill();
      KJ_REQUIRE(!second.poll(wait) && io.attempts.size() == 3);
      KJ_REQUIRE(io.attempts[2].database == (reverse ? b : c));
      io.create.waiting.at(2)->fulfill();
      KJ_REQUIRE(!second.poll(wait) && io.attempts.size() == 4);
      KJ_REQUIRE(io.attempts[3].database == (reverse ? c : b));
      io.create.release();
      second.wait(wait);
      scan.wait(wait);
      a.wait(wait);
      KJ_REQUIRE(io.attempts.size() == 4 && io.durable.empty());
    }
  }
}

void slotHandoff(kj::WaitScope& wait) {
  for (auto count : {33u, 200u}) {
    Fake io;
    io.pageSizeLimit = 32;
    PartnerLimits limits;
    limits.recoveryUploads = count == 33 ? 2 : 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    for (uint32_t i = 1; i <= count; ++i) {
      Database database{db.object, i};
      confirmed(Record{1, database}.send(log).wait(wait), 1, database);
    }
    io.create.hold = true;
    auto scan = log.tick(90000);
    KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == limits.recoveryUploads);
    for (auto i = limits.recoveryUploads - 1; i < count - 1; ++i) {
      auto before = log.activity().slotHandoffs;
      io.create.waiting.at(i)->fulfill();
      KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == i + 2);
      KJ_REQUIRE(io.attempts.back().database.number == i + 2);
      KJ_REQUIRE(log.activity().slotHandoffs <= before + 1);
    }
    io.create.release();
    scan.wait(wait);
    KJ_REQUIRE(io.bucket.size() == count && io.durable.empty());
    KJ_REQUIRE(log.activity().queuedUploads == log.activity().slotHandoffs);
    KJ_REQUIRE(log.activity().slotHandoffs >= 32 - limits.recoveryUploads);
  }
}

// A verified snapshot can prove publication of the first held record.
// Its suffix has the same timing as a suffix after our own create.
void suffixAfterSnapshot(kj::WaitScope& wait) {
  for (bool reply : {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    Record second{2};
    second.proven = true;
    confirmed(second.send(log).wait(wait), 2);
    confirmed(Record{3}.send(log).wait(wait), 3);
    io.files = {{"snapshot", {1, 2, second.post, pageSize, old, File::SNAPSHOT}}};
    io.bucket.emplace_back(FileKey{db, {File::SNAPSHOT, 1, 2, old}}, "snapshot");
    auto& trim = reply ? io.trimReply : io.evidence;
    trim.hold = true;
    auto answer = log.finish(shard, old, successor, {}, 1);
    KJ_REQUIRE(!answer.poll(wait) && io.verified == 1 && trim.waiting.size() == 1);
    KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().file.start == 3);
    KJ_REQUIRE(io.hints.size() == 1 && io.durable.size() == (reply ? 1 : 2));
    KJ_REQUIRE(io.streams.front().uploadedThrough == (reply ? 2 : 1));
    trim.release();
    KJ_REQUIRE(answer.wait(wait).databases == std::vector<Database>{db});
    KJ_REQUIRE(io.streams.front().uploadedThrough == 3 && io.durable.empty());
    // The snapshot covers 2, but this partner published 3 itself.
    log.uploaded({db, shard.number, old, 2}, 1).wait(wait);
    KJ_REQUIRE(log.finish(shard, old, successor, {}, 1).wait(wait).databases == std::vector<Database>{db});
    log.uploaded({db, shard.number, old, 3}, 2).wait(wait);
    KJ_REQUIRE(log.finish(shard, old, successor, {}, 1).wait(wait).databases.empty());
    KJ_REQUIRE(io.attempts.size() == 1);
  }
}

// Durable §§6.3, 10: B takes the slot after A publishes both files.
// A can lose its namespace during either serialized trim. Departure must
// still wait for A's reclamation, without discarding B's metadata.
void deletionAfterHandoff(kj::WaitScope& wait) {
  for (bool finalTrim : {true, false}) {
    Fake io;
    io.limit = 620;
    PartnerLimits limits;
    limits.recoveryUploads = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    auto b = otherTenant();
    confirmed(Record{1}.send(log).wait(wait), 1);
    confirmed(Record{2}.send(log).wait(wait), 2);
    confirmed(Record{1, b, old, tenantB.number}.send(log).wait(wait), 1, b);
    io.trimReply.hold = true;
    auto leaving = log.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait) && io.attempts.size() == 3 && io.attempts.back().database == b);
    KJ_REQUIRE(log.activity().slotHandoffs == 1 && io.trimReply.waiting.size() == 2);
    io.trimReply.waiting[1]->fulfill();  // B's trim completes first.
    if (finalTrim) io.trimReply.waiting[0]->fulfill();
    KJ_REQUIRE(!leaving.poll(wait) && io.streams.front().uploadedThrough == (finalTrim ? 2 : 1));
    io.status = PartnerNamespace::MARKED_DELETED;
    io.discardGate.hold = true;
    io.trimReply.release();
    KJ_REQUIRE(!leaving.poll(wait) && io.discardRequests == 1);
    io.discardGate.release();
    leaving.wait(wait);
    KJ_REQUIRE(io.discards == 1 && io.rows.size() == 1 && io.durable.empty());
    auto kept = io.lookup({b, tenantB.number, old, 0});
    KJ_REQUIRE(kept.has_value() && kept->uploadedThrough == 1);
    KJ_REQUIRE(io.trims == (finalTrim ? 3 : 2) && io.attempts.size() == 3);
  }
}

void publishBeforeTrim(kj::WaitScope& wait) {
  for (auto count : {2u, 40u}) {
    for (bool reply : {false, true}) {
      Fake io;
      if (count == 2) io.limit = 620;
      PartnerLog log("peer", io, 30000, io.limit, io);
      for (uint64_t n = 1; n <= count; ++n) confirmed(Record{n}.send(log).wait(wait), n);
      io.create.hold = true;
      auto& hold = reply ? io.trimReply : io.evidence;
      hold.hold = true;
      auto drain = count == 2 ? log.finish(shard, old, successor, {}, 1).ignoreResult() : log.tick(90000);
      KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == 1 && hold.waiting.empty());
      io.create.waiting.front()->fulfill();
      KJ_REQUIRE(!drain.poll(wait) && io.attempts.size() == 2 && io.bucket.size() == 1);
      auto boundary = count == 2 ? 1u : 32u;
      KJ_REQUIRE(io.attempts[1].file.start == boundary + 1 && io.attempts[1].file.end == count);
      io.create.release();
      KJ_REQUIRE(!drain.poll(wait) && io.bucket.size() == 2 && hold.waiting.size() == 1);
      KJ_REQUIRE(io.streams[0].uploadedThrough == (reply ? boundary : 0));
      KJ_REQUIRE(io.durable.size() == count - io.streams[0].uploadedThrough);
      hold.release();
      drain.wait(wait);
      KJ_REQUIRE(io.trims == 2 && io.streams[0].uploadedThrough == count && io.durable.empty());
    }
  }
}

// Durable §§6.3, 10: a continuation joins no new drain. Deletion during
// either the recovery check or the named-page mark still requires
// reclamation and cannot yield a vote.
void deletionDuringContinuation(kj::WaitScope& wait) {
  for (unsigned mark : {1u, 2u}) {
    Fake io;
    PartnerLimits limits;
    limits.pendingScopes = 1;
    std::string cursor;
    {
      PartnerLog log("peer", io, 30000, io.limit, io, limits);
      confirmed(Record{1}.send(log).wait(wait), 1);
      confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
      io.deletedFacets.insert(Fake::markOf(facet));
      auto first = log.finish(shard, old, successor, {}, 1).wait(wait);
      KJ_REQUIRE(first.databases == std::vector<Database>{db} && !first.next.empty());
      cursor = first.next;
    }
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    auto b = otherTenant();
    confirmed(Record{1, b, old, tenantB.number}.send(log).wait(wait), 1, b);
    io.create.hold = true;
    auto busy = log.finish(tenantB, old, successor, {}, 1);
    KJ_REQUIRE(!busy.poll(wait) && log.activity().pendingScopes == 1);
    io.holdMark = io.markReads + mark;
    io.markGate.hold = io.discardGate.hold = true;
    auto row = io.rows.at(Fake::key({facet, shard.number, old, 0}));
    auto next = log.finish(shard, old, successor, cursor, 1);
    KJ_REQUIRE(!next.poll(wait) && io.markGate.waiting.size() == 1);
    io.status = mark == 1 ? PartnerNamespace::MARKED_DELETED : PartnerNamespace::REMOVED;
    io.markGate.release();
    KJ_REQUIRE(!next.poll(wait) && io.discardRequests == 1 && io.discards == 0, mark);
    io.discardGate.release();
    fails(kj::mv(next), wait, "inactive namespace");
    KJ_REQUIRE(!io.lookup({facet, shard.number, old, 0}) && io.discards == 1);
    auto& answer = io.roster[Fake::Scope{shard.namespaceId, shard.number, old}];
    KJ_REQUIRE(!answer.contains(row));
    KJ_REQUIRE(!busy.poll(wait) && io.attempts.size() == 2 && io.settles == 1);
    io.create.release();
    busy.wait(wait);
  }
}

// A settled facet can still appear on a later page after a restart.
// Even with the only drain occupied, its page must recheck the mark.
void settledContinuationAtCapacity(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.pendingScopes = 1;
  auto root = otherTenant();
  auto child = otherTenant(1);
  auto sibling = otherTenant(2);
  io.pageSizeLimit = 1;
  std::string cursor;
  {
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    for (auto& database : {root, child, sibling})
      confirmed(Record{1, database, old, tenantB.number}.send(log).wait(wait), 1, database);
    // The barrier will fence the sibling's second record unsaved.
    io.copyToWorker = io.failFlush = io.failSettlement = true;
    fails(Record{2, sibling, old, tenantB.number}.send(log), wait, "worker barrier failed");
    io.copyToWorker = io.failFlush = io.failSettlement = false;
    io.deletedFacets.insert(Fake::markOf(child));
    io.deletedFacets.insert(Fake::markOf(sibling));
    io.loseDiscardReply = true;
    fails(log.tick(90000), wait, "lost settlement reply");
    io.loseDiscardReply = false;
    auto first = log.finish(tenantB, old, successor, {}, 1).wait(wait);
    KJ_REQUIRE(first.databases == std::vector<Database>{root} && !first.next.empty());
    cursor = first.next;
  }
  auto settlements = io.settles;
  KJ_REQUIRE(settlements >= 2 && io.attempts.size() == 1 && io.attempts.front().database == root);
  PartnerLog restarted("peer", io, 30000, io.limit, io, limits);
  confirmed(Record{1}.send(restarted).wait(wait), 1);
  io.create.hold = true;
  auto busy = restarted.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!busy.poll(wait) && restarted.activity().pendingScopes == 1);
  io.failMarkRead = true;
  fails(restarted.finish(tenantB, old, successor, cursor, 1), wait, "facet mark read failed");
  io.failMarkRead = false;
  // A later metadata page with an incomplete settlement still needs a
  // reservation, even though the next answer page names only the child.
  auto& later = io.streams.at(io.rows.at(Fake::key({sibling, tenantB.number, old, 0})));
  KJ_REQUIRE(later.durable.through == 1 && later.closedThrough == 2 && later.settledThrough == 2);
  later.settledThrough.reset();
  fails(restarted.finish(tenantB, old, successor, cursor, 1), wait, "outstanding partner finishes");
  // Covering only the durable prefix misses the admitted record.
  later.settledThrough = 1;
  fails(restarted.finish(tenantB, old, successor, cursor, 1), wait, "outstanding partner finishes");
  later.settledThrough = 2;
  // Check both closed rows, then the mark on the named page itself.
  io.holdMark = io.markReads + 3;
  io.markGate.hold = true;
  auto page = restarted.finish(tenantB, old, successor, cursor, 1);
  KJ_REQUIRE(!page.poll(wait) && io.markGate.waiting.size() == 1);
  io.markGate.release();
  auto next = page.wait(wait);
  KJ_REQUIRE(next.databases == std::vector<Database>{child} && !next.next.empty());
  auto last = restarted.finish(tenantB, old, successor, next.next, 1).wait(wait);
  KJ_REQUIRE(last.databases == std::vector<Database>{sibling} && last.next.empty());
  KJ_REQUIRE(!busy.poll(wait));
  KJ_REQUIRE(io.settles == settlements);
  KJ_REQUIRE(io.attempts.size() == 2 && io.attempts.back().database == db);
  io.create.release();
  busy.wait(wait);
}

void continuationAtCapacity(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.pendingScopes = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  auto b = otherTenant();
  for (auto number : {0u, 1u, 2u}) {
    auto database = otherTenant(number);
    confirmed(Record{1, database, old, tenantB.number}.send(log).wait(wait), 1, database);
  }
  auto first = log.finish(tenantB, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(first.databases == std::vector<Database>{b} && !first.next.empty());
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.create.hold = true;
  auto a = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!a.poll(wait) && log.activity().pendingScopes == 1);
  // The cursor cannot substitute for either proof.
  io.fences.erase(io.fences.begin());
  fails(log.finish(tenantB, old, successor, first.next, 1), wait, "outstanding partner finishes");
  io.fences.emplace_back(tenantB, old);
  auto retained = io.rows.at(Fake::key({b, tenantB.number, old, 1}));
  auto& journal = io.pending[{tenantB.namespaceId, tenantB.number, old}];
  journal.insert(retained);
  fails(log.finish(tenantB, old, successor, first.next, 1), wait, "outstanding partner finishes");
  journal.erase(retained);
  // Bypass the drain reservation, but still check the mark on this page.
  io.failMarkRead = true;
  fails(log.finish(tenantB, old, successor, first.next, 1), wait, "facet mark read failed");
  io.failMarkRead = false;
  auto next = log.finish(tenantB, old, successor, first.next, 1).wait(wait);
  KJ_REQUIRE(next.databases == std::vector<Database>{otherTenant(1)} && !next.next.empty());
  auto last = log.finish(tenantB, old, successor, next.next, 1).wait(wait);
  KJ_REQUIRE(last.databases == std::vector<Database>{otherTenant(2)} && last.next.empty());
  fails(log.finish(tenantB, Term{4}, successor, {}, 1), wait, "outstanding partner finishes");
  KJ_REQUIRE(!a.poll(wait) && log.activity().pendingScopes == 1);
  io.create.release();
  a.wait(wait);
}

void pagedRetry(kj::WaitScope& wait) {
  Fake io;
  std::string cursor;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
    confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
    auto first = log.finish(shard, old, successor, {}, 1).wait(wait);
    KJ_REQUIRE(first.databases == std::vector<Database>{db} && !first.next.empty());
    cursor = first.next;
    KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 2);
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  Term next{8};
  fails(log.finish(shard, old, next, cursor, 1), wait, "wrong finish cursor");
  auto second = log.finish(shard, old, successor, cursor, 1).wait(wait);
  KJ_REQUIRE(second.databases == std::vector<Database>{facet} && second.next.empty());
  auto repeated = log.finish(shard, old, next, {}, 1).wait(wait);
  KJ_REQUIRE(repeated.databases == std::vector<Database>{db} && !repeated.next.empty());
  auto last = log.finish(shard, old, next, repeated.next, 1).wait(wait);
  KJ_REQUIRE(last.databases == second.databases && last.next.empty());
  log.uploaded({db, shard.number, old, 1}, 1).wait(wait);
  auto remaining = log.finish(shard, old, next, {}, 1).wait(wait);
  KJ_REQUIRE(remaining.databases == second.databases && remaining.next.empty());
}

void deletionDuringPublication(kj::WaitScope& wait) {
  // An issued hint may complete after cleanup. It cannot authorize
  // another write, even while the registration still exists.
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.hint.hold = true;
  auto tick = log.tick(90000);
  KJ_REQUIRE(!tick.poll(wait) && io.hint.waiting.size() == 1);
  auto queued = Record{1}.send(log);
  io.status = PartnerNamespace::MARKED_DELETED;
  refused(queued.wait(wait), PartnerReply::INVALID);
  io.hint.release();
  tick.wait(wait);
  KJ_REQUIRE(io.hints.size() == 1 && io.attempts.empty() && io.trims == 0);
  KJ_REQUIRE(io.discards == 1 && io.durable.empty() && io.rows.empty());
  refused(Record{1}.send(log).wait(wait), PartnerReply::INVALID);
  fails(log.uploaded({db, shard.number, old, 1}, 0), wait, "misplaced notice");
  fails(log.finish(shard, old, successor, {}, 1), wait, "inactive namespace");
  KJ_REQUIRE(io.rows.empty() && io.appends == 1);

  for (auto database : {db, facet}) {
    Fake split;
    split.limit = 620;
    PartnerLog partner("peer", split, 30000, split.limit, split);
    confirmed(Record{1, database}.send(partner).wait(wait), 1, database);
    confirmed(Record{2, database}.send(partner).wait(wait), 2, database);
    split.trimReply.hold = true;
    auto leaving = partner.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait) && split.trims == 1 && split.durable.size() == 1);
    // Both files can be published before the first trim reply. Deletion
    // still prevents the second trim from recreating the journal.
    KJ_REQUIRE(split.attempts.size() == 2 && split.bucket.size() == 2);
    split.status = PartnerNamespace::MARKED_DELETED;
    split.trimReply.release();
    leaving.wait(wait);
    KJ_REQUIRE(split.hints.size() == (database == db ? 2 : 0) && split.attempts.size() == 2);
    KJ_REQUIRE(split.trims == 1 && split.discards == 1 && split.durable.empty());
  }

  Fake delayed;
  PartnerLimits one;
  one.assemblyCount = 1;
  PartnerLog receiving("peer", delayed, 30000, delayed.limit, delayed, one);
  confirmed(Record{1}.send(receiving).wait(wait), 1);
  Record second{2};
  second.proven = true;
  delayed.trimReply.hold = true;
  auto reply = second.send(receiving);
  KJ_REQUIRE(!reply.poll(wait) && delayed.durable.size() == 1);
  KJ_REQUIRE(receiving.activity().retainedAppends == 1);
  auto other = onShard(tenantB.number);
  other.namespaceId = tenantB.namespaceId;
  Record b{1, {other, 0}, old, tenantB.number};
  refused(b.send(receiving).wait(wait), PartnerReply::FULL);
  delayed.status = PartnerNamespace::MARKED_DELETED;
  receiving.tick(1).wait(wait);
  KJ_REQUIRE(delayed.rows.empty() && delayed.discards == 1);
  KJ_REQUIRE(receiving.activity().retainedAppends == 0 && receiving.activity().retainedBytes == 0);
  delayed.flush.hold = true;
  auto accepted = b.send(receiving);
  KJ_REQUIRE(!accepted.poll(wait) && delayed.unsynced.size() == 1);
  delayed.trimReply.release();
  refused(reply.wait(wait), PartnerReply::INVALID);
  wait.poll();
  KJ_REQUIRE(delayed.rows.empty() && delayed.hints.empty() && delayed.attempts.empty());
  KJ_REQUIRE(receiving.activity().retainedAppends == 1 && receiving.activity().retainedBytes == b.frames.size());
  delayed.flush.release();
  confirmed(accepted.wait(wait), 1, b.database);
  KJ_REQUIRE(receiving.activity().retainedAppends == 0 && receiving.activity().retainedBytes == 0);

  Fake late;
  PartnerLog closing("peer", late, 30000, late.limit, late);
  confirmed(Record{1}.send(closing).wait(wait), 1);
  late.create.hold = true;
  auto page = closing.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!page.poll(wait) && late.attempts.size() == 1);
  late.status = PartnerNamespace::MARKED_DELETED;
  late.create.release();
  fails(kj::mv(page), wait, "inactive namespace");
  KJ_REQUIRE(late.discards == 1 && late.trims == 0 && late.rows.empty());
}

void deletedWorker(kj::WaitScope& wait) {
  for (bool beforeLeave : {true, false}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.flush.hold = io.discardGate.hold = io.copyToWorker = true;
    auto pending = Record{1}.send(log);
    KJ_REQUIRE(!pending.poll(wait) && io.worker.has_value() && io.rows.empty());
    if (beforeLeave) io.status = PartnerNamespace::MARKED_DELETED;
    auto leaving = log.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait) && io.closed);
    io.status = PartnerNamespace::MARKED_DELETED;
    auto tick = log.tick(1);
    KJ_REQUIRE(!tick.poll(wait) && !leaving.poll(wait));
    KJ_REQUIRE(io.discardRequests == 1 && io.worker.has_value() && io.rows.empty());
    KJ_REQUIRE(io.unsynced.size() == 1);
    KJ_REQUIRE(log.activity().retainedAppends == 1);
    io.failDiscard = !beforeLeave;
    io.discardGate.release();
    if (beforeLeave) {
      tick.wait(wait);
    } else {
      fails(kj::mv(tick), wait, "discard failed");
      KJ_REQUIRE(!leaving.poll(wait) && io.worker.has_value() && log.activity().retainedAppends == 1);
      io.failDiscard = false;
      log.tick(2).wait(wait);
      KJ_REQUIRE(io.discardRequests == 2);
    }
    leaving.wait(wait);
    // The worker can run after the borrowed append wait was cancelled.
    if (io.worker) io.save(std::move(*io.worker));
    KJ_REQUIRE(io.durable.empty() && io.rows.empty() && !io.worker);
    refused(pending.wait(wait), PartnerReply::INVALID);
    io.flush.release();
    wait.poll();
    KJ_REQUIRE(io.hints.empty() && io.attempts.empty() && log.activity().retainedAppends == 0);
  }
}

void flushBeforeDiscard(kj::WaitScope& wait) {
  for (bool fail : {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.flush.hold = io.discardGate.hold = io.copyToWorker = true;
    auto write = Record{1}.send(log);
    auto leave = log.leavePermanently();
    KJ_REQUIRE(!leave.poll(wait) && io.closed && io.worker.has_value());
    io.status = PartnerNamespace::MARKED_DELETED;
    auto tick = log.tick(1);
    KJ_REQUIRE(!tick.poll(wait) && io.discardRequests == 1);
    io.flush.release();
    KJ_REQUIRE(!leave.poll(wait) && !write.poll(wait) && io.unsynced.empty());
    KJ_REQUIRE(io.worker.has_value() && io.rows.empty());
    io.failDiscard = fail;
    io.discardGate.release();
    if (fail) {
      fails(kj::mv(tick), wait, "discard failed");
      fails(kj::mv(leave), wait, "discard failed");
      fails(kj::mv(write), wait, "discard failed");
      KJ_REQUIRE(io.worker.has_value() && log.activity().liveStreams == 1);
      io.failDiscard = false;
      log.leavePermanently().wait(wait);
      KJ_REQUIRE(io.discardRequests == 2);
    } else {
      tick.wait(wait);
      leave.wait(wait);
      refused(write.wait(wait), PartnerReply::INVALID);
    }
    KJ_REQUIRE(!io.worker && io.rows.empty() && log.activity().liveStreams == 0);
  }
}

void fullBeforeDeletionTick(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.flush.hold = io.discardGate.hold = io.copyToWorker = true;
  auto write = Record{1}.send(log);
  auto leave = log.leavePermanently();
  KJ_REQUIRE(!leave.poll(wait) && io.worker.has_value() && io.closed);
  io.status = PartnerNamespace::MARKED_DELETED;
  io.full = true;
  io.flush.release();
  KJ_REQUIRE(!leave.poll(wait) && !write.poll(wait) && io.discardRequests == 1);
  KJ_REQUIRE(io.rows.empty() && io.worker.has_value() && log.activity().retainedAppends == 1);
  io.discardGate.release();
  leave.wait(wait);
  refused(write.wait(wait), PartnerReply::DISK_FULL);
  KJ_REQUIRE(!io.worker && io.rows.empty() && log.activity().retainedAppends == 0);
}

void unresolvedWorker(kj::WaitScope& wait) {
  for (bool deleted : {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.flush.hold = io.failFlush = true;
    io.copyToWorker = true;
    auto write = Record{1}.send(log);
    KJ_REQUIRE(!write.poll(wait));
    if (deleted) io.status = PartnerNamespace::MARKED_DELETED;
    io.uncertain = true;
    io.flush.release();
    fails(kj::mv(write), wait, "uncertain namespace");
    log.tick(1).wait(wait);
    io.uncertain = false;
    auto decision = std::exchange(io.status, PartnerNamespace::UNVERIFIED);
    log.tick(1).wait(wait);
    fails(log.leavePermanently(), wait, "unverified namespace");
    io.status = decision;
    KJ_REQUIRE(io.closed && io.rows.empty() && io.discardRequests == 0);
    KJ_REQUIRE(log.activity().retainedAppends == 1 && log.activity().liveStreams == 1);
    if (!deleted) {
      io.workerGate.hold = true;
      auto retry = log.tick(2);
      auto departure = log.leavePermanently();
      KJ_REQUIRE(!retry.poll(wait) && !departure.poll(wait) && io.settlements == 1);
      KJ_REQUIRE(log.activity().retainedAppends == 1 && io.worker.has_value());
      io.workerGate.release();
      retry.wait(wait);
      departure.wait(wait);
      KJ_REQUIRE(log.activity().retainedAppends == 0 && !io.discardRequests);
    }
    log.leavePermanently().wait(wait);
    KJ_REQUIRE(!io.worker && io.discardRequests == unsigned(deleted) && io.bucket.empty());
    KJ_REQUIRE(!log.activity().retainedAppends && !log.activity().liveStreams);
  }
}

void trimFailureAfterFlush(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.assemblyCount = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  Record seventh{7};
  seventh.proven = true;
  io.failEvidence = io.failSettlement = true;
  fails(seventh.send(log), wait, "failed to remember");
  KJ_REQUIRE(io.settlements == 0 && io.durable.size() == 1 && !log.activity().retainedAppends);
  KJ_REQUIRE(io.streams.front().uploadedThrough == 6 && io.streams.front().durable.through == 7);
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Database other{object, 0};
  confirmed(Record{1, other, old, tenantB.number}.send(log).wait(wait), 1, other);
  io.failEvidence = false;
  confirmed(seventh.send(log).wait(wait), 7);
  log.leavePermanently().wait(wait);
  KJ_REQUIRE(io.appends == 2 && io.bucket.size() == 2 && io.durable.empty() && !io.settlements);
}

void lostDiscardAfterFlush(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.assemblyCount = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  Record seventh{7};
  seventh.proven = true;
  io.evidence.hold = true;
  auto write = seventh.send(log);
  KJ_REQUIRE(!write.poll(wait) && io.durable.size() == 1 && io.unsynced.empty());
  io.status = PartnerNamespace::MARKED_DELETED;
  io.loseDiscardReply = true;
  fails(log.tick(1), wait, "lost discard reply");
  KJ_REQUIRE(io.rows.empty() && io.discardRequests == 1 && io.discards == 1);
  io.evidence.release();
  fails(kj::mv(write), wait, "unsettled deleted write");
  KJ_REQUIRE(!io.settlements && !log.activity().retainedAppends && !log.activity().retainedBytes);
  KJ_REQUIRE(log.activity().liveStreams == 1);
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Database other{object, 7};
  confirmed(Record{1, other, old, tenantB.number}.send(log, 2).wait(wait), 1, other);
  io.loseDiscardReply = false;
  log.tick(3).wait(wait);
  KJ_REQUIRE(io.discardRequests == 2 && io.discards == 1 && !log.activity().liveStreams);
  KJ_REQUIRE(io.durable.size() == 1 && io.bucket.empty());
}

void concurrentBarriers(kj::WaitScope& wait) {
  for (bool workerFails : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.assemblyCount = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    io.copyToWorker = io.failFlush = io.workerGate.hold = true;
    auto write = Record{1}.send(log);
    KJ_REQUIRE(!write.poll(wait) && io.settlements == 1 && io.worker.has_value());
    io.copyToWorker = io.failFlush = false;
    io.status = PartnerNamespace::MARKED_DELETED;
    io.discardGate.hold = io.failDiscard = true;
    auto cleanup = log.tick(1);
    KJ_REQUIRE(!cleanup.poll(wait) && io.discardRequests == 1);
    io.failSettlement = workerFails;
    io.workerGate.release();
    KJ_REQUIRE(!write.poll(wait) && io.worker.has_value() == workerFails);
    io.discardGate.release();
    fails(kj::mv(cleanup), wait, "discard failed");
    fails(kj::mv(write), wait, "discard failed");
    KJ_REQUIRE(log.activity().retainedAppends == unsigned(workerFails));
    KJ_REQUIRE(log.activity().liveStreams == 1);
    io.failDiscard = false;
    log.tick(2).wait(wait);
    KJ_REQUIRE(!io.worker && io.discardRequests == 2 && !log.activity().liveStreams);
    KJ_REQUIRE(!log.activity().retainedAppends && !log.activity().retainedBytes);
  }
}

void liveWorker(kj::WaitScope& wait) {
  for (bool erase : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.assemblyCount = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    io.copyToWorker = io.failFlush = io.workerGate.hold = true;
    auto write = Record{1}.send(log);
    KJ_REQUIRE(!write.poll(wait) && io.worker.has_value() && io.settlements == 1);
    io.copyToWorker = io.failFlush = false;
    auto object = onShard(tenantB.number);
    object.namespaceId = tenantB.namespaceId;
    Record other{1, {object, 7}, old, tenantB.number};
    refused(other.send(log).wait(wait), PartnerReply::FULL);
    KJ_REQUIRE(log.activity().retainedBytes == other.frames.size() && io.appends == 1);
    if (erase) {
      io.status = PartnerNamespace::MARKED_DELETED;
      log.tick(1).wait(wait);
      refused(write.wait(wait), PartnerReply::INVALID);
      KJ_REQUIRE(!io.worker && io.discardRequests == 1);
      confirmed(other.send(log).wait(wait), 1, other.database);
      io.workerGate.release();
      wait.poll();
      KJ_REQUIRE(!log.activity().retainedBytes && io.durable.size() == 1);
    } else {
      io.failSettlement = true;
      io.workerGate.release();
      fails(kj::mv(write), wait, "worker barrier failed");
      refused(other.send(log).wait(wait), PartnerReply::FULL);
      KJ_REQUIRE(io.worker.has_value() && log.activity().retainedAppends == 1);
      io.workerGate.hold = io.persistWorker = true;
      io.failSettlement = false;
      auto leaving = log.leavePermanently();
      KJ_REQUIRE(!leaving.poll(wait) && io.settlements == 2 && io.bucket.empty());
      io.workerGate.release();
      leaving.wait(wait);
      KJ_REQUIRE(!io.worker && io.bucket.size() == 1 && io.bucket.front().first.database == db);
      KJ_REQUIRE(io.durable.empty() && !log.activity().retainedAppends);
    }
  }
}

void reuseAfterBarrier(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.copyToWorker = io.failFlush = io.failSettlement = true;
  fails(Record{1}.send(log), wait, "worker barrier failed");
  io.copyToWorker = io.failFlush = io.failSettlement = false;
  io.workerGate.hold = true;
  { auto canceled = log.tick(1); }
  wait.poll();
  KJ_REQUIRE(io.settlements == 2 && io.worker.has_value());
  // Free capacity in the shared budget cannot authorize reuse of a
  // position whose previous worker has not been fenced yet.
  refused(Record{1}.send(log).wait(wait), PartnerReply::FULL);
  gap(Record{2}.send(log).wait(wait), 0);
  KJ_REQUIRE(io.appends == 1 && log.activity().retainedAppends == 1);
  io.workerGate.release();
  wait.poll();
  KJ_REQUIRE(!io.worker && !log.activity().retainedAppends);
  confirmed(Record{1}.send(log).wait(wait), 1);
  KJ_REQUIRE(io.appends == 2 && io.durable.size() == 1);
}

void pressureBeforeLookup(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Database other{object, 0};
  confirmed(Record{1, other, old, tenantB.number}.send(log, 10).wait(wait), 1, other);
  io.flush.hold = io.failFlush = io.copyToWorker = true;
  auto rejected = Record{1}.send(log, 11);
  KJ_REQUIRE(!rejected.poll(wait));
  io.uncertain = io.full = true;
  io.flush.release();
  fails(kj::mv(rejected), wait, "uncertain namespace");
  io.full = false;
  wait.poll();
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first.database == other);
  KJ_REQUIRE(io.worker.has_value() && log.activity().retainedAppends == 1);
  io.uncertain = false;
  log.tick(12).wait(wait);
  KJ_REQUIRE(!io.worker && io.settlements == 1 && !log.activity().retainedAppends);
}

void discardedBudget(kj::WaitScope& wait) {
  for (bool fail : {true, false}) {
    Fake io;
    PartnerLimits limits;
    limits.assemblyCount = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    io.flush.hold = io.discardGate.hold = io.copyToWorker = true;
    auto write = Record{1}.send(log);
    KJ_REQUIRE(!write.poll(wait) && io.worker.has_value());
    io.copyToWorker = false;
    io.status = PartnerNamespace::MARKED_DELETED;
    auto cleanup = log.tick(1);
    KJ_REQUIRE(!cleanup.poll(wait));
    io.flush.release();
    KJ_REQUIRE(!write.poll(wait) && io.unsynced.empty() && io.worker.has_value());
    auto object = onShard(tenantB.number);
    object.namespaceId = tenantB.namespaceId;
    Record b{1, {object, 7}, old, tenantB.number};
    KJ_REQUIRE(log.activity().retainedAppends == 1 && log.activity().retainedBytes == b.frames.size());
    refused(b.send(log).wait(wait), PartnerReply::FULL);
    io.failDiscard = fail;
    io.discardGate.release();
    if (fail) {
      fails(kj::mv(write), wait, "discard failed");
      fails(kj::mv(cleanup), wait, "discard failed");
      KJ_REQUIRE(io.worker.has_value() && log.activity().retainedBytes == b.frames.size());
      refused(b.send(log).wait(wait), PartnerReply::FULL);
      io.failDiscard = false;
      log.tick(2).wait(wait);
    } else {
      refused(write.wait(wait), PartnerReply::INVALID);
      cleanup.wait(wait);
    }
    KJ_REQUIRE(!io.worker && log.activity().retainedBytes == 0 && log.activity().retainedAppends == 0);
    confirmed(b.send(log).wait(wait), 1, b.database);
  }
}

void deletionBeforeHint(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.assemblyCount = 2;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  confirmed(Record{1}.send(log).wait(wait), 1);
  Record partial{1, facet};
  refused(partial.send(log, 89999, 0, 1).wait(wait), PartnerReply::PENDING);
  io.flush.hold = true;
  auto pending = Record{2}.send(log, 89999);
  KJ_REQUIRE(!pending.poll(wait) && log.activity().retainedAppends == 2);
  io.status = PartnerNamespace::MARKED_DELETED;
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.discards == 1 && io.durable.empty() && log.activity().retainedAppends == 0);
  KJ_REQUIRE(io.unsynced.empty());
  refused(partial.send(log, 90001, 1).wait(wait), PartnerReply::INVALID);
  io.flush.release();
  refused(pending.wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(log.activity().retainedAppends == 0 && io.rows.empty());
  KJ_REQUIRE(io.hints.empty() && io.attempts.empty() && io.trims == 0);

  Fake unknown;
  PartnerLog delayed("peer", unknown, 30000, unknown.limit, unknown);
  confirmed(Record{1}.send(delayed).wait(wait), 1);
  unknown.hint.hold = true;
  auto upload = delayed.tick(90000);
  KJ_REQUIRE(!upload.poll(wait) && unknown.hint.waiting.size() == 1);
  unknown.status = PartnerNamespace::UNVERIFIED;
  unknown.hint.release();
  fails(kj::mv(upload), wait, "unverified namespace");
  KJ_REQUIRE(unknown.discards == 0 && unknown.attempts.empty() && unknown.durable.size() == 1);
  unknown.status = PartnerNamespace::REGISTERED;
  delayed.tick(90001).wait(wait);
  KJ_REQUIRE(unknown.bucket.size() == 1 && unknown.durable.empty() && unknown.discards == 0);
}

void deletedRecovery(kj::WaitScope& wait) {
  Fake io;
  io.pageSizeLimit = 1;
  auto other = db;
  other.object = onShard(tenantB.number);
  other.object.namespaceId = tenantB.namespaceId;
  Record b{1, other, old, tenantB.number};
  {
    PartnerLog before("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(before).wait(wait), 1);
    before.tick(90000).wait(wait);  // Retain a roster entry without frames.
    confirmed(Record{1, facet}.send(before).wait(wait), 1, facet);
    confirmed(b.send(before).wait(wait), 1, other);
    // The proof survives a crash before covered frames are reclaimed.
    Record second{2, facet};
    second.proven = true;
    io.failEvidence = true;
    fails(second.send(before), wait, "failed to remember");
    io.failEvidence = false;
    KJ_REQUIRE(io.durable.size() == 3 && io.rows.size() == 3);
  }
  io.full = true;
  io.uncertain = true;
  {
    PartnerLog uncertain("peer", io, 30000, io.limit, io);
    fails(uncertain.tick(1), wait, "uncertain namespace");
    KJ_REQUIRE(io.discardRequests == 0);
    KJ_REQUIRE(io.discards == 0 && io.durable.size() == 2);
    KJ_REQUIRE(io.bucket.size() == 2 && io.bucket.back().first.database == other);
    KJ_REQUIRE(io.trims == 2);
    fails(Record{3, facet}.send(uncertain), wait, "uncertain namespace");
  }
  io.uncertain = false;
  io.status = PartnerNamespace::UNVERIFIED;  // A cache miss is not an exact negative read.
  {
    PartnerLog missing("peer", io, 30000, io.limit, io);
    fails(missing.tick(2), wait, "unverified namespace");
    KJ_REQUIRE(io.discardRequests == 0);
    KJ_REQUIRE(io.discards == 0 && io.durable.size() == 2 && io.rows.size() == 3);
    KJ_REQUIRE(io.trims == 2 && io.hints.size() == 2 && io.attempts.size() == 2);
  }
  io.status = PartnerNamespace::REMOVED;  // Both registration and mark have gone.
  io.failDiscard = true;
  {
    PartnerLog failed("peer", io, 30000, io.limit, io);
    fails(failed.tick(2), wait, "discard failed");
    KJ_REQUIRE(io.discards == 0 && io.durable.size() == 2 && io.rows.size() == 3);
  }
  io.failDiscard = false;
  {
    PartnerLog recovered("peer", io, 30000, io.limit, io);
    recovered.tick(3).wait(wait);
    KJ_REQUIRE(io.discards == 2 && io.rows.size() == 1 && io.durable.empty());
    KJ_REQUIRE(io.trims == 2 && io.attempts.size() == 2 && io.hints.size() == 2);
    KJ_REQUIRE(!io.lookup({db, shard.number, old, 0}) && !io.lookup({facet, shard.number, old, 0}));
    KJ_REQUIRE(io.lookup({other, tenantB.number, old, 0})->uploadedThrough == 1);
    refused(Record{2, other, old, tenantB.number}.send(recovered).wait(wait), PartnerReply::DISK_FULL);
    wait.poll();
    io.full = false;
    confirmed(Record{2, other, old, tenantB.number}.send(recovered).wait(wait), 2, other);
  }
  PartnerLog restarted("peer", io, 30000, io.limit, io);
  restarted.leavePermanently().wait(wait);
  KJ_REQUIRE(io.closed && io.bucket.size() == 3 && io.bucket.back().first.database == other);
  KJ_REQUIRE(io.discards == 2 && io.trims == 3 && io.rows.size() == 1 && io.durable.empty());

  Fake obsolete;
  {
    PartnerLog offline("peer", obsolete, 30000, obsolete.limit, obsolete);
    confirmed(Record{1}.send(offline).wait(wait), 1);
  }
  obsolete.status = PartnerNamespace::REMOVED;
  PartnerLog departing("peer", obsolete, 30000, obsolete.limit, obsolete);
  obsolete.failDiscard = true;
  fails(departing.leavePermanently(), wait, "discard failed");
  KJ_REQUIRE(obsolete.closed && obsolete.durable.size() == 1);
  obsolete.failDiscard = false;
  obsolete.loseDiscardReply = true;
  fails(departing.leavePermanently(), wait, "lost discard reply");
  KJ_REQUIRE(obsolete.discards == 1 && obsolete.rows.empty());
  PartnerLog retry("peer", obsolete, 30000, obsolete.limit, obsolete);
  retry.leavePermanently().wait(wait);
  KJ_REQUIRE(obsolete.discards == 1 && obsolete.trims == 0 && obsolete.rows.empty());
  KJ_REQUIRE(obsolete.attempts.empty() && obsolete.hints.empty());
}

void wrongShard(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  auto wrong = shard.number + 1;
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  Record misplaced{1, facet, old, wrong};
  misplaced.frames.back() = 'x';
  refused(misplaced.send(log).wait(wait), PartnerReply::INVALID);
  fails(log.uploaded({facet, wrong, old, 1}, 0), wait, "misplaced notice");
  KJ_REQUIRE(io.appends == 1 && io.durable.size() == 1);
  io.save({facet, wrong, old, 1, misplaced.pre, misplaced.post, {0, pageSize, misplaced.frames}});
  fails(log.tick(90000), wait, "misplaced record");
  KJ_REQUIRE(io.bucket.size() == 1 && io.attempts.size() == 1 && io.durable.size() == 1);
  KJ_REQUIRE(io.durable.begin()->second.shard == wrong);
}

void isolatedStreams(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Shard other{shard.namespaceId, shard.number + 1};
  Term laterTerm{100 + old};
  Record elsewhere{1, {onShard(other.number), 0}, old, other.number};
  auto reply = elsewhere.send(log).wait(wait);
  KJ_REQUIRE(reply.cumulative.has_value() && reply.cumulative->shard == other.number);
  confirmed(Record{1, db, laterTerm}.send(log).wait(wait), 1, db, laterTerm);
  log.uploaded({db, shard.number, old, 10}, 1).wait(wait);
  KJ_REQUIRE(io.durable.size() == 2);
  KJ_REQUIRE(log.finish(shard, old, successor, {}, 1).wait(wait).databases.empty());
  KJ_REQUIRE(io.bucket.empty());
  refused(Record{11}.send(log).wait(wait), PartnerReply::TERM_OVER);
  confirmed(Record{2, db, laterTerm}.send(log).wait(wait), 2, db, laterTerm);
  log.uploaded({elsewhere.database, other.number, old, 1}, 1).wait(wait);
  KJ_REQUIRE(io.durable.size() == 2);
  confirmed(Record{2, elsewhere.database, old, other.number}.send(log).wait(wait), 2, elsewhere.database);
  log.finish(other, old, successor, {}, 1).wait(wait);
  AlarmHint expected{other, elsewhere.database.object.objectId, old, 2, 0};
  KJ_REQUIRE(io.hints == std::vector<AlarmHint>{expected} && io.bucket.size() == 1);
}

void delayedTrim(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.flush.hold = true;
  auto pending = Record{1}.send(log);
  log.uploaded({db, shard.number, old, 1}, 1).wait(wait);
  io.flush.release();
  confirmed(pending.wait(wait), 1);
  KJ_REQUIRE(io.durable.empty() && io.attempts.empty());
  confirmed(Record{2}.send(log).wait(wait), 2);
  io.evidence.hold = true;
  auto self = log.tick(90001);
  KJ_REQUIRE(!self.poll(wait) && io.bucket.size() == 1);
  auto owner = log.uploaded({db, shard.number, old, 3}, 90002);
  KJ_REQUIRE(!owner.poll(wait));
  io.evidence.release();
  owner.wait(wait);
  self.wait(wait);
  KJ_REQUIRE(io.durable.empty() && io.streams.front().uploadedThrough == 3);
  KJ_REQUIRE(io.streams.front().notifiedThrough == 3);
  KJ_REQUIRE(log.finish(shard, old, successor, {}, 1).wait(wait).databases.empty());
}

void canceledNotice(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.evidence.hold = true;
  {
    auto lost = log.uploaded({db, shard.number, old, 4}, 1);
    KJ_REQUIRE(!lost.poll(wait));
  }
  io.evidence.release();
  wait.poll();
  confirmed(Record{5}.send(log).wait(wait), 5);
}

void retryAcrossPages(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  for (uint32_t i = 0; i < 4; ++i) {
    Database other{db.object, i};
    confirmed(Record{1, other}.send(log).wait(wait), 1, other);
  }
  io.failingDatabase = 0;
  fails(log.finish(shard, old, successor, {}, 2), wait, "create timed out");
  KJ_REQUIRE(io.durable.size() == 1 && io.bucket.size() == 3);
  io.failingDatabase.reset();
  auto answer = log.finish(shard, old, successor, {}, 2).wait(wait);
  KJ_REQUIRE(answer.databases.size() == 2 && !answer.next.empty());
  KJ_REQUIRE(io.durable.empty() && io.bucket.size() == 4);
}

void manyStreams(kj::WaitScope& wait) {
  Fake io;
  for (uint32_t i = 0; i < 9; ++i) {
    Database other{db.object, 20 + i};
    io.stream({other, shard.number, old, 0});
    io.save({other, shard.number, old, 1, 0, checksumBit | 1, {123, pageSize, frame(1, 1, 'x')}});
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  KJ_REQUIRE(io.recoveryPages == 0);
  auto page = log.finish(shard, old, successor, {}, 2).wait(wait);
  KJ_REQUIRE(io.recoveryPages == 5 && io.durable.empty() && io.bucket.size() == 9);
  KJ_REQUIRE(page.databases.size() == 2 && !page.next.empty());
  auto first = page.databases.front();
  log.uploaded({first, shard.number, old, 1}, 100).wait(wait);
  std::set<uint32_t> seen;
  for (;;) {
    KJ_REQUIRE(page.databases.size() <= 2);
    for (auto& database : page.databases) seen.insert(database.number);
    if (page.next.empty()) break;
    page = log.finish(shard, old, successor, page.next, 2).wait(wait);
  }
  KJ_REQUIRE(seen.size() == 9 && seen.contains(22) && seen.contains(28));
}

void largeChunks(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record large{1};
  large.frames.clear();
  constexpr uint32_t chunk = 4u << 20;
  while (large.frames.size() < chunk) large.frames += frame(1, 0, 'a');
  large.frames += frame(1, 1, 'x');
  refused(large.send(log, 0, 0, chunk + 1).wait(wait), PartnerReply::INVALID);
  large.sending.reset();
  refused(large.send(log, 0, 0, chunk).wait(wait), PartnerReply::PENDING);
  KJ_REQUIRE(io.appends == 0);
  confirmed(large.send(log, 0, chunk).wait(wait), 1);
  KJ_REQUIRE(io.durable.begin()->second.payload.frames == large.frames);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().second.size() < io.limit);
}

void coldPaths(kj::WaitScope& wait) {
  for (uint32_t count : {0u, 1000u}) {
    Fake io;
    for (uint32_t i = 0; i < count; ++i)
      io.stream({{db.object, i + 20}, shard.number, old, 5}).uploadedThrough = 5;
    io.stream({db, shard.number, old, 10}).uploadedThrough = 10;
    io.stream({facet, shard.number, old, 5}).uploadedThrough = 5;
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{11}.send(log).wait(wait), 11);
    log.uploaded({facet, shard.number, old, 5}, 0).wait(wait);
    KJ_REQUIRE(io.recoveryPages == 0 && io.lookups == 2 && io.replays <= 2);
    KJ_REQUIRE(io.streams.back().notifiedThrough == 5);
    io.lookupFails = true;
    auto failure = kj::runCatchingExceptions([&] { Record{6, facet}.send(log).wait(wait); });
    KJ_REQUIRE(failure != kj::none && io.appends == 1);
  }
}

void recordLimits(kj::WaitScope& wait) {
  Fake io;
  Record first{1};
  io.recordLimit = first.frames.size() + io.overhead - 1;
  PartnerLimits limits;
  limits.assemblyBytes = UINT64_MAX;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  refused(first.send(log).wait(wait), PartnerReply::INVALID);
  refused(first.send(log, 0, 0, 10).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 0 && io.lookups == 0);
  ++io.recordLimit;
  refused(first.send(log, 0, 10).wait(wait), PartnerReply::INVALID);
  // A high word must not alias the low 32 bits. Pick a multiple of
  // the frame stride so the declared total is otherwise well formed.
  uint64_t high = uint64_t(24 + pageSize) << 32;
  first.sending.reset();
  refused(first.send(log, 0, 0, 20, high + first.frames.size()).wait(wait), PartnerReply::INVALID);
  first.sending.reset();
  refused(first.send(log, 0, 0, 20, first.frames.size(), high).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 0);
  confirmed(first.send(log).wait(wait), 1);
  KJ_REQUIRE(io.appends == 1);

  // Even when policy accepts a large record the low word matching one
  // frame does not make that frame the whole transaction.
  io.recordLimit = UINT64_MAX;
  Record second{2};
  refused(second.send(log, 0, 0, UINT64_MAX, high + second.frames.size()).wait(wait),
      PartnerReply::PENDING);
  KJ_REQUIRE(io.appends == 1 && io.durable.size() == 1);
}

void expiredLease(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.flush.hold = true;
  auto first = Record{1}.send(log);
  auto retry = Record{1}.send(log);
  auto second = Record{1, facet}.send(log);
  KJ_REQUIRE(!first.poll(wait) && !retry.poll(wait) && !second.poll(wait));
  io.live = false;
  io.flush.release();
  refused(first.wait(wait), PartnerReply::LEASE_EXPIRED);
  refused(retry.wait(wait), PartnerReply::LEASE_EXPIRED);
  refused(second.wait(wait), PartnerReply::LEASE_EXPIRED);
  KJ_REQUIRE(io.durable.size() == 2);
  refused(Record{1}.send(log).wait(wait), PartnerReply::LEASE_EXPIRED);
  refused(Record{3}.send(log).wait(wait), PartnerReply::LEASE_EXPIRED);
  KJ_REQUIRE(io.appends == 2 && io.fences.empty());
}

void leaseDuringReplyCheck(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.flush.hold = true;
  auto pending = Record{1}.send(log);
  KJ_REQUIRE(!pending.poll(wait) && io.live);
  io.expireDuringNamespaceRead = true;
  io.flush.release();
  refused(pending.wait(wait), PartnerReply::LEASE_EXPIRED);
  KJ_REQUIRE(!io.live && io.durable.size() == 1);
}

void independentReplies(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.flush.hold = true;
  auto first = Record{1}.send(log);
  auto duplicate = Record{1}.send(log);
  auto second = Record{1, facet}.send(log);
  io.flush.release();
  KJ_REQUIRE(first.wait(wait).status == PartnerReply::FLUSHED);
  io.live = false;
  refused(duplicate.wait(wait), PartnerReply::LEASE_EXPIRED);
  refused(second.wait(wait), PartnerReply::LEASE_EXPIRED);
  KJ_REQUIRE(io.appends == 2 && io.durable.size() == 2);
}

void replayLease(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  io.expireDuringReplay = true;
  refused(Record{1}.send(log).wait(wait), PartnerReply::LEASE_EXPIRED);

  Fake trimmed;
  PartnerLog other("peer", trimmed, 30000, trimmed.limit, trimmed);
  other.uploaded({db, shard.number, old, 1}, 10).wait(wait);
  auto delayed = Record{1}.send(other);
  trimmed.live = false;
  refused(delayed.wait(wait), PartnerReply::LEASE_EXPIRED);
  KJ_REQUIRE(trimmed.appends == 0);
}

void admitInOrder(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    gap(Record{2}.send(log).wait(wait), 0);
    gap(Record{2}.send(log, 0, 0, 100).wait(wait), 0);
    KJ_REQUIRE(io.appends == 0 && io.streams.empty());
    io.flush.hold = true;
    auto first = Record{1}.send(log);
    KJ_REQUIRE(!first.poll(wait));
    gap(Record{2}.send(log).wait(wait), 0);
    KJ_REQUIRE(io.unsynced.size() == 1 && io.appends == 1);
    io.flush.release();
    confirmed(first.wait(wait), 1);
    refused(Record{2}.send(log, 0, 100).wait(wait), PartnerReply::INVALID);
    gap(Record{3}.send(log).wait(wait), 1);
    confirmed(Record{2}.send(log).wait(wait), 2);
    KJ_REQUIRE(io.appends == 2 && io.durable.size() == 2);
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  gap(Record{4}.send(log).wait(wait), 2);
  confirmed(Record{1}.send(log).wait(wait), 2);
  KJ_REQUIRE(io.appends == 2);
}

void provenPrefix(kj::WaitScope& wait) {
  Fake io;
  Record jump{7};
  jump.proven = true;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
    refused(jump.send(log, 2, 0, 50).wait(wait), PartnerReply::PENDING);
    KJ_REQUIRE(io.durable.size() == 1 && io.streams.front().uploadedThrough == 0);
    auto changed = jump;
    changed.proven = false;
    refused(changed.send(log, 2, 50).wait(wait), PartnerReply::INVALID);
    jump.sending.reset();
    refused(jump.send(log, 2, 0, 50).wait(wait), PartnerReply::PENDING);
    confirmed(jump.send(log, 2, 50).wait(wait), 7);
    KJ_REQUIRE(io.durable.size() == 1 && io.streams.front().uploadedThrough == 6);
    KJ_REQUIRE(io.durable.begin()->second.number == 7);
    confirmed(Record{4}.send(log).wait(wait), 7);
    KJ_REQUIRE(io.appends == 2);
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{8}.send(log).wait(wait), 8);
  confirmed(jump.send(log).wait(wait), 8);
  KJ_REQUIRE(io.appends == 3);
  io.imageRead.hold = true;
  auto pending = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!pending.poll(wait) && io.listed == 1 && io.attempts.empty());
  io.imageRead.release();
  auto answer = pending.wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{db} && io.bucket.size() == 1);
  auto& file = io.bucket.front().first.file;
  KJ_REQUIRE(file.start == 7 && file.end == 8 && file.term == old);
}

void firstRecordAfterRestart(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    for (auto& database : {db, facet}) {
      Record first{7, database};
      first.proven = true;
      confirmed(first.send(log).wait(wait), 7, database);
    }
  }

  PartnerLog log("peer", io, 30000, io.limit, io);
  for (auto& database : {db, facet}) {
    // A facet held at startup waits for one mark read (§6.1).
    if (database.number) {
      refused(Record{7, database}.send(log).wait(wait), PartnerReply::FULL);
      wait.poll();
    }
    confirmed(Record{7, database}.send(log).wait(wait), 7, database);
    auto pos = io.lookup({database, shard.number, old, 0});
    KJ_REQUIRE(pos.has_value() && pos->durable.through == 7 && pos->uploadedThrough == 6 && pos->notifiedThrough == 0);
  }
  KJ_REQUIRE(io.appends == 2);
  io.flush.hold = true;
  auto first = Record{8}.send(log);
  auto second = Record{8, facet}.send(log);
  KJ_REQUIRE(!first.poll(wait) && !second.poll(wait) && io.unsynced.size() == 2);
  io.live = false;
  io.flush.release();
  refused(first.wait(wait), PartnerReply::LEASE_EXPIRED);
  refused(second.wait(wait), PartnerReply::LEASE_EXPIRED);
  KJ_REQUIRE(io.durable.size() == 4);
}

void proofDurability(kj::WaitScope& wait) {
  Fake io;
  Record jump{9};
  jump.proven = true;
  {
    Fake crashed;
    {
      PartnerLog log("peer", crashed, 30000, crashed.limit, crashed);
      crashed.evidence.hold = true;
      auto reply = jump.send(log);
      wait.poll();
      KJ_REQUIRE(crashed.durable.size() == 1 && crashed.streams.front().uploadedThrough == 8);
    }
    crashed.evidence.release();
    PartnerLog recovered("peer", crashed, 30000, crashed.limit, crashed);
    confirmed(Record{10}.send(recovered).wait(wait), 10);
    KJ_REQUIRE(recovered.finish(shard, old, successor, {}, 1).wait(wait).databases.size() == 1);
    KJ_REQUIRE(crashed.bucket.front().first.file.start == 9);
  }
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.failFlush = true;
    fails(jump.send(log), wait, "failed flush");
    io.failFlush = false;
    gap(Record{10}.send(log).wait(wait), 0);
    KJ_REQUIRE(io.durable.empty() && io.streams.empty());
    io.flush.hold = true;
    auto late = Record{1}.send(log);
    auto advanced = jump.send(log);
    KJ_REQUIRE(!advanced.poll(wait) && !late.poll(wait));
    gap(Record{10}.send(log).wait(wait), 0);
    io.flush.waiting.at(1)->fulfill();
    confirmed(advanced.wait(wait), 9);
    KJ_REQUIRE(io.streams.front().uploadedThrough == 8 && io.streams.front().notifiedThrough == 0);
    io.flush.waiting.at(0)->fulfill();
    confirmed(late.wait(wait), 9);
    KJ_REQUIRE(io.durable.size() == 1 && io.durable.begin()->second.number == 9);
  }
  io.flush.hold = false;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{10}.send(log).wait(wait), 10);
  Record repeat{10};
  repeat.proven = true;
  confirmed(repeat.send(log).wait(wait), 10);
  KJ_REQUIRE(io.streams.front().uploadedThrough == 8 && io.durable.size() == 2);
  auto answer = log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{db} && io.bucket.size() == 1);
  KJ_REQUIRE(io.bucket.front().first.file.start == 9 && io.bucket.front().first.file.end == 10);
}

void hintsBeforeLogs(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.hints.empty() && io.attempts.size() == 1);
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(Record{2}.send(log).wait(wait), 2);
  io.failHint = true;
  fails(log.tick(90000), wait, "hint failed");
  KJ_REQUIRE(io.durable.size() == 2 && io.attempts.size() == 1);
  io.failHint = false;
  io.hint.hold = true;
  auto finish = log.finish(shard, old, successor, {}, 10);
  KJ_REQUIRE(!finish.poll(wait) && io.attempts.size() == 1 && io.hints.empty());
  io.hint.release();
  KJ_REQUIRE(finish.wait(wait).databases.size() == 2);
  KJ_REQUIRE(io.attempts.size() == 2 && io.hints.size() == 1);
}

// Deliver each of two appends, one group flush, close, power loss, the
// owner's notice for commit 1 and a timer in every order. Keep creates
// pending until the owner can win, including across a lost reply.
void schedules(kj::WaitScope& wait) {
  std::array order{'1', '2', 'C', 'F', 'N', 'R', 'U'};
  unsigned count = 0;
  do {
    Fake io;
    io.flush.hold = io.create.hold = true;
    auto log = std::make_unique<PartnerLog>("peer", io, 30000, io.limit, io);
    std::optional<kj::Promise<PartnerPage>> closing;
    std::optional<kj::Promise<void>> uploading;
    std::set<uint64_t> unsynced, synced;
    bool stopped = false, noticed = false;

    auto settle = [&] {
      wait.poll();
      auto last = uint64_t(noticed || synced.contains(1));
      if (last && synced.contains(2)) ++last;
      if (closing && closing->poll(wait)) {
        KJ_REQUIRE(io.fenced(shard, old) && unsynced.empty());
        for (auto n : synced) KJ_REQUIRE(noticed && n == 1);
      }
      for (auto n : synced) {
        if (noticed && n == 1) continue;
        KJ_REQUIRE(std::any_of(io.durable.begin(), io.durable.end(), [&](auto& message) {
          return message.second.number == n;
        }));
      }
      return last;
    };
    for (char action : order) {
      switch (action) {
        case '1':
        case '2': {
          uint64_t n = action - '0';
          auto append = Record{n}.send(*log);
          if (stopped) {
            refused(append.wait(wait), PartnerReply::TERM_OVER);
          } else if (noticed && n == 1) {
            confirmed(append.wait(wait), settle());
          } else if (n == 2 && !noticed && !synced.contains(1)) {
            gap(append.wait(wait), 0);
          } else if (io.flush.hold) {
            unsynced.insert(n);
            KJ_REQUIRE(!append.poll(wait));
          } else {
            synced.insert(n);
            auto reply = append.wait(wait);
            auto last = settle();
            confirmed(reply, last);
          }
          break;
        }
        case 'F':
          io.flush.release();
          synced.merge(unsynced);
          break;
        case 'C':
          stopped = true;
          closing.emplace(log->finish(shard, old, successor, {}, 20));
          refused(Record{3}.send(*log).wait(wait), PartnerReply::TERM_OVER);
          break;
        case 'N':
          noticed = true;
          log->uploaded({db, shard.number, old, 1}, 100).wait(wait);
          break;
        case 'R':
          closing.reset();
          uploading.reset();
          log.reset();
          KJ_REQUIRE(io.unsynced.empty());
          unsynced.clear();
          stopped = io.fenced(shard, old);
          log = std::make_unique<PartnerLog>("peer", io, 30000, io.limit, io);
          break;
        case 'U':
          uploading.emplace(log->tick(90100));
          break;
      }
      settle();
    }
    auto answer = log->finish(shard, old, successor, {}, 20);
    refused(Record{3}.send(*log).wait(wait), PartnerReply::TERM_OVER);
    settle();
    if (!io.create.waiting.empty() && io.create.waiting.back()->isWaiting()) {
      auto key = io.attempts.back();
      io.bucket.emplace_back(key, "owner");
    }
    io.create.release();
    auto done = answer.wait(wait);
    KJ_REQUIRE(io.fenced(shard, old));
    KJ_REQUIRE(done.databases.empty() == !synced.contains(2));
    if (!io.bucket.empty()) { KJ_REQUIRE(io.bucket.front().second == "owner"); }
    for (auto n : synced) {
      if (n == 1 && noticed) continue;
      KJ_REQUIRE(std::any_of(io.bucket.begin(), io.bucket.end(), [&](auto& entry) {
        auto& key = entry.first;
        return key.database == db && key.file.term == old && key.file.start <= n && key.file.end >= n;
      }));
    }
    PartnerLog reopened("peer", io, 30000, io.limit, io);
    refused(Record{3}.send(reopened).wait(wait), PartnerReply::TERM_OVER);
    KJ_REQUIRE(reopened.finish(shard, old, successor, {}, 20).wait(wait).databases == done.databases);
    ++count;
  } while (std::next_permutation(order.begin(), order.end()));
  KJ_REQUIRE(count == 5040);
}

// Start with proof through 1 but no local page size. Split 2 and 3.
// Delete during the first mark read, during verification, or after 2
// reached the bucket but before its reply. Restart once at every reachable
// wait, including both sides of settlement persistence, for each scan.
void facetSchedules(kj::WaitScope& wait) {
  enum Step { MARK, VERIFY, CREATED, NEXT_MARK, CLOSED, SETTLED };
  for (bool scoped : {false, true}) {
    for (auto deletion : {MARK, VERIFY, CREATED}) {
      for (auto restart : {MARK, VERIFY, CREATED, NEXT_MARK, CLOSED, SETTLED}) {
        if ((restart == CREATED || restart == NEXT_MARK) && deletion != CREATED) continue;
        KJ_CONTEXT(scoped, int(deletion), int(restart));
        Fake io;
        io.limit = 620;
        io.files = {{"1-1", {1, 1, checksumBit | 1, pageSize}}};
        auto open = [&] { return std::make_unique<PartnerLog>("peer", io, 30000, io.limit, io); };
        auto log = open();
        Record first{2, facet};
        first.proven = true;
        confirmed(first.send(*log).wait(wait), 2, facet);
        confirmed(Record{3, facet}.send(*log).wait(wait), 3, facet);
        std::optional<kj::Promise<void>> scan;
        const std::array gates{&io.markGate, &io.verifyGate, &io.createReply,
            &io.markGate, &io.discardGate, &io.settleReply};
        auto start = [&] {
          io.holdMark = io.markReads + 1;
          for (auto gate : gates) gate->hold = true;
          if (scoped) {
            scan.emplace(log->finish(shard, old, successor, {}, 1).then([](PartnerPage page) {
              KJ_REQUIRE(page.databases == std::vector<Database>{facet} && page.next.empty());
            }));
          } else {
            scan.emplace(log->tick(90000));
          }
        };
        start();
        bool restarted = false;
        for (size_t step = MARK; step < gates.size();) {
          auto gate = gates[step];
          KJ_REQUIRE(!scan->poll(wait) && gate->waiting.size() == 1, step);
          auto& row = io.streams.front();
          bool created = deletion == CREATED && step >= CREATED;
          KJ_REQUIRE(io.bucket.size() == unsigned(created) && io.attempts.size() == io.bucket.size());
          KJ_REQUIRE(row.uploadedThrough == (created && step > CREATED ? 2 : 1));
          KJ_REQUIRE(io.durable.contains({0, 2}) == (step < SETTLED && row.uploadedThrough < 2));
          KJ_REQUIRE(io.durable.contains({0, 3}) == (step < SETTLED));
          KJ_REQUIRE(row.closedThrough.value_or(0) == (step >= CLOSED ? 3 : 0));
          KJ_REQUIRE(row.settledThrough.value_or(0) == (step == SETTLED ? 3 : 0));
          if (step == deletion) io.deletedFacets.insert(Fake::markOf(facet));
          if (step == restart && !restarted) {
            scan.reset();
            log.reset();
            for (auto pending : gates) pending->release();
            log = open();
            restarted = true;
            if (step >= deletion) break;
            // Crash before deletion. Replay the interrupted reads.
            start();
            step = MARK;
          } else {
            if (step == CREATED) {
              // Hold the read before 3 with 2 trimmed but no closure.
              io.holdMark = io.markReads + 1;
              io.markGate.hold = true;
            }
            gate->release();
            step = step == VERIFY && deletion != CREATED ? CLOSED : step + 1;
          }
        }
        if (scan) scan->wait(wait);
        auto page = log->finish(shard, old, successor, {}, 1).wait(wait);
        KJ_REQUIRE(restarted && page.databases == std::vector<Database>{facet} && page.next.empty());
        KJ_REQUIRE(io.settles == 1 && io.streams.front().settledThrough == 3 && io.durable.empty());
        KJ_REQUIRE(io.attempts.size() == unsigned(deletion == CREATED) && io.bucket.size() == io.attempts.size());
        if (!io.bucket.empty()) {
          auto& key = io.bucket.front().first;
          KJ_REQUIRE(key.database == facet && key.file.start == 2 && key.file.end == 2);
        }
      }
    }
  }
}

// A holds the finish slot. The first scan of a closed term orders B
// before C. The other scan lists C first. With finish first both queue
// before recovery lends B a slot. With recovery first vary when finish
// joins (F). Split A and B so each final PUT returns a slot (A/B)
// independently of the first trim reaching disk (P/Q) and replying (a/b).
unsigned runScanSchedules(kj::WaitScope& wait, bool earlyC) {
  unsigned count = 0;
  for (bool scopedFirst : {false, true}) {
    std::string order = scopedFirst ? "ABPQab" : "ABFPQab";
    do {
      if (order.find('P') > order.find('a') || order.find('Q') > order.find('b')) continue;
      // C takes A's slot before B returns iff A and the scoped scan
      // both precede B. Run those orders again with C finishing early.
      if (earlyC && (order.find('A') > order.find('B') ||
          (!scopedFirst && order.find('F') > order.find('B')))) continue;
      KJ_CONTEXT(scopedFirst, earlyC, order.c_str());
      Fake io;
      io.limit = 620;
      io.pageSizeLimit = 3;
      PartnerLimits limits;
      limits.recoveryUploads = limits.finishUploads = 1;
      PartnerLog log("peer", io, 30000, io.limit, io, limits);
      auto b = otherTenant(1), c = otherTenant(2);
      for (uint64_t n = 1; n <= 2; ++n) confirmed(Record{n}.send(log).wait(wait), n);
      for (uint64_t n = 1; n <= 2; ++n)
        confirmed(Record{n, b, old, tenantB.number}.send(log).wait(wait), n, b);
      confirmed(Record{1, c, old, tenantB.number}.send(log).wait(wait), 1, c);
      io.fences.emplace_back(tenantB, old);
      (scopedFirst ? io.backgroundOrder : io.scopedOrder) = {0, 2, 1};
      io.create.hold = io.evidence.hold = true;
      auto busy = log.finish(shard, old, successor, {}, 1);
      KJ_REQUIRE(!busy.poll(wait) && io.attempts.size() == 1);
      io.create.waiting.front()->fulfill();
      KJ_REQUIRE(!busy.poll(wait) && io.attempts.size() == 2 && io.evidence.waiting.size() == 1);
      std::optional<kj::Promise<PartnerPage>> finish;
      if (scopedFirst) {
        finish.emplace(log.finish(tenantB, old, successor, {}, 2));
        KJ_REQUIRE(!finish->poll(wait) && log.activity().queuedUploads == 2);
      }
      auto scan = log.tick(1);
      KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == 3 && io.attempts.back().database == b);
      io.create.waiting.at(2)->fulfill();
      KJ_REQUIRE(!scan.poll(wait) && io.attempts.size() == 4 && io.evidence.waiting.size() == 2);
      KJ_REQUIRE(io.durable.size() == 5 && io.bucket.size() == 2);
      for (size_t i = 0; i < 4; ++i) {
        auto& key = io.attempts[i];
        auto n = i % 2 + 1;
        KJ_REQUIRE(key.database == (i < 2 ? db : b) && key.file.start == n && key.file.end == n);
      }
      io.evidence.hold = false;  // Only the two first trims are gated.
      std::array<bool, 2> returned{}, persisted{}, replied{};
      std::array<size_t, 2> reply{};
      bool completedC = false;
      for (char event : order) {
        KJ_CONTEXT(event);
        if (event == 'F') {
          finish.emplace(log.finish(tenantB, old, successor, {}, 2));
        } else if (event == 'A' || event == 'B') {
          auto i = event - 'A';
          returned[i] = true;
          io.create.waiting.at(2 * i + 1)->fulfill();
        } else if (event == 'P' || event == 'Q') {
          auto i = event - 'P';
          persisted[i] = true;
          reply[i] = io.trimReply.waiting.size();
          io.trimReply.hold = true;
          io.evidence.waiting.at(i)->fulfill();
        } else {
          auto i = event - 'a';
          replied[i] = true;
          io.trimReply.waiting.at(reply[i])->fulfill();
        }
        wait.poll();
        io.trimReply.hold = false;
        // C can take recovery immediately, or the finish slot once
        // the scoped scan has joined. Neither trim can delay it.
        bool started = returned[1] || (finish && returned[0]);
        KJ_REQUIRE(io.attempts.size() == 4 + unsigned(started));
        if (started) {
          auto& key = io.attempts.back();
          KJ_REQUIRE(key.database == c && key.file.start == 1 && key.file.end == 1);
        }
        KJ_REQUIRE(log.activity().queuedUploads == 1 + unsigned(scopedFirst));
        KJ_REQUIRE(log.activity().slotHandoffs == unsigned(scopedFirst) + unsigned(started));
        if (earlyC && started && !returned[1] && !completedC) {
          io.create.waiting.at(4)->fulfill();
          wait.poll();
          completedC = true;
        }
        KJ_REQUIRE(io.durable.contains({2, 1}) == !completedC);
        if (finish && (!completedC || !returned[1] || !replied[1])) {
          KJ_REQUIRE(!finish->poll(wait));
        }
        for (size_t i = 0; i < 2; ++i) {
          // Trim 2 needs both PUT 2 and the reply to trim 1.
          auto through = unsigned(persisted[i]) + unsigned(replied[i] && returned[i]);
          KJ_REQUIRE(io.streams.at(i).uploadedThrough == through, i);
          for (uint64_t n = 1; n <= 2; ++n)
            KJ_REQUIRE(io.durable.contains({i, n}) == (n > through), i, n);
        }
      }
      KJ_REQUIRE(completedC == earlyC);
      io.create.release();
      auto page = finish->wait(wait);
      scan.wait(wait);
      busy.wait(wait);
      KJ_REQUIRE(page.databases == (std::vector<Database>{b, c}) && page.next.empty());
      KJ_REQUIRE(io.attempts.size() == 5 && io.bucket.size() == 5 && io.durable.empty());
      ++count;
    } while (std::next_permutation(order.begin(), order.end()));
  }
  return count;
}

void scanSchedules(kj::WaitScope& wait) {
  KJ_REQUIRE(runScanSchedules(wait, false) == 1440);
  KJ_REQUIRE(runScanSchedules(wait, true) == 510);
}

// A split publication has reached the bucket but only its first trim
// has reached disk. Recovery must still be able to replay the second WAL.
void restartDuringSecondTrim(kj::WaitScope& wait) {
  Fake io;
  io.limit = 620;
  Record second{2};
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
    confirmed(second.send(log).wait(wait), 2);
    io.create.hold = true;
    auto answer = log.finish(shard, old, successor, {}, 1);
    KJ_REQUIRE(!answer.poll(wait) && io.create.waiting.size() == 1);
    io.create.waiting.front()->fulfill();
    KJ_REQUIRE(!answer.poll(wait) && io.trims == 1 && io.create.waiting.size() == 2);
    io.evidence.hold = true;
    io.create.release();
    KJ_REQUIRE(!answer.poll(wait) && io.bucket.size() == 2 && io.evidence.waiting.size() == 1);
    KJ_REQUIRE(io.durable.contains({0, 2}) && io.streams.front().uploadedThrough == 1);
  }
  io.evidence.release();
  PartnerLog restarted("peer", io, 30000, io.limit, io);
  auto page = io.recover({}, {}, 1);
  KJ_REQUIRE(page.positions.size() == 1 && page.positions.front().uploadedThrough == 1);
  KJ_REQUIRE(io.readCommit({db, shard.number, old, 2}).payload.frames == second.frames);
  auto answer = restarted.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{db} && io.bucket.size() == 2);
  KJ_REQUIRE(io.durable.empty() && io.streams.front().uploadedThrough == 2);
}

// The trim has removed the frames, but its reply never reaches the publisher.
// The first finish after restart must still report this self-upload (§6.3).
void restartAfterLostTrimReply(kj::WaitScope& wait) {
  Fake io;
  Record first{1};
  const FileKey key{db, {File::SMALL_LOG, 1, 1, old}};
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(first.send(log).wait(wait), 1);
    io.trimReply.hold = true;
    auto finish = log.finish(shard, old, successor, {}, 1);
    // Drive the trim without requiring finish to wait for local bookkeeping.
    (void)finish.poll(wait);
    KJ_REQUIRE(io.trimReply.waiting.size() == 1 && io.trimReply.waiting.front()->isWaiting());
    KJ_REQUIRE(io.fenced(shard, old) && io.trims == 1 && io.durable.empty());
    KJ_REQUIRE(io.bucket.size() == 1 && io.bucket.front().first == key && io.attempts.size() == 1);
  }
  KJ_REQUIRE(!io.trimReply.waiting.front()->isWaiting());
  io.trimReply = {};

  PartnerLog restarted("peer", io, 30000, io.limit, io);
  auto row = io.lookup({db, shard.number, old, 1});
  KJ_REQUIRE(row.has_value() && row->durable.through == 1 && row->uploadedThrough == 1 &&
      row->uploadedChecksum == first.post && row->uploadedPageSize == pageSize &&
      !row->notifiedThrough && !row->firstRetained && !row->lastRetained);
  auto page = restarted.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(page.nodeId == "peer" && page.shard == shard && page.term == old &&
      page.databases == std::vector<Database>{db} && page.next.empty());
  KJ_REQUIRE(io.attempts.size() == 1, "repeated PUT after durable trim");
}

// Frames of one commit with pages of any size. The last frame commits.
std::string pagesOf(uint32_t size, std::initializer_list<uint32_t> numbers, uint32_t count) {
  std::string bytes;
  for (auto n : numbers) {
    put32(bytes, n);
    put32(bytes, n == *std::prev(numbers.end()) ? count : 0);
    bytes.append(16, 's');
    bytes.append(size, char('a' + n));
  }
  return bytes;
}

// Durable §§4.1, 6.1: a permanently deleted facet settles instead of
// publishing. The root database keeps the namespace check alone.
void deletedFacet(kj::WaitScope& wait, bool silence, bool failRead) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1}.send(log).wait(wait), 1);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  confirmed(Record{2, facet}.send(log).wait(wait), 2, facet);
  io.deletedFacets.insert(Fake::markOf(facet));
  io.failMarkRead = failRead;
  if (failRead) {
    if (silence) fails(log.tick(90000), wait, "facet mark read failed");
    else fails(log.finish(shard, old, successor, {}, 4), wait, "facet mark read failed");
    // Neither published nor settled.
    KJ_REQUIRE(io.markReads == 1 && io.settleRequests == 0);
    KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == db);
    KJ_REQUIRE(io.durable.size() == 2 && io.rows.size() == 2);
    io.failMarkRead = false;
  }
  if (silence) {
    log.tick(90000).wait(wait);
  } else {
    // The facet stays in the answer, which reads its mark again.
    auto answer = log.finish(shard, old, successor, {}, 4).wait(wait);
    KJ_REQUIRE(answer.databases == (std::vector<Database>{db, facet}) && answer.next.empty());
  }
  KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == db);
  KJ_REQUIRE(io.markReads == unsigned(failRead) + (silence ? 1 : 2));
  KJ_REQUIRE(io.settles == 1 && io.discardRequests == 0 && io.durable.empty() && io.rows.size() == 2);
  KJ_REQUIRE(io.streams.at(1).settledThrough == 2 && io.streams.at(1).durable.through == 2);
  auto activity = log.activity();
  KJ_REQUIRE(activity.liveStreams == 0 && activity.retainedAppends == 0 && activity.retainedBytes == 0);
}
void deletedFacetOnFinish(kj::WaitScope& wait) { deletedFacet(wait, false, false); }
void deletedFacetOnSilence(kj::WaitScope& wait) { deletedFacet(wait, true, false); }
void deletedFacetReadFails(kj::WaitScope& wait) {
  deletedFacet(wait, false, true);
  deletedFacet(wait, true, true);
}

// Durable §§4.1, 6.1: the settlement keeps the admission bound and the
// facet's place in the answer. After a lost reply and after a restart the
// stream stays closed, and every answer reads the mark again first.
void settledFacetAcrossRestart(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    for (uint64_t n = 1; n <= 5; ++n) confirmed(Record{n, facet}.send(log).wait(wait), n, facet);
    io.deletedFacets.insert(Fake::markOf(facet));
    io.loseDiscardReply = true;
    fails(log.tick(90000), wait, "lost settlement reply");
    io.loseDiscardReply = false;
    auto& row = io.streams.front();
    KJ_REQUIRE(row.settledThrough == 5 && row.durable.through == 5 && io.durable.empty());
    refused(Record{5, facet}.send(log).wait(wait), PartnerReply::INVALID);
    refused(Record{6, facet}.send(log).wait(wait), PartnerReply::INVALID);
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  refused(Record{5, facet}.send(log).wait(wait), PartnerReply::INVALID);
  refused(Record{6, facet}.send(log).wait(wait), PartnerReply::INVALID);
  io.failMarkRead = true;
  fails(log.finish(shard, old, successor, {}, 4), wait, "facet mark read failed");
  io.failMarkRead = false;
  auto answer = log.finish(shard, old, successor, {}, 4).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{facet} && answer.next.empty());
  KJ_REQUIRE(io.attempts.empty() && io.appends == 5 && io.settleRequests == 1);
  KJ_REQUIRE(io.streams.front().settledThrough == 5 && io.streams.front().durable.through == 5);
}

// Durable §6.1: once the mark is found the stream is closed. Neither a
// repeat nor the next record is acknowledged while settlement waits, and a
// write flushed meanwhile gets no acknowledgement either.
void closedDuringSettlement(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  io.flush.hold = true;
  auto flushing = Record{2, facet}.send(log);
  KJ_REQUIRE(!flushing.poll(wait) && io.unsynced.size() == 1);
  io.deletedFacets.insert(Fake::markOf(facet));
  io.discardGate.hold = true;
  auto silence = log.tick(90000);
  KJ_REQUIRE(!silence.poll(wait) && io.settleRequests == 1 && io.attempts.empty());
  refused(Record{1, facet}.send(log).wait(wait), PartnerReply::INVALID);
  refused(Record{3, facet}.send(log).wait(wait), PartnerReply::INVALID);
  io.flush.release();
  KJ_REQUIRE(!flushing.poll(wait) && io.durable.size() == 2);
  io.discardGate.release();
  silence.wait(wait);
  refused(flushing.wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.streams.front().settledThrough == 2 && io.durable.empty() && io.attempts.empty());
  refused(Record{2, facet}.send(log).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(log.activity().retainedAppends == 0 && log.activity().liveStreams == 0);
}

// Durable §2.1: the mark read right before the create decides. A negative
// read before a slow predecessor read authorizes nothing, even when the
// deletion was found under a later term in between.
void markAfterVerification(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record late{2, facet};
  late.proven = true;
  confirmed(late.send(log).wait(wait), 2, facet);
  io.imageRead.hold = true;
  auto silence = log.tick(90000);
  KJ_REQUIRE(!silence.poll(wait) && io.markReads == 1 && io.listed == 1);
  // A partner change opens the next term at 3 with proof. The facet is
  // deleted and this partner settles it there first.
  const Term next{4};
  Record opened{3, facet, next};
  opened.proven = true;
  confirmed(opened.send(log).wait(wait), 3, facet, next);
  io.deletedFacets.insert(Fake::markOf(facet));
  auto answer = log.finish(shard, next, successor, {}, 4).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{facet} && io.settles == 1);
  io.imageRead.release();
  silence.wait(wait);
  KJ_REQUIRE(io.verified == 1 && io.attempts.empty() && io.bucket.empty() && io.settles == 2);
}

// Decision 114: each finish page reads the mark of every facet it names,
// on the first page and on a continuation, even after the facet's records
// were published and trimmed before a restart.
void facetMarkOnEveryPage(kj::WaitScope& wait) {
  for (bool facetFirst : {true, false}) {
    Fake io;
    {
      PartnerLog log("peer", io, 30000, io.limit, io);
      if (facetFirst) confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
      confirmed(Record{1}.send(log).wait(wait), 1);
      if (!facetFirst) confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
      log.tick(90000).wait(wait);
      KJ_REQUIRE(io.bucket.size() == 2 && io.durable.empty() && io.markReads == 1);
    }
    PartnerLog log("peer", io, 30000, io.limit, io);
    io.failMarkRead = true;
    std::string cursor;
    if (!facetFirst) {
      auto page = log.finish(shard, old, successor, {}, 1).wait(wait);
      KJ_REQUIRE(page.databases == std::vector<Database>{db} && !page.next.empty());
      cursor = page.next;
    }
    fails(log.finish(shard, old, successor, cursor, 1), wait, "facet mark read failed");
    io.failMarkRead = false;
    auto page = log.finish(shard, old, successor, cursor, 1).wait(wait);
    KJ_REQUIRE(page.databases == std::vector<Database>{facet});
    KJ_REQUIRE(io.markReads == 3 && io.settleRequests == 0 && io.bucket.size() == 2);
  }
}

// Durable §§3, 6.3: after a restart with proof through 1 and no size there,
// only a verified bucket image at 1 lets record 2 go up. The log reads only
// names that two successive complete listings agree on, page breaks aside.
void predecessorListings(kj::WaitScope& wait) {
  Fake io;
  Record next{2};
  next.proven = true;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(next.send(log).wait(wait), 2);
  }
  KJ_REQUIRE(io.streams.front().uploadedThrough == 1 && !io.streams.front().uploadedPageSize);
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.failImageRead = true;
  fails(log.tick(90000), wait, "bucket read failed");
  fails(log.finish(shard, old, successor, {}, 1), wait, "bucket read failed");
  io.failImageRead = false;
  io.files["1-1"].checksum = next.pre ^ 1;
  fails(log.finish(shard, old, successor, {}, 1), wait, "broken partner chain");
  KJ_REQUIRE(io.calls == "LLLLV" && io.attempts.empty());
  io.files["1-1"].checksum = next.pre;

  // Listings A, B, A, A: verification starts only after the fourth. With
  // no eligible image among the agreed names nothing goes up.
  using Listing = std::vector<std::vector<std::string>>;
  Listing none{{}}, one{{"1-1"}};
  io.listings = {none, one, Listing{{}, {}}, none};
  io.calls.clear();
  fails(log.finish(shard, old, successor, {}, 1), wait, "unverified partner layout");
  KJ_REQUIRE(io.calls == "LLLLV" && io.listings.empty() && io.attempts.empty());

  Listing a{{"1-1", "2-2"}}, b{{"1-1", "2-2", "3-3"}};
  io.listings = {a, b, Listing{{"1-1"}, {"2-2"}}, Listing{{"1-1", "2-2"}, {}}};
  io.calls.clear();
  io.create.hold = true;
  auto pending = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!pending.poll(wait) && io.calls == "LLLLV" && io.listings.empty());
  KJ_REQUIRE(io.secondScan, "lost second listing");
  KJ_REQUIRE(io.attempts.size() == 1);
  io.create.release();
  auto answer = pending.wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{db} && io.bucket.size() == 1);
  KJ_REQUIRE(io.bucket.front().first.file.start == 2 && io.bucket.front().first.file.end == 2);
}

// Durable §6.3: the owner published a snapshot through 2 in the same term,
// lost the notice and pruned every file ending at 1. That proof settles
// record 2 without a PUT, also when the snapshot reaches past the records
// held here. A different checksum at 2 is no proof. Coverage stops at the
// last record held here (§§4.1, 11), so a delayed notice through 2 still
// takes the database out of the answer.
void publishedPastPredecessor(kj::WaitScope& wait) {
  for (uint64_t end : {2, 5}) {
    for (bool mismatch : {false, true}) {
      Fake io;
      Record next{2};
      next.proven = true;
      {
        PartnerLog log("peer", io, 30000, io.limit, io);
        confirmed(next.send(log).wait(wait), 2);
      }
      for (uint64_t n = 1; n <= end; ++n) io.files.erase(std::to_string(n) + "-" + std::to_string(n));
      io.files["snapshot"] = {1, end, (checksumBit | end) ^ uint64_t(mismatch), pageSize, old, File::SNAPSHOT};
      PartnerLog log("peer", io, 30000, io.limit, io);
      if (mismatch && end == 2) {
        fails(log.finish(shard, old, successor, {}, 1), wait, "broken partner chain");
        KJ_REQUIRE(io.attempts.empty() && io.durable.size() == 1);
        continue;
      }
      auto answer = log.finish(shard, old, successor, {}, 1).wait(wait);
      KJ_REQUIRE(answer.databases == std::vector<Database>{db});
      KJ_REQUIRE(io.attempts.empty() && io.hints.empty() && io.durable.empty());
      auto& row = io.streams.front();
      KJ_REQUIRE(row.uploadedThrough == 2 && row.notifiedThrough == 0);
      log.uploaded({db, shard.number, old, 2}, 5).wait(wait);
      answer = log.finish(shard, old, successor, {}, 1).wait(wait);
      KJ_REQUIRE(answer.databases.empty() && answer.next.empty() && io.attempts.empty());
    }
  }
}

// Durable §§2.1, 3: marks and images belong to one exact database. Two
// objects share facet number 12 with different images at 1. Only one is
// deleted.
void sameFacetNumber(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Database kept{onShard(shard.number, 'c'), facet.number};
  Record gone{2, facet}, other{2, kept};
  gone.proven = other.proven = true;
  other.pre = checksumBit | 99;
  io.objectFiles[Fake::markOf(kept)] = {{"1-1", {1, 1, other.pre, pageSize}}};
  confirmed(gone.send(log).wait(wait), 2, facet);
  confirmed(other.send(log).wait(wait), 2, kept);
  io.deletedFacets.insert(Fake::markOf(facet));
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == kept);
  KJ_REQUIRE(io.settles == 1 && io.verified == 1 && io.markReads == 3);
  KJ_REQUIRE(io.streams.size() == 2 && !io.streams.at(1).settledThrough);
}

// Commit 2 brings both 8 KiB pages and a matching checksum. Neither proves
// the size at 1. While the read waits or after it fails nothing goes up.
void unverifiedFullImage(kj::WaitScope& wait) {
  Fake io;
  io.limit = 40000;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record whole{2};
  whole.proven = true;
  whole.wirePageSize = 8192;
  whole.frames = pagesOf(8192, {1, 2}, 2);
  confirmed(whole.send(log).wait(wait), 2);
  io.imageRead.hold = true;
  auto silence = log.tick(90000);
  auto answer = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!silence.poll(wait) && !answer.poll(wait));
  KJ_REQUIRE(io.listed == 1 && io.attempts.empty());
  io.failImageRead = true;
  io.imageRead.release();
  fails(kj::mv(silence), wait, "bucket read failed");
  fails(kj::mv(answer), wait, "bucket read failed");
  KJ_REQUIRE(io.attempts.empty() && io.bucket.empty());
}

// The bucket holds the predecessor with 4 KiB pages. A record with 8 KiB
// pages and only page 2 is incomplete; with both pages it goes up. A failed
// read proves nothing either.
void verifiedSizeChange(kj::WaitScope& wait) {
  for (uint64_t at : {1, 6}) {
    for (uint32_t size : {4096u, 8192u}) {
      for (bool failing : {false, true}) {
        for (bool complete : {false, true}) {
          Fake io;
          io.limit = 40000;
          io.files[std::to_string(at) + "-" + std::to_string(at)].pageSize = size;
          io.failImageRead = failing;
          PartnerLog log("peer", io, 30000, io.limit, io);
          Record next{at + 1};
          next.proven = true;
          next.wirePageSize = 8192;
          next.frames = complete ? pagesOf(8192, {1, 2}, 2) : pagesOf(8192, {2}, 2);
          confirmed(next.send(log).wait(wait), at + 1);
          if ((size == 8192 || complete) && !failing) {
            log.tick(90000).wait(wait);
            KJ_REQUIRE(io.verified == 1 && io.bucket.size() == 1);
            continue;
          }
          auto reason = failing ? "bucket read failed"_kj : "incomplete partner layout"_kj;
          fails(log.tick(90000), wait, reason);
          fails(log.finish(shard, old, successor, {}, 1), wait, reason);
          KJ_REQUIRE(io.listed >= 1 && io.attempts.empty());
        }
      }
    }
  }
}

// Proof arriving while the read waits settles the record without a PUT.
void proofDuringVerification(kj::WaitScope& wait) {
  {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    for (auto& database : {db, facet}) {
      Record next{2, database};
      next.proven = true;
      confirmed(next.send(log).wait(wait), 2, database);
    }
    io.imageRead.hold = true;
    auto silence = log.tick(90000);
    KJ_REQUIRE(!silence.poll(wait) && io.listed == 2 && io.attempts.empty());
    // The owner's notice covers record 2 of the root. A later record's
    // prefix proof shows the facet's record 2 published by someone else.
    log.uploaded({db, shard.number, old, 2}, 1000).wait(wait);
    Record later{3, facet};
    later.proven = true;
    confirmed(later.send(log, 1000).wait(wait), 3, facet);
    io.imageRead.release();
    silence.wait(wait);
    KJ_REQUIRE(io.attempts.empty() && io.hints.empty() && io.verified == 0);
    // The late reads neither published record 2 nor dropped the facet,
    // which still owes record 3, from the answer.
    auto answer = log.finish(shard, old, successor, {}, 4).wait(wait);
    KJ_REQUIRE(answer.databases == std::vector<Database>{facet} && answer.next.empty());
    KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == facet);
    KJ_REQUIRE(io.attempts.front().file.start == 3 && io.attempts.front().file.end == 3);
  }
  {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    Record next{2};
    next.proven = true;
    confirmed(next.send(log).wait(wait), 2);
    io.imageRead.hold = true;
    auto silence = log.tick(90000);
    KJ_REQUIRE(!silence.poll(wait) && io.listed == 1);
    io.status = PartnerNamespace::MARKED_DELETED;
    io.imageRead.release();
    silence.wait(wait);
    KJ_REQUIRE(io.attempts.empty() && io.hints.empty() && io.fences.empty());
    KJ_REQUIRE(io.discards == 1 && io.durable.empty() && io.rows.empty());
  }
}

// Durable §§6.3, 10: a notice reaches disk while the read waits, then the
// namespace is deleted. Departure completes only after reclaiming the row,
// even if the read then fails.
void deletionAfterNoticeDuringRead(kj::WaitScope& wait) {
  for (bool failing : {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    Record next{2};
    next.proven = true;
    confirmed(next.send(log).wait(wait), 2);
    io.imageRead.hold = true;
    auto leaving = log.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait) && io.listed == 1);
    io.trimReply.hold = true;
    auto notice = log.uploaded({db, shard.number, old, 2}, 1000);
    KJ_REQUIRE(!notice.poll(wait) && io.streams.front().notifiedThrough == 2);
    io.status = PartnerNamespace::MARKED_DELETED;
    io.failImageRead = failing;
    io.imageRead.release();
    leaving.wait(wait);
    KJ_REQUIRE(io.rows.empty() && io.discards == 1 && io.attempts.empty() && io.hints.empty());
    io.trimReply.release();
    notice.wait(wait);
  }
}

// Durable §6.3: a notice covering the record ends its predecessor read and
// frees the only finish slot. Another tenant's finish goes first, and the
// late result cannot restart publication.
void coveredDuringVerification(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.finishUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  Record a{2};
  a.proven = true;
  confirmed(a.send(log).wait(wait), 2);
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Database other{object, 0};
  confirmed(Record{1, other, old, tenantB.number}.send(log).wait(wait), 1, other);
  io.imageRead.hold = true;
  auto first = log.finish(shard, old, successor, {}, 4);
  KJ_REQUIRE(!first.poll(wait) && io.listed == 1);
  auto second = log.finish(tenantB, old, successor, {}, 4);
  KJ_REQUIRE(!second.poll(wait) && io.attempts.empty());
  log.uploaded({db, shard.number, old, 2}, 1000).wait(wait);
  KJ_REQUIRE(second.poll(wait) && first.poll(wait));
  KJ_REQUIRE(second.wait(wait).databases == std::vector<Database>{other});
  KJ_REQUIRE(first.wait(wait).databases.empty());
  KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == other);
  io.imageRead.release();
  wait.poll();
  KJ_REQUIRE(io.attempts.size() == 1 && io.listed == 1 && io.verified == 0);
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.attempts.size() == 1 && io.listed == 1);
}

// Durable §6.3: coverage can arrive before the predecessor read has a
// cancellation waiter. The negative mark must not start a stale listing
// or keep the only finish slot, even if the owner's trim reply is late.
void coveredDuringMark(kj::WaitScope& wait) {
  for (bool lateReply : {false, true}) {
    Fake io;
    PartnerLimits limits;
    limits.finishUploads = 1;
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    Record a{2, facet};
    a.proven = true;
    confirmed(a.send(log).wait(wait), 2, facet);
    auto other = otherTenant();
    confirmed(Record{1, other, old, tenantB.number}.send(log).wait(wait), 1, other);
    io.holdMark = 1;
    io.markGate.hold = io.imageRead.hold = true;
    auto first = log.finish(shard, old, successor, {}, 4);
    KJ_REQUIRE(!first.poll(wait) && io.markReads == 1 && io.listed == 0);
    auto second = log.finish(tenantB, old, successor, {}, 4);
    KJ_REQUIRE(!second.poll(wait) && log.activity().queuedUploads == 1);
    io.trimReply.hold = lateReply;
    auto notice = log.uploaded({facet, shard.number, old, 2}, 1000);
    KJ_REQUIRE(notice.poll(wait) == !lateReply && io.streams.front().notifiedThrough == 2);
    io.trimReply.hold = false;  // B can trim while A's reply stays held.
    io.markGate.release();
    KJ_REQUIRE(second.poll(wait) && first.poll(wait));
    KJ_REQUIRE(log.activity().slotHandoffs == 1 && io.listed == 0 && io.verified == 0);
    KJ_REQUIRE(first.wait(wait).databases.empty());
    KJ_REQUIRE(second.wait(wait).databases == std::vector<Database>{other});
    io.trimReply.release();
    notice.wait(wait);
    io.imageRead.release();
    wait.poll();
    KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == other);
  }
}

// Namespace deletion still requires reclaiming the covered row (§10).
void deletionDuringMark(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record a{2, facet};
  a.proven = true;
  confirmed(a.send(log).wait(wait), 2, facet);
  io.holdMark = 1;
  io.markGate.hold = io.imageRead.hold = true;
  auto leaving = log.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.markReads == 1 && io.listed == 0);
  io.trimReply.hold = true;
  auto notice = log.uploaded({facet, shard.number, old, 2}, 1000);
  KJ_REQUIRE(!notice.poll(wait) && io.streams.front().notifiedThrough == 2);
  io.status = PartnerNamespace::MARKED_DELETED;
  io.unreadable = facet;  // Reclaim before consulting the obsolete position.
  io.markGate.release();
  KJ_REQUIRE(leaving.poll(wait) && io.listed == 0);
  leaving.wait(wait);
  KJ_REQUIRE(io.rows.empty() && io.discards == 1 && io.attempts.empty());
  io.trimReply.release();
  notice.wait(wait);
}

// Durable §4.1: a deleted facet's charges, including a worker-owned copy,
// survive a held and then failed settlement and return exactly once.
void facetWorkerCharge(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  confirmed(Record{2, facet}.send(log).wait(wait), 2, facet);
  io.copyToWorker = io.failFlush = io.failSettlement = true;
  fails(Record{3, facet}.send(log), wait, "worker barrier failed");
  io.failFlush = false;
  auto charged = log.activity();
  KJ_REQUIRE(charged.retainedAppends == 1 && charged.retainedBytes > 0 && io.worker.has_value());
  io.deletedFacets.insert(Fake::markOf(facet));
  io.discardGate.hold = true;
  auto settling = log.tick(90000);
  KJ_REQUIRE(!settling.poll(wait) && io.settleRequests == 1);
  KJ_REQUIRE(log.activity().retainedAppends == 1 && log.activity().retainedBytes == charged.retainedBytes);
  io.failDiscard = true;
  io.discardGate.release();
  fails(kj::mv(settling), wait, "failed");
  KJ_REQUIRE(log.activity().retainedAppends == 1 && log.activity().retainedBytes == charged.retainedBytes);
  KJ_REQUIRE(io.worker.has_value() && io.settles == 0);
  io.failDiscard = false;
  log.tick(90001).wait(wait);
  log.tick(90002).wait(wait);
  KJ_REQUIRE(log.activity().retainedAppends == 0 && log.activity().retainedBytes == 0);
  KJ_REQUIRE(!io.worker && io.settles == 1 && io.streams.front().settledThrough == 3);
  KJ_REQUIRE(io.attempts.empty() && log.activity().liveStreams == 0);
}

// No bucket read at admission, before the deadline or with a size known
// locally. Root databases never read a facet mark.
void predecessorReadCounts(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record next{2};
  next.proven = true;
  confirmed(next.send(log).wait(wait), 2);
  KJ_REQUIRE(io.listed == 0);
  log.tick(89999).wait(wait);
  KJ_REQUIRE(io.listed == 0 && io.attempts.empty());
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.calls == "LLV" && io.attempts.size() == 1);
  confirmed(Record{3}.send(log, 90000).wait(wait), 3);
  log.tick(180000).wait(wait);
  KJ_REQUIRE(io.calls == "LLV" && io.attempts.size() == 2);

  Fake local;
  PartnerLog ordinary("peer", local, 30000, local.limit, local);
  confirmed(Record{1}.send(ordinary).wait(wait), 1);
  confirmed(Record{2}.send(ordinary).wait(wait), 2);
  ordinary.uploaded({db, shard.number, old, 1}, 0).wait(wait);
  ordinary.tick(90000).wait(wait);
  KJ_REQUIRE(local.listed == 0 && local.attempts.size() == 1);
  KJ_REQUIRE(local.attempts.front().file.start == 2);
  KJ_REQUIRE(io.markReads == 0 && local.markReads == 0);
}

// Each trigger starts the read with the owner online but silent, the disk
// not full and the clock in the first interval. Nothing completes first.
void predecessorTriggers(kj::WaitScope& wait) {
  enum Trigger { SILENCE, FULL_DISK, FINISH, REFUSED, DEPARTURE };
  for (auto trigger : {SILENCE, FULL_DISK, FINISH, REFUSED, DEPARTURE}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    Record next{2};
    next.proven = true;
    confirmed(next.send(log).wait(wait), 2);
    log.tick(1).wait(wait);
    KJ_REQUIRE(io.listed == 0);
    io.imageRead.hold = true;
    kj::Promise<void> work = nullptr;
    switch (trigger) {
      case SILENCE:
        work = log.tick(90000);
        break;
      case FULL_DISK:
        io.full = true;
        work = log.tick(2);
        break;
      case FINISH:
        io.fence.hold = true;
        work = log.finish(shard, old, successor, {}, 1).then([](PartnerPage page) {
          KJ_REQUIRE(page.databases == std::vector<Database>{db});
        });
        KJ_REQUIRE(!work.poll(wait) && io.fenceCalls == 1 && io.listed == 0);
        // The read starts as soon as the refusal is durable.
        io.fence.release();
        break;
      case REFUSED:
        // A refusal made durable without a finish request here.
        io.fences.emplace_back(shard, old);
        work = log.tick(2);
        break;
      case DEPARTURE:
        work = log.leavePermanently();
        break;
    }
    KJ_REQUIRE(!work.poll(wait) && io.listed == 1 && io.attempts.empty(), int(trigger));
    io.imageRead.release();
    work.wait(wait);
    KJ_REQUIRE(io.attempts.size() == 1 && io.bucket.size() == 1, int(trigger));
  }
}

// Durable §6.1: settlement reaches the last admitted record, even after a
// barrier fenced it unsaved while a settlement waited and then failed.
// Lost evidence is never recreated from memory.
void admittedThroughFencedWrite(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  for (uint64_t n = 1; n <= 4; ++n) confirmed(Record{n, facet}.send(log).wait(wait), n, facet);
  io.copyToWorker = io.failFlush = io.failSettlement = true;
  fails(Record{5, facet}.send(log), wait, "worker barrier failed");
  io.copyToWorker = io.failFlush = io.failSettlement = false;
  KJ_REQUIRE(io.worker.has_value() && io.durable.size() == 4 && io.settlements == 1);
  io.deletedFacets.insert(Fake::markOf(facet));
  io.workerGate.hold = io.discardGate.hold = true;
  auto retry = log.tick(90000);
  KJ_REQUIRE(!retry.poll(wait) && io.settlements == 2 && io.settleRequests == 1);
  KJ_REQUIRE(io.streams.front().closedThrough == 5);
  io.workerGate.release();
  KJ_REQUIRE(!retry.poll(wait) && !io.worker && io.durable.size() == 4);
  io.failDiscard = true;
  io.discardGate.release();
  fails(kj::mv(retry), wait, "settlement failed");
  io.failDiscard = false;
  log.tick(90001).wait(wait);
  auto& row = io.streams.front();
  KJ_REQUIRE(row.closedThrough == 5 && row.settledThrough == 5 && io.durable.empty());
  KJ_REQUIRE(io.settles == 1 && io.attempts.empty() && io.appends == 5);
  auto closes = io.closeRequests;
  io.rows.clear();
  fails(log.finish(shard, old, successor, {}, 4), wait, "missing facet evidence");
  KJ_REQUIRE(io.rows.empty() && io.closeRequests == closes);
}

// Durable §2.1: the mark belongs to the exact database in every term. A
// negative reply still in flight when the next term found the mark
// authorizes nothing.
void markReplyAcrossTerms(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  io.holdMark = 1;
  io.markGate.hold = true;
  auto silence = log.tick(90000);
  KJ_REQUIRE(!silence.poll(wait) && io.markReads == 1 && io.attempts.empty());
  // The owner published 1 itself and lost the notice. A partner change
  // opens the next term at 2 with proof, and the facet is deleted.
  const Term next{4};
  Record opened{2, facet, next};
  opened.proven = true;
  confirmed(opened.send(log).wait(wait), 2, facet, next);
  io.deletedFacets.insert(Fake::markOf(facet));
  auto answer = log.finish(shard, next, successor, {}, 4).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{facet} && io.settles == 1);
  io.markGate.release();
  silence.wait(wait);
  KJ_REQUIRE(io.attempts.empty() && io.bucket.empty() && io.settles == 2);
}

// Durable §6.1: the closure is durable before settlement starts. After a
// restart in between, neither a delayed repeat nor the next record reaches
// disk or gets an acknowledgement, and the next scan completes settlement.
void closedAcrossRestart(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
    confirmed(Record{2, facet}.send(log).wait(wait), 2, facet);
    io.deletedFacets.insert(Fake::markOf(facet));
    io.discardGate.hold = true;
    auto silence = log.tick(90000);
    KJ_REQUIRE(!silence.poll(wait) && io.closeRequests == 1 && io.settleRequests == 1);
    KJ_REQUIRE(io.streams.front().closedThrough == 2 && !io.streams.front().settledThrough);
  }
  io.discardGate.release();
  PartnerLog log("peer", io, 30000, io.limit, io);
  refused(Record{2, facet}.send(log).wait(wait), PartnerReply::INVALID);
  refused(Record{3, facet}.send(log).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 2 && io.durable.size() == 2 && io.settles == 0);
  log.tick(90000).wait(wait);
  auto& row = io.streams.front();
  KJ_REQUIRE(row.closedThrough == 2 && row.settledThrough == 2 && io.durable.empty());
  KJ_REQUIRE(io.attempts.empty() && io.settles == 1 && io.appends == 2);
}

// Durable §10: namespace deletion during departure reclaims the row, also
// when it arrives while a facet's mark read, a root hint, a facet
// settlement or the final coverage trim waits, and even if the range was
// covered meanwhile.
void deletionDuringDeparture(kj::WaitScope& wait) {
  enum Step { MARK, HINT, SETTLEMENT, TRIM };
  for (auto step : {MARK, HINT, SETTLEMENT, TRIM}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    Record record{uint64_t(step == MARK ? 2 : 1), step == MARK || step == SETTLEMENT ? facet : db};
    record.proven = true;
    confirmed(record.send(log).wait(wait), record.number, record.database);
    switch (step) {
      case MARK:
        io.holdMark = 1;
        io.markGate.hold = true;
        break;
      case HINT:
        io.hint.hold = true;
        break;
      case SETTLEMENT:
        io.deletedFacets.insert(Fake::markOf(facet));
        io.discardGate.hold = true;
        break;
      case TRIM:
        io.trimReply.hold = true;
        break;
    }
    auto leaving = log.leavePermanently();
    KJ_REQUIRE(!leaving.poll(wait), int(step));
    if (step == HINT) {
      log.uploaded({db, shard.number, old, 1}, 1000).wait(wait);
      KJ_REQUIRE(!leaving.poll(wait));
    }
    io.status = PartnerNamespace::MARKED_DELETED;
    io.markGate.release();
    io.hint.release();
    io.discardGate.release();
    io.trimReply.release();
    leaving.wait(wait);
    KJ_REQUIRE(io.rows.empty() && io.durable.empty() && io.discards == 1 && io.listed == 0, int(step));
  }
}

// Durable §6.3: coverage that arrives while a facet's first mark read
// waits ends its publication before any predecessor read and frees the
// only finish slot for another tenant.
void coveredDuringMarkRead(kj::WaitScope& wait) {
  Fake io;
  PartnerLimits limits;
  limits.finishUploads = 1;
  PartnerLog log("peer", io, 30000, io.limit, io, limits);
  Record a{2, facet};
  a.proven = true;
  confirmed(a.send(log).wait(wait), 2, facet);
  auto object = onShard(tenantB.number);
  object.namespaceId = tenantB.namespaceId;
  Database other{object, 0};
  confirmed(Record{1, other, old, tenantB.number}.send(log).wait(wait), 1, other);
  io.holdMark = 1;
  io.markGate.hold = io.imageRead.hold = true;
  auto first = log.finish(shard, old, successor, {}, 4);
  KJ_REQUIRE(!first.poll(wait) && io.markReads == 1);
  auto second = log.finish(tenantB, old, successor, {}, 4);
  KJ_REQUIRE(!second.poll(wait) && io.attempts.empty());
  log.uploaded({facet, shard.number, old, 2}, 1000).wait(wait);
  io.markGate.release();
  KJ_REQUIRE(second.poll(wait) && first.poll(wait));
  KJ_REQUIRE(second.wait(wait).databases == std::vector<Database>{other});
  KJ_REQUIRE(first.wait(wait).databases.empty());
  KJ_REQUIRE(io.listed == 0 && io.attempts.size() == 1 && io.attempts.front().database == other);
}

// Durable §§6.1, 6.3, 6.4: a closed facet is checked before the first
// finish page and before permanent departure completes, even when its
// settled row holds no frames and the answer lists another database first.
void closedFacetBeforeFirstPage(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1}.send(log).wait(wait), 1);
    for (uint64_t n = 1; n <= 5; ++n) confirmed(Record{n, facet}.send(log).wait(wait), n, facet);
    io.deletedFacets.insert(Fake::markOf(facet));
    io.loseDiscardReply = true;
    fails(log.tick(90000), wait, "lost settlement reply");
    io.loseDiscardReply = false;
    KJ_REQUIRE(io.streams.at(1).settledThrough == 5 && io.durable.empty() && io.bucket.size() == 1);
  }
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.failMarkRead = true;
  fails(log.finish(shard, old, successor, {}, 1), wait, "facet mark read failed");
  fails(log.leavePermanently(), wait, "facet mark read failed");
  io.failMarkRead = false;
  auto page = log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector<Database>{db} && !page.next.empty());
  log.leavePermanently().wait(wait);
  KJ_REQUIRE(io.settleRequests == 1 && io.attempts.size() == 1 && io.streams.at(1).settledThrough == 5);
}

// Durable §§6.4, 10: departure reads a settled facet's mark again. When
// the namespace is deleted during that read, departure waits for the
// discard and leaves neither the row nor its answer entry.
void deletionDuringClosedCheck(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
  io.deletedFacets.insert(Fake::markOf(facet));
  log.tick(90000).wait(wait);
  KJ_REQUIRE(io.settles == 1 && io.durable.empty() && io.markReads == 1);
  io.holdMark = 2;
  io.markGate.hold = true;
  auto leaving = log.leavePermanently();
  KJ_REQUIRE(!leaving.poll(wait) && io.markReads == 2);
  io.status = PartnerNamespace::MARKED_DELETED;
  io.discardGate.hold = true;
  io.markGate.release();
  KJ_REQUIRE(!leaving.poll(wait) && io.discardRequests == 1 && io.discards == 0 && !io.rows.empty());
  io.discardGate.release();
  leaving.wait(wait);
  auto& answer = io.roster[Fake::Scope{shard.namespaceId, shard.number, old}];
  KJ_REQUIRE(io.rows.empty() && io.discards == 1 && answer.empty());
}

// The owner can notify us past a missing record. While this partner
// checks the layout, the successor gets answers elsewhere and merges.
void releaseEarlierScope(kj::WaitScope& wait) {
  for (bool cut: {false, true}) {
    Fake io;
    PartnerLimits limits;
    KJ_REQUIRE(limits.pendingScopes == 256);
    PartnerLog log("peer", io, 30000, io.limit, io, limits);
    io.files.clear();
    // Fill every other scope with a durable refusal and a genuine
    // missing predecessor. None of these terms will be retried here.
    for (Term term = 10; term < 10 + limits.pendingScopes - 1; ++term) {
      Record other{2, db, term};
      other.proven = true;
      confirmed(other.send(log).wait(wait), 2, db, term);
      fails(log.finish(shard, term, term + 1, {}, 1), wait, "unverified partner layout");
    }
    auto waiting = limits.pendingScopes - 1;
    KJ_REQUIRE(log.activity().pendingScopes == waiting);
    log.uploaded({db, shard.number, old, 1}, 0).wait(wait);
    confirmed(Record{2}.send(log).wait(wait), 2);
    confirmed(Record{3}.send(log).wait(wait), 3);
    io.imageRead.hold = true;
    auto first = log.finish(shard, old, successor, {}, 1);
    KJ_REQUIRE(!first.poll(wait) && io.imageRead.waiting.size() == 1 &&
        log.activity().pendingScopes == limits.pendingScopes);
    io.files = {{"merge", {1, 3, checksumBit | 3, pageSize, successor, File::MERGED_LOG}}};
    io.imageRead.release();
    fails(kj::mv(first), wait, "unverified partner layout");
    KJ_REQUIRE(io.durable.size() == waiting + 2 && log.activity().pendingScopes == limits.pendingScopes);
    fails(log.finish(tenantB, old, successor, {}, 1), wait, "too many outstanding partner finishes");
    io.later = true;
    PartnerImage proof{};
    if (cut) proof.supersededFrom = 2;
    else proof.originals.push_back({{File::SMALL_LOG, 2, 3, old}, checksumBit | 1, checksumBit | 3, pageSize, 3});
    io.evidenceForOld = proof;
    auto retry = log.finish(shard, old, successor, {}, 1);
    if (cut) fails(kj::mv(retry), wait, "local settlement cannot vote");
    else KJ_REQUIRE(retry.wait(wait).databases.size() == 1);
    KJ_REQUIRE(io.retired == cut && io.durable.size() == waiting && io.attempts.empty());
    KJ_REQUIRE(log.activity().pendingScopes == waiting);
    log.finish(tenantB, old, successor, {}, 1).wait(wait);
    KJ_REQUIRE(log.activity().pendingScopes == waiting && io.fenced(tenantB, old));
  }
}

void snapshotConflict(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record next{2};
  next.proven = true;
  confirmed(next.send(log).wait(wait), 2);
  confirmed(Record{3}.send(log).wait(wait), 3);
  io.later = true;
  PartnerImage proof{};
  proof.snapshot = true;
  proof.supersededFrom = 1;
  // Even with no original at 2, a conflict at 3 blocks the entire settlement.
  proof.originals.push_back({{File::SMALL_LOG, 3, 3, old}, checksumBit | 2, checksumBit | 42, pageSize, 3});
  io.evidenceForOld = proof;
  fails(log.tick(90000), wait, "different original partner image");
  std::vector<Fake::Report> expected{{3, 3, "original", true}};
  KJ_REQUIRE(io.reports == expected && io.durable.size() == 2 && !io.retired &&
      io.attempts.empty() && io.fences.empty());
}

void samePartnerNewTerm(kj::WaitScope& wait, bool merged) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record next{2};
  next.proven = true;
  confirmed(next.send(log).wait(wait), 2);
  confirmed(Record{3}.send(log).wait(wait), 3);
  Database other{onShard(shard.number, 'c'), 0};
  confirmed(Record{1, other}.send(log, 89999).wait(wait), 1, other);
  io.later = true;
  PartnerImage proof{};
  proof.supersededFrom = 2;
  proof.merged = merged;
  io.evidenceForOld = proof;
  io.imageRead.hold = true;
  auto scan = log.tick(90000);
  KJ_REQUIRE(!scan.poll(wait) && io.listed == 1);
  confirmed(Record{1, db, old + 1}.send(log, 90000).wait(wait), 1, db, old + 1);
  io.imageRead.release();
  scan.wait(wait);
  wait.poll();
  KJ_REQUIRE(io.retired && io.fenced(shard, old) && !io.fenced(shard, old + 1));
  std::vector<Fake::Report> expected{{2, 3, merged ? "merge" : "cut", false}};
  KJ_REQUIRE(io.reports == expected);
  KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().database == other &&
      io.durable.size() == 1 && io.durable.begin()->second.term == old + 1);
  confirmed(Record{2, db, old + 1}.send(log, 90001).wait(wait), 2, db, old + 1);
}

// T published 2 and 3 together after this partner stopped at 2.
// The endpoint checksum is for 3. No local image exists there.
void partialOriginal(kj::WaitScope& wait) {
  for (bool snapshot: {false, true}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    Record next{2};
    next.proven = true;
    confirmed(next.send(log).wait(wait), 2);
    io.later = true;
    PartnerImage proof{};
    proof.snapshot = snapshot;
    proof.supersededFrom = snapshot ? 1 : 4;
    // Neither boundary is visible. A snapshot must not turn an
    // inconclusive overlap into a claim that 2 was given up.
    proof.originals.push_back({{File::SMALL_LOG, 1, 3, old}, 0, checksumBit | 3, pageSize, 3});
    io.evidenceForOld = proof;
    fails(log.tick(90000), wait, "unverified overlapping partner original");
    KJ_REQUIRE(io.durable.size() == 1 && io.reports.empty() && !io.retired);
    io.files.erase("1-1");
    proof.originals.clear();
    proof.originals.push_back({{File::SMALL_LOG, 2, 3, old}, checksumBit | 1, checksumBit | 3, pageSize, 3});
    io.evidenceForOld = proof;
    io.evidenceForOld->originals.front().preChecksum = checksumBit | 99;
    fails(log.tick(120000), wait, "different original partner image");
    KJ_REQUIRE(io.durable.size() == 1 && !io.retired && io.reports.size() == 1 &&
        io.reports.front() == Fake::Report(2, 2, "original", true));
    io.files.erase("2-2");
    io.evidenceForOld = proof;
    log.tick(150000).wait(wait);
    KJ_REQUIRE(io.durable.empty() && io.attempts.empty() && !io.retired);
    KJ_REQUIRE(io.streams[0].uploadedThrough == 2 && io.streams[0].notifiedThrough == 0);
    std::vector<Fake::Report> expected{{2, 2, "original", true}, {2, 2, "original", false}};
    KJ_REQUIRE(io.reports == expected);
    log.leavePermanently().wait(wait);
  }
}

void earlierPartner(kj::WaitScope& wait) {
  for (auto from: {0u, 1u, 2u, 3u}) {
    Fake io;
    PartnerLog log("peer", io, 30000, io.limit, io);
    Record next{2};
    next.proven = true;
    confirmed(next.send(log).wait(wait), 2);
    confirmed(Record{3}.send(log).wait(wait), 3);
    io.later = true;
    PartnerImage proof{};
    proof.supersededFrom = from;
    proof.snapshot = from == 1;
    // No exclusion: original covered by a merge. Snapshot: covers
    // everything. A cut can start at the first or second held commit.
    if (!from || from == 3) {
      auto end = from ? 2u : 3u;
      proof.originals.push_back({{File::SMALL_LOG, 2, end, old}, checksumBit | 1, checksumBit | end, pageSize, end});
    }
    if (proof.snapshot)
      proof.originals.push_back({{File::SMALL_LOG, 2, 2, old}, checksumBit | 1, checksumBit | 2, pageSize, 2});
    io.evidenceForOld = proof;
    if (from == 2) {
      io.failFence = true;
      fails(log.tick(90000), wait, "failed fence");
      KJ_REQUIRE(io.durable.size() == 2 && !io.retired);
      io.failFence = false;
    }
    log.tick(90001).wait(wait);
    KJ_REQUIRE(io.durable.empty() && io.attempts.empty() && io.hints.empty());
    KJ_REQUIRE(io.retired == (from != 0) && io.streams[0].notifiedThrough == 0);
    auto published = !from ? 3u : from == 2 ? 1u : 2u;
    KJ_REQUIRE(io.streams[0].uploadedThrough == published);
    std::vector<Fake::Report> expected;
    if (published >= 2) expected.emplace_back(2, published, "original", false);
    if (from) expected.emplace_back(published + 1, 3, from == 1 ? "snapshot" : "cut", false);
    KJ_REQUIRE(io.reports == expected);
    if (from) fails(log.finish(shard, old, successor, {}, 1), wait, "local settlement cannot vote");
    log.leavePermanently().wait(wait);
  }
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record next{2};
  next.proven = true;
  confirmed(next.send(log).wait(wait), 2);
  confirmed(Record{3}.send(log).wait(wait), 3);
  io.later = true;
  fails(log.tick(90000), wait, "unverified partner layout");
  fails(log.tick(120000), wait, "unverified partner layout");
  KJ_REQUIRE(io.listed == 3 && io.verified == 1 && io.durable.size() == 2);
  io.files.erase("1-1");
  PartnerImage proof{};
  proof.originals.push_back({{File::SMALL_LOG, 2, 3, old}, checksumBit | 1, checksumBit | 3, pageSize, 2});
  io.evidenceForOld = proof;
  fails(log.tick(150000), wait, "different original partner image");
  KJ_REQUIRE(io.verified == 2 && io.durable.size() == 2 && io.attempts.empty());
  fails(log.tick(180000), wait, "unverified partner layout");
  KJ_REQUIRE(io.verified == 2 && io.reports.size() == 1 && std::get<3>(io.reports.front()));
  io.files.erase("2-2");
  io.evidenceForOld->originals[0].pageCount = 3;
  log.tick(210000).wait(wait);
  KJ_REQUIRE(io.verified == 3 && io.durable.empty() && !io.retired && io.attempts.empty());
}

// Durable §§3, 6.3: only a chain from commit 1 proves the predecessor, and
// only a file of this term may cover past it. Nonempty listings without an
// eligible image let nothing go up.
void ineligibleNames(kj::WaitScope& wait) {
  Fake io;
  Record next{2};
  next.proven = true;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(next.send(log).wait(wait), 2);
  }
  io.files.erase("1-1");
  io.files["earlier"] = {1, 5, checksumBit | 5, pageSize, Term{2}, File::SNAPSHOT};
  PartnerLog log("peer", io, 30000, io.limit, io);
  fails(log.finish(shard, old, successor, {}, 1), wait, "unverified partner layout");
  KJ_REQUIRE(io.calls == "LLV" && io.attempts.empty() && io.durable.size() == 1);
  // The same snapshot written in this term covers record 2.
  io.files["earlier"].term = old;
  auto page = log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector<Database>{db} && io.calls == "LLVLLV");
  KJ_REQUIRE(io.attempts.empty() && io.durable.empty() && io.streams.front().uploadedThrough == 2);
}

void listLateFiles(Fake& io, const Record& next) {
  io.files = {
    {"prefix", {1, 1, checksumBit | 1, pageSize, Term{1}}},
    {"unlinked", {1, 1, 0, 0, Term{2}, File::CUT}},
    {"cut", {2, 2, 0, 0, successor, File::CUT}},
    {"late", {2, 2, next.pre, pageSize}},
    {"spanning", {1, 3, next.post, pageSize}},
  };
}

// Durable §§3, 6.5: neither a late predecessor nor a log spanning the
// cut can authorize publication or prove that the held record is covered.
void lateFileBeyondCut(kj::WaitScope& wait) {
  Fake io;
  Record next{3};
  next.proven = true;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(next.send(log).wait(wait), 3);
  listLateFiles(io, next);
  fails(log.finish(shard, old, successor, {}, 1), wait, "unverified partner layout");
  KJ_REQUIRE(io.calls == "LLV" && io.attempts.empty() && io.hints.empty());
  KJ_REQUIRE(io.durable.size() == 1 && io.streams.front().uploadedThrough == 2);

  // The same end in the cutting term is eligible. The unrelated cut at
  // 1 must not exclude the prefix that joins it to the chain.
  io.files["replacement"] = {2, 2, next.pre, pageSize, successor};
  auto page = log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector<Database>{db} && io.calls == "LLVLLV");
  KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().file.start == 3 && io.durable.empty());
}

// Two complete listings agreed on the cut. A snapshot that replaces it
// during verification is outside those listings and cannot repair them.
void prunedCutDuringVerification(kj::WaitScope& wait) {
  Fake io;
  Record next{3};
  next.proven = true;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(next.send(log).wait(wait), 3);
  listLateFiles(io, next);
  io.verifyGate.hold = true;
  auto answer = log.finish(shard, old, successor, {}, 1);
  KJ_REQUIRE(!answer.poll(wait) && io.calls == "LLV" && io.verifyGate.waiting.size() == 1);
  io.files["snapshot"] = {1, 2, next.pre, pageSize, successor, File::SNAPSHOT};
  io.files.erase("cut");
  io.verifyGate.release();
  fails(kj::mv(answer), wait, "missing listed file");
  KJ_REQUIRE(io.durable.contains({0, 3}) && io.streams.front().uploadedThrough == 2);
  KJ_REQUIRE(io.attempts.empty() && io.hints.empty());
}

// Durable §6.5: a higher snapshot through 2 rules out the cut at 4.
// The cut at 2 then heads the chain and excludes the earlier log.
void snapshotBeforeCut(kj::WaitScope& wait) {
  Fake io;
  Record next{3};
  next.proven = true;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(next.send(log).wait(wait), 3);
  io.files = {
    {"late", {1, 2, next.pre ^ 1, pageSize, Term{1}}},
    {"lower", {2, 2, 0, 0, Term{2}, File::CUT}},
    {"outside", {4, 4, 0, 0, Term{4}, File::CUT}},
    {"snapshot", {1, 2, next.pre, pageSize, successor, File::SNAPSHOT}},
  };
  auto answer = log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{db} && io.calls == "LLV");
  KJ_REQUIRE(io.attempts.size() == 1 && io.attempts.front().file.start == 3 && io.durable.empty());
}

// The cut at 4 names the cut at 2. Its replacement covers the history
// up to 3, but in a different term and with no eligible end at 2.
void linkedPredecessorCut(kj::WaitScope& wait) {
  Fake io;
  Record next{3};
  next.proven = true;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(next.send(log).wait(wait), 3);
  io.files = {
    {"prefix", {1, 1, checksumBit | 1, pageSize, Term{1}}},
    {"late", {2, 2, next.pre, pageSize, Term{1}}},
    {"replacement", {2, 3, next.post, pageSize, Term{2}}},
    {"lower", {2, 2, 0, 0, Term{2}, File::CUT}},
    {"head", {4, 4, 0, 0, Term{4}, File::CUT, Term{2}}},
  };
  fails(log.finish(shard, old, successor, {}, 1), wait, "unverified partner layout");
  KJ_REQUIRE(io.durable.contains({0, 3}) && io.attempts.empty());
}

void repeatedCut(kj::WaitScope& wait) {
  Fake io;
  Record next{2};
  next.proven = true;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(next.send(log).wait(wait), 2);
  io.files = {
    {"prefix", {1, 1, next.pre, pageSize}},
    {"cut", {2, 2, 0, 0, successor, File::CUT}},
    {"other", {2, 2, 0, 0, successor, File::CUT, old}},
  };
  fails(log.finish(shard, old, successor, {}, 1), wait, "distinct cuts in one term");
  KJ_REQUIRE(io.attempts.empty() && io.durable.contains({0, 2}));
  io.listings = {{{"cut", "cut", "prefix"}}, {{"cut"}, {"cut", "prefix"}}};
  auto page = log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector<Database>{db} && io.attempts.size() == 1);
}

void gapBeforeCut(kj::WaitScope& wait) {
  Fake io;
  Record next{2};
  next.proven = true;
  PartnerLog log("peer", io, 30000, io.limit, io);
  confirmed(next.send(log).wait(wait), 2);
  io.files = {
    {"prefix", {1, 1, next.pre, pageSize}},
    {"cut", {4, 4, 0, 0, successor, File::CUT}},
  };
  fails(log.finish(shard, old, successor, {}, 1), wait, "gap before cut");
  KJ_REQUIRE(io.calls == "LLV" && io.attempts.empty() && io.durable.contains({0, 2}));
}

// The snapshot replaced the prefix through 2. Only the suffix of the
// overlapping log is needed to reach the successor's cut at 4 (§3).
void overlapBeforeCut(kj::WaitScope& wait) {
  Fake io;
  Record next{2};
  next.proven = true;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(next.send(log).wait(wait), 2);
  }
  io.files = {
    {"snapshot", {1, 2, next.post, pageSize, old, File::SNAPSHOT}},
    {"overlap", {2, 3, checksumBit | 3, pageSize}},
    {"cut", {4, 4, 0, 0, successor, File::CUT}},
  };
  PartnerLog log("peer", io, 30000, io.limit, io);
  auto page = log.finish(shard, old, successor, {}, 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector<Database>{db} && page.next.empty());
  KJ_REQUIRE(io.calls == "LLV" && io.attempts.empty() && io.hints.empty());
  KJ_REQUIRE(io.durable.empty() && io.streams.front().uploadedThrough == 2);
}

// Bucket §12: a continuation that returns to an earlier page fails the read
// instead of looping.
void cyclingListing(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  Record next{2};
  next.proven = true;
  confirmed(next.send(log).wait(wait), 2);
  using Listing = std::vector<std::vector<std::string>>;
  io.listings = {Listing{{"1-1"}, {"2-2"}}};
  io.cycleListing = true;
  fails(log.finish(shard, old, successor, {}, 1), wait, "stalled database listing");
  KJ_REQUIRE(io.listed == 1 && io.listPages == 3 && io.attempts.empty());
}

// Durable §6.1: the admission bound of a record that a barrier fenced
// unsaved outlives the eviction of its stream from memory, so a finish
// settles through it. A bound whose stream has no row ends.
void admittedAcrossEviction(kj::WaitScope& wait) {
  Fake io;
  PartnerLog log("peer", io, 30000, io.limit, io);
  for (uint64_t n = 1; n <= 4; ++n) confirmed(Record{n, facet}.send(log).wait(wait), n, facet);
  io.copyToWorker = io.failFlush = io.failSettlement = true;
  fails(Record{5, facet}.send(log), wait, "worker barrier failed");
  io.copyToWorker = io.failFlush = io.failSettlement = false;
  KJ_REQUIRE(io.worker.has_value() && io.durable.size() == 4 && io.settlements == 1);
  io.deletedFacets.insert(Fake::markOf(facet));
  auto answer = log.finish(shard, old, successor, {}, 4).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector<Database>{facet} && io.settlements == 2 && !io.worker);
  auto& row = io.streams.front();
  KJ_REQUIRE(row.closedThrough == 5 && row.settledThrough == 5 && io.durable.empty());

  // A failed flush with no row: the bound ends once a lookup succeeds.
  Fake fresh;
  PartnerLog other("peer", fresh, 30000, fresh.limit, fresh);
  fresh.flush.hold = true;
  auto lost = Record{1}.send(other);
  KJ_REQUIRE(!lost.poll(wait));
  fresh.failFlush = fresh.lookupFails = true;
  fresh.flush.release();
  fails(kj::mv(lost), wait, "failed flush");
  fresh.failFlush = fresh.lookupFails = false;
  KJ_REQUIRE(fresh.rows.empty() && other.activity().liveStreams == 1);
  other.tick(1).wait(wait);
  KJ_REQUIRE(other.activity().liveStreams == 0);
}

// Durable §6.1: after a restart each holder verifies the exact mark. When
// the closure itself failed, no field records the mark, so the restarted
// log refuses a delayed repeat and the next record of each facet held at
// startup until it has read the mark. A confirmed absence releases one.
void unclosedAcrossRestart(kj::WaitScope& wait) {
  Fake io;
  const Database sibling{db.object, 13};
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
    confirmed(Record{2, facet}.send(log).wait(wait), 2, facet);
    io.deletedFacets.insert(Fake::markOf(facet));
    io.failClose = true;
    fails(log.tick(90000), wait, "closure failed");
    KJ_REQUIRE(io.closeRequests == 1 && io.markReads == 1);
    KJ_REQUIRE(!io.streams.front().closedThrough && !io.streams.front().settledThrough);
    confirmed(Record{1, sibling}.send(log).wait(wait), 1, sibling);
  }
  io.failClose = false;
  PartnerLog log("peer", io, 30000, io.limit, io);
  io.holdMark = 2;
  io.markGate.hold = true;
  refused(Record{2, facet}.send(log).wait(wait), PartnerReply::FULL);
  refused(Record{3, facet}.send(log).wait(wait), PartnerReply::FULL);
  KJ_REQUIRE(io.markReads == 2 && io.appends == 3 && io.durable.size() == 3);
  refused(Record{2, sibling}.send(log).wait(wait), PartnerReply::FULL);
  wait.poll();
  KJ_REQUIRE(io.markReads == 3 && io.appends == 3);
  confirmed(Record{2, sibling}.send(log).wait(wait), 2, sibling);
  io.markGate.release();
  wait.poll();
  auto& row = io.streams.front();
  KJ_REQUIRE(row.closedThrough == 2 && row.settledThrough == 2 && io.settles == 1);
  refused(Record{2, facet}.send(log).wait(wait), PartnerReply::INVALID);
  refused(Record{3, facet}.send(log).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 4 && io.durable.size() == 2 && io.closeRequests == 2);
}

// A delayed owner notice that trims a facet held at startup before its
// first append leaves the row without frames or closure. The mark read
// is still owed.
void noticeBeforeFirstAppend(kj::WaitScope& wait) {
  Fake io;
  {
    PartnerLog log("peer", io, 30000, io.limit, io);
    confirmed(Record{1, facet}.send(log).wait(wait), 1, facet);
    confirmed(Record{2, facet}.send(log).wait(wait), 2, facet);
    io.deletedFacets.insert(Fake::markOf(facet));
    io.failClose = true;
    fails(log.tick(90000), wait, "closure failed");
    KJ_REQUIRE(io.closeRequests == 1 && io.markReads == 1);
  }
  io.failClose = false;
  PartnerLog log("peer", io, 30000, io.limit, io);
  log.uploaded({facet, shard.number, old, 2}, 5).wait(wait);
  auto& row = io.streams.front();
  // No frames and no closure: recovery no longer lists the row.
  KJ_REQUIRE(io.durable.empty() && io.active.empty() && !row.closedThrough && io.markReads == 1);
  refused(Record{2, facet}.send(log).wait(wait), PartnerReply::FULL);
  wait.poll();
  KJ_REQUIRE(io.markReads == 2 && row.closedThrough == 2 && row.settledThrough == 2);
  refused(Record{2, facet}.send(log).wait(wait), PartnerReply::INVALID);
  refused(Record{3, facet}.send(log).wait(wait), PartnerReply::INVALID);
  KJ_REQUIRE(io.appends == 2 && io.durable.empty());
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  chunksAndRetries(wait);
  flushAndRecover(wait);
  closeAndRetry(wait);
  permanentDeparture(wait);
  departureFailures(wait);
  restartDuringDeparture(wait);
  restartAroundFence(wait);
  uncertainFlush(wait);
  reclaimAfterCrash(wait);
  brokenStreamOnFirstPage(wait);
  checksumAcrossSplits(wait);
  boundedFences(wait);
  autonomousFences(wait);
  canceledFinishDuringDeparture(wait);
  departureFences(wait);
  retryLostHintDuringDeparture(wait);
  restartedScopedRetry(wait);
  oneDiscoverySlot(wait);
  discoveryAfterDurableTrim(wait);
  discoveryPastBlockedScope(wait);
  resumeBeyondFirstBatch(wait);
  boundedScopes(wait);
  canceledFinish(wait);
  boundedRecovery(wait);
  queuedFinish(wait);
  laterTick(wait);
  targetAmongLiveStreams(wait);
  isolatedSettlement(wait);
  indexedDrains(wait);
  compressedBatch(wait);
  replacedPage(wait);
  overlappingAttempts(wait);
  abandonedAttempt(wait);
  retainedRepeat(wait);
  noticeAcrossBatches(wait);
  databaseSlots(wait);
  stalledDiskBudget(wait);
  encoderChange(wait);
  delayedChecksum(wait);
  pendingPredecessor(wait);
  learnedDuringHint(wait);
  proofAtBoundary(wait);
  overlappingProofs(wait);
  sizeChange(wait);
  boundedTransfers(wait);
  ambiguousCreate(wait);
  noticeDuringHint(wait);
  failures(wait);
  noticesAndSilence(wait);
  limitsAndPressure(wait);
  pressureAfterDeletion(wait);
  pressureAcrossFailedScan(wait);
  pressureAfterWorker(wait);
  lostBarrierUnderPressure(wait);
  pressureDuringFlush(wait);
  retryTrim(wait);
  orderedUploads(wait);
  noticeDuringCreate(wait);
  lateCompletion(wait);
  maximumCommit(wait);
  firstLogChecks(wait);
  referenceInputs(wait);
  packedPages(wait);
  damagedReplay(wait);
  missingSuffix(wait);
  proofBeforeMark(wait);
  noticeBehindFirstTrim(wait);
  retryAfterSecondPut(wait);
  finishBeforeQueuedTimer(wait);
  queuedBeforeFreshVisit(wait);
  parkedTrimProgress(wait);
  dueDuringRunningPublisher(wait);
  pastFullTrimPage(wait);
  noticeDuringSettlement(wait);
  coverageAcrossBatch(wait);
  releaseCoveredPieces(wait);
  spareJoinsQueue(wait);
  scopedOrderFirst(wait);
  tickDuringSpareTrim(wait);
  tickBeforeSlotReturn(wait);
  cleanupBeforeTimerPass(wait);
  yieldDuringPriorityWalk(wait);
  observedCoverage(wait);
  repeatedNoticeAfterRestart(wait);
  deadlineBehindHint(wait);
  eitherSlotReturns(wait);
  cleanupBehindDeadline(wait);
  nextPageDuringTrim(wait);
  timerOnlyFirstPage(wait);
  dueDuringTrim(wait);
  closedBeforeTimer(wait);
  nextTargetDuringTrim(wait);
  scanOrder(wait);
  overlappingScans(wait);
  slotHandoff(wait);
  suffixAfterSnapshot(wait);
  publishBeforeTrim(wait);
  deletionAfterHandoff(wait);
  continuationAtCapacity(wait);
  settledContinuationAtCapacity(wait);
  deletionDuringContinuation(wait);
  pagedRetry(wait);
  deletionDuringPublication(wait);
  fullBeforeDeletionTick(wait);
  unresolvedWorker(wait);
  trimFailureAfterFlush(wait);
  lostDiscardAfterFlush(wait);
  concurrentBarriers(wait);
  liveWorker(wait);
  reuseAfterBarrier(wait);
  pressureBeforeLookup(wait);
  discardedBudget(wait);
  flushBeforeDiscard(wait);
  deletedWorker(wait);
  deletionBeforeHint(wait);
  deletedRecovery(wait);
  wrongShard(wait);
  isolatedStreams(wait);
  delayedTrim(wait);
  canceledNotice(wait);
  retryAcrossPages(wait);
  manyStreams(wait);
  largeChunks(wait);
  coldPaths(wait);
  recordLimits(wait);
  expiredLease(wait);
  leaseDuringReplyCheck(wait);
  independentReplies(wait);
  replayLease(wait);
  admitInOrder(wait);
  provenPrefix(wait);
  firstRecordAfterRestart(wait);
  proofDurability(wait);
  hintsBeforeLogs(wait);
  schedules(wait);
  facetSchedules(wait);
  scanSchedules(wait);
  restartDuringSecondTrim(wait);
  restartAfterLostTrimReply(wait);
  deletedFacetOnFinish(wait);
  deletedFacetOnSilence(wait);
  deletedFacetReadFails(wait);
  predecessorListings(wait);
  sameFacetNumber(wait);
  unverifiedFullImage(wait);
  verifiedSizeChange(wait);
  settledFacetAcrossRestart(wait);
  closedDuringSettlement(wait);
  markAfterVerification(wait);
  facetMarkOnEveryPage(wait);
  publishedPastPredecessor(wait);
  proofDuringVerification(wait);
  deletionAfterNoticeDuringRead(wait);
  coveredDuringVerification(wait);
  coveredDuringMark(wait);
  deletionDuringMark(wait);
  facetWorkerCharge(wait);
  predecessorReadCounts(wait);
  predecessorTriggers(wait);
  admittedThroughFencedWrite(wait);
  markReplyAcrossTerms(wait);
  closedAcrossRestart(wait);
  deletionDuringDeparture(wait);
  coveredDuringMarkRead(wait);
  closedFacetBeforeFirstPage(wait);
  releaseEarlierScope(wait);
  partialOriginal(wait);
  earlierPartner(wait);
  snapshotConflict(wait);
  samePartnerNewTerm(wait, false);
  samePartnerNewTerm(wait, true);
  ineligibleNames(wait);
  lateFileBeyondCut(wait);
  prunedCutDuringVerification(wait);
  snapshotBeforeCut(wait);
  linkedPredecessorCut(wait);
  repeatedCut(wait);
  gapBeforeCut(wait);
  overlapBeforeCut(wait);
  cyclingListing(wait);
  deletionDuringClosedCheck(wait);
  admittedAcrossEviction(wait);
  unclosedAcrossRestart(wait);
  noticeBeforeFirstAppend(wait);
}
