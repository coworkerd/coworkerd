#include "owner-publication.h"
#include "owner-files.h"
#include "support.h"

#include <condition_variable>
#include <mutex>
#include <thread>

namespace coworkerd::data {
namespace {

// One job per staging permit. Workers receive immutable pins and owned
// scratch only. Cancellation drops a queued job or lets a running read
// finish with its permit still held, without touching the LOG owner.
class StagingWorkers {
public:
  explicit StagingWorkers(unsigned count) {
    try {
      for (unsigned i = 0; i < count; ++i) threads.emplace_back([this] { run(); });
    } catch (...) {
      stop();
      throw;
    }
  }
  ~StagingWorkers() { stop(); }

  static StagingWorkers& instance() {
    // Each active scratch permit can have one job in flight.
    static StagingWorkers workers(4);
    return workers;
  }

  void dispose(std::function<void()> work) {
    {
      std::lock_guard guard(lock);
      queue.emplace_front([work = std::move(work)] {
        KJ_IF_SOME(error, kj::runCatchingExceptions([&] { work(); })) {
          KJ_LOG(ERROR, "failed to dispose cancelled upload scratch", error);
        }
      });
    }
    changed.notify_one();
  }

  kj::Promise<void> submit(std::function<void()> work) {
    auto pair = kj::newPromiseAndCrossThreadFulfiller<void>();
    {
      std::lock_guard guard(lock);
      queue.emplace_back([work = std::move(work), done = kj::mv(pair.fulfiller)]() mutable {
        if (!done->isWaiting()) return;
        auto failure = kj::runCatchingExceptions([&] { work(); });
        work = {};
        KJ_IF_SOME(error, failure) {
          done->reject(kj::mv(error));
        } else {
          done->fulfill();
        }
      });
    }
    changed.notify_one();
    return kj::mv(pair.promise);
  }

private:
  std::mutex lock;
  std::condition_variable changed;
  bool stopping = false;
  std::deque<kj::Function<void()>> queue;
  std::vector<std::thread> threads;

  void run() {
    for (;;) {
      std::unique_lock guard(lock);
      changed.wait(guard, [&] { return stopping || !queue.empty(); });
      if (queue.empty()) return;
      auto job = kj::mv(queue.front());
      queue.pop_front();
      guard.unlock();
      job();
    }
  }

  void stop() {
    {
      std::lock_guard guard(lock);
      stopping = true;
    }
    changed.notify_all();
    for (auto& worker: threads) worker.join();
  }
};

}  // namespace

kj::Promise<void> OwnerPublication::packLogs(std::function<void()> work) {
  // Packing must progress while all compaction slots wait on scratch.
  static StagingWorkers encoders(2);
  return encoders.submit(std::move(work));
}

kj::Promise<void> OwnerPublication::stage(std::function<void()> work) {
  return StagingWorkers::instance().submit(std::move(work));
}

UploadSource::Dispose OwnerPublication::disposeScratch() const {
  return [](std::function<void()> work) { StagingWorkers::instance().dispose(std::move(work)); };
}

PublicationReceipts::PublicationReceipts(const VerifiedHistory& history, Term serving,
    state::Bucket bucket, Member owner, std::weak_ptr<const Member> epoch,
    std::function<bool()> current, Lookup lookup, RunReplay run)
    : db(history.database()), scope{std::move(bucket), std::move(owner), serving},
      epoch(std::move(epoch)), current(std::move(current)), lookup(std::move(lookup)),
      run(std::move(run)), base(history.plan().through) {
  auto registered = this->epoch.lock();
  KJ_REQUIRE(bool(registered) && *registered == scope.owner && this->current && this->lookup && this->run &&
      verifiedPosition(history).term <= serving, "unrelated publication binding");
}

void PublicationReceipts::published(const OwnerCoverage& proof, const OwnerEvidence& saved) {
  const auto& key = proof.accepted;
  const auto& file = key.file;
  if (closing || epoch.expired() || !current() || key.database != db || file.term != scope.serving ||
      file.kind == File::CUT || !file.start || file.start - 1 > proof.previous ||
      proof.previous < base || proof.previous >= file.end || saved.database != db ||
      saved.term != scope.serving || !saved.registered || saved.settled ||
      saved.published != file.end || saved.exposed < file.end ||
      (accepted && file.end <= accepted->file.end)) return;
  accepted = key;
  changed();
}

void PublicationReceipts::recorded(WalCursor wal, PublicationPoint point) {
  const auto& tip = wal.tip;
  const auto& image = point.image;
  if (closing || epoch.expired() || !current() || image.database != db || image.term != scope.serving ||
      image.through <= base || image.through != tip.through || image.pageSize != tip.pageSize ||
      point.checksum != wal.checksum) return;
  if (cursor) {
    const auto& old = cursor->tip;
    if (old.storageId != tip.storageId || old.openId != tip.openId || old.through > tip.through) return;
    if (old.through == tip.through && (!old.frames || tip.frames || tip.end != decltype(tip.end){} ||
        old.pageSize != tip.pageSize || pages != image.pageCount || cursor->checksum != wal.checksum)) return;
  }
  pages = image.pageCount;
  cursor = std::move(wal);
  changed();
}

void PublicationReceipts::changed() {
  // Keep just the newest evidence on each side. Once either advances,
  // a late read can no longer replace the receipt, even at the same commit.
  attempt.reset();
  if (running || !accepted || !cursor || accepted->file.end != cursor->tip.through) return;
  running = true;
  tasks.add(verify());
}

kj::Promise<void> PublicationReceipts::verify() {
  KJ_DEFER(running = false);
  // Never overlap requests on the published-cursor worker. If a newer
  // pair arrived during I/O, start it after the previous reply settles.
  while (!epoch.expired() && current() && accepted->file.end == cursor->tip.through) {
    attempt = std::make_shared<const Database>(db);
    ReplayJob job{db, scope.serving, scope.owner, epoch, attempt};
    try {
      auto name = key(*accepted);
      auto listing = co_await lookup(name);
      if (!job.current() || !current()) continue;
      if (listing.objects.empty()) break;
      auto& item = listing.objects.front();
      if (item.key != name || !item.size || item.etag.empty()) break;
      auto& tip = cursor->tip;
      job.position = scope;
      job.position->save = LocalCheckpoint{{scope.serving, tip.through, cursor->checksum},
          VerifiedEndpoint{*accepted, std::move(item.etag), item.size, cursor->checksum, tip.pageSize, pages}};
      job.publishedCursor = cursor;
      co_await run(std::make_shared<const ReplayJob>(std::move(job)));
    } catch (const kj::Exception&) {
      // Supersession cancels the previous attempt on the worker. An
      // unavailable hint costs a replay, never a publication or a credit.
      if (attempt) KJ_LOG(WARNING, "skipping active publication receipt");
    }
    if (attempt) break;
  }
  attempt.reset();
}

void PublicationReceipts::taskFailed(kj::Exception&&) {
  attempt.reset();
  KJ_LOG(WARNING, "skipping publication receipt after owner check failed");
}

kj::Promise<void> PublicationReceipts::drain() {
  closing = true;
  if (!emptied || *emptiedDone) {
    auto done = emptiedDone = std::make_shared<bool>(false);
    emptied.emplace(tasks.onEmpty().then([done] { *done = true; }).fork());
  }
  return emptied->addBranch();
}

PublicationRanges::PublicationRanges(const kj::Directory& ownerRecords, Database database, Term epoch)
    : directory(ownerRecords), db(std::move(database)), term(epoch),
      name(ownerStem(db, term) + ".ranges") {}

std::vector<FileKey> PublicationRanges::read(uint64_t exposed) const {
  std::vector<FileKey> result;
  KJ_IF_SOME(file, directory.tryOpenFile(kj::Path::parse(name.c_str()))) {
    // Bound allocation before reading a damaged index. The longest
    // relative name is a log with two 16-digit positions.
    auto line = fileName({File::SMALL_LOG, 1, 1, term}).size() + 1;
    auto size = file->stat().size;
    KJ_REQUIRE(size > name.size() + 65 && size <= name.size() + 65 + MAX_PLANNING_RECORDS * line);
    std::string bytes(size, 0);
    KJ_REQUIRE(file->read(0, kj::arrayPtr(bytes.data(), bytes.size()).asBytes()) == size);
    auto body = std::string_view(bytes).substr(0, size - 64);
    KJ_REQUIRE(body.starts_with(name + "\n") && sha256Hex(body) == std::string_view(bytes).substr(size - 64));
    body.remove_prefix(name.size() + 1);
    std::string_view previous;
    while (!body.empty()) {
      auto end = body.find('\n');
      KJ_REQUIRE(end != body.npos && result.size() < MAX_PLANNING_RECORDS);
      auto entry = body.substr(0, end);
      auto parsed = parseFileName(entry);
      KJ_REQUIRE(previous < entry && parsed && parsed->term == term &&
          parsed->kind != File::CUT && parsed->end <= exposed, "invalid owner coverage");
      result.push_back({db, *parsed});
      previous = entry;
      body.remove_prefix(end + 1);
    }
  }
  return result;
}

void PublicationRanges::save(std::span<const FileKey> ranges) const {
  auto body = name + "\n";
  for (auto& accepted: ranges) body += fileName(accepted.file) + "\n";
  body += sha256Hex(body);
  auto next = directory.replaceFile(kj::Path::parse(name.c_str()), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  next->get().writeAll(kj::arrayPtr(body.data(), body.size()).asBytes());
  next->get().sync();
  next->commit();
  directory.sync();
}

void PublicationRanges::remove() {
  directory.tryRemove(kj::Path::parse(name.c_str()));
  directory.sync();
}

std::vector<FileKey> PublicationRanges::restore() {
  // A previous process can have died between rename and directory
  // sync, for either the journal or the index. Stabilize both names
  // before trusting an advance or pruning its only independent proof.
  directory.sync();
  auto saved = RecoveryJournal(directory, db, term).read();
  try {
    if (saved.settled || !saved.registered || saved.published >= saved.exposed) {
      if (directory.exists(kj::Path::parse(name.c_str()))) remove();
      return {};
    }
    auto ranges = read(saved.exposed);
    // A stop after the journal sync can leave the old index behind.
    if (std::erase_if(ranges, [&](auto& item) { return item.file.end <= saved.published; })) {
      if (ranges.empty()) remove();
      else save(ranges);
    }
    return ranges;
  } catch (const kj::Exception&) {
    // Never return a partial list or let an unreadable optional index
    // block replay. The complete retained suffix stays charged.
    KJ_LOG(WARNING, "ignoring unavailable owner coverage index");
    return {};
  }
}

void PublicationRanges::record(FileKey accepted) {
  (void)key(accepted);
  auto& file = accepted.file;
  auto saved = RecoveryJournal(directory, db, term).read();
  KJ_REQUIRE(accepted.database == db && file.term == term && file.kind != File::CUT &&
      saved.registered && file.end <= (saved.settled ? saved.settled : saved.exposed),
      "unrelated owner coverage");
  if (saved.settled || file.end <= saved.published) {
    // The journal rename may be visible after a failed directory sync.
    // Retry that sync before the caller can release this charge.
    directory.sync();
    return;
  }
  // Never use restart's empty fallback as the basis for a replacement.
  // Fold pruning and insertion into one write. A failed read or write
  // leaves this answer charged and cannot displace earlier credits.
  auto ranges = read(saved.exposed);
  if (std::erase_if(ranges, [&](auto& item) { return item.file.end <= saved.published; })) {
    directory.sync();
  }
  auto at = std::ranges::lower_bound(ranges, fileName(file), {}, [](auto& item) { return fileName(item.file); });
  if (at == ranges.end() || *at != accepted) {
    KJ_REQUIRE(ranges.size() < MAX_PLANNING_RECORDS, "owner coverage index full");
    ranges.insert(at, std::move(accepted));
  }
  // A duplicate may retry a failed directory sync.
  save(ranges);
}

}  // namespace coworkerd::data
