// Isolated worker for the cluster fixture. The parent owns the disposable
// bucket and the image directory. The node executable has no test channel.
#include "open-image.h"
#include "temporary-file.h"
#include "ox-write-probe.h"
#include "ox-partner-probe.h"
#include "owner-stream.h"
#include "owner-writes.h"
#include "bucket-terms.h"
#include "cached-position.h"
#include "upload-pruning.h"
#include "support.h"
#include "state/fresh-bucket.h"

#include <kj/async-io.h>
#include <algorithm>
#include <iostream>
#include <fstream>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

std::string line() {
  std::string value;
  KJ_REQUIRE(bool(std::getline(std::cin, value)) && !value.empty(), "test pipe closed");
  return value;
}

using probe::Disk;
using probe::Delivery;
using probe::GuardedWrite;

// Only the database scans of this one isolated open use this adapter.
// Capture the actual page before the opener filters unknown names.
struct ObservedListing {
  ObjectStore& objects;
  std::string response;

  auto get(std::string name) { return objects.get(std::move(name)); }
  auto createOnce(std::string name, std::string bytes) {
    return objects.createOnce(std::move(name), std::move(bytes));
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string cursor) {
    KJ_REQUIRE(response.empty(), "previous listing receipt not consumed");
    auto page = co_await objects.listPage(std::move(prefix), limit, cursor);
    auto first = page.objects.empty() ? std::string() : page.objects.front().key;
    auto last = page.objects.empty() ? std::string() : page.objects.back().key;
    response = ",\"storePage\":{\"requestCursor\":\"" + jsonEscape(cursor) +
        "\",\"nextToken\":\"" + jsonEscape(page.nextToken) +
        "\",\"firstKey\":\"" + jsonEscape(first) + "\",\"lastKey\":\"" + jsonEscape(last) +
        "\",\"count\":" + std::to_string(page.objects.size()) + ",\"success\":true}";
    co_return page;
  }
};

// Exercise the dormant DELETE branch only in the disposable native bucket.
// The real pruning code performs the replacement and term checks.
struct PruneSource final: UploadSource {
  ShardOpenings& holder;
  Disk& slot;
  Database db;
  std::function<kj::Promise<bool>(Term)> readLatest;

  PruneSource(ShardOpenings& holder, Disk& slot, Database db,
      std::function<kj::Promise<bool>(Term)> readLatest)
      : holder(holder), slot(slot), db(std::move(db)), readLatest(std::move(readLatest)) {
    cleanup.recordOnly = false;
  }
  bool cutAnswered(const Database& database, Term term) const override {
    return database == db && holder.cutAnswered(database, term);
  }
  bool leaseValid(Term term) const override {
    return slot.openAndLeased(term) && holder.owns(db, term);
  }
  kj::Promise<bool> latest(Term term) override { return readLatest(term); }
  uint64_t monotonicMs() const override { KJ_UNREACHABLE; }
  bool prefixInBucket(const Database&, Term, uint64_t) const override { KJ_UNREACHABLE; }
  kj::Promise<void> ensureHint(AlarmHint) override { KJ_UNREACHABLE; }
  void commits(const FileKey&, const std::function<void(const Commit&)>&) override { KJ_UNREACHABLE; }
  std::optional<std::string> localLog(const FileKey&) override { KJ_UNREACHABLE; }
  void cacheLog(const FileKey&, std::string) override { KJ_UNREACHABLE; }
  void evictLog(const FileKey&) override { KJ_UNREACHABLE; }
  uint64_t chainChecksum(const Database&, uint64_t) override { KJ_UNREACHABLE; }
  uint32_t chainPageSize(const Database&, uint64_t) override { KJ_UNREACHABLE; }
  void snapshot(const Database&, const Visit&) override { KJ_UNREACHABLE; }
  void published(const FileKey&) override { KJ_UNREACHABLE; }
  bool abandoned(const MultipartCandidate&) const override { KJ_UNREACHABLE; }
};

void run(uint32_t shardCount) {
  ObjectStoreConfig config;
  auto port = line();
  KJ_REQUIRE(port.find_first_not_of("0123456789") == std::string::npos);
  config.endpoint = "http://127.0.0.1:" + port;
  config.bucket = line();
  KJ_REQUIRE(config.bucket.starts_with("ox-"), "expected disposable test bucket");
  config.accessKey = line();
  config.secretKey = line();
  state::Bucket expected{std::stoull(line()), line()};
  auto ns = line(), object = line();
  Database db{{ns, object}, 0};
  Shard shard{ns, shardOf(object, shardCount)};
  auto instance = line();
  Term epoch{std::stoull(line())};
  auto action = line();
  bool orphan = action == "orphan";
  bool paired = action == "paired" || orphan;
  bool drain = action == "partner-drain";
  bool broken = action == "broken";
  bool persist = action == "persist";
  bool prune = action == "prune";
  KJ_REQUIRE(action == "open" || action == "write" || action == "guarded" || paired || drain || broken || persist || prune);
  std::optional<probe::PartnerProcess> partner;
  if (paired) partner.emplace(expected, db, instance, epoch, orphan);
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  ObjectStore objects(config, io.provider->getNetwork(), io.provider->getTimer());
  KJ_REQUIRE(expected.format == state::integration::FORMAT, "unexpected fixture bucket format");
  state::integration::SetupStore<ObjectStore> reader(objects);
  state::MemberFeatures member{drain ? probe::partner.nodeId : "owner", expected.clusterId, {}};
  auto check = [&]() -> kj::Promise<void> {
    auto access = drain ? state::Access::REWRITE : state::Access::READ;
    auto error = co_await state::integration::check(reader, access, member);
    KJ_REQUIRE(!error, "bucket identity or features changed at first open");
  };
  check().wait(wait);
  // One process per isolated recovery worker. A delayed receipt can only
  // block this worker. The parent associates the channel with one attempt.
  ObservedListing listing{objects, {}};
  unsigned next = 0;
  std::optional<WriteAttempt> attempt;
  auto observe = [&](OpenEvent event) -> kj::Promise<void> {
    auto id = std::to_string(++next);
    std::cout << "{\"operation\":\"" << event.operation << "\",\"receiptId\":\"" << id
              << "\",\"detail\":{\"instance\":\"" << jsonEscape(instance) << "\",\"term\":\""
              << epoch << "\",\"key\":\"" << jsonEscape(event.name) << "\",\"etag\":\""
              << jsonEscape(event.validator) << "\",\"offset\":\"" << event.offset
              << "\",\"size\":\"" << event.size << "\",\"through\":\"" << event.through
              << "\",\"preChecksum\":\"" << event.preChecksum << "\",\"postChecksum\":\""
              << event.postChecksum << "\",\"pageSize\":" << event.pageSize;
    if (event.operation == "listing") {
      KJ_REQUIRE(!listing.response.empty(), "missing store page");
      std::cout << std::exchange(listing.response, std::string{});
    }
    if (attempt) {
      std::cout << ",\"walOpen\":\"" << attempt->open << "\",\"walSequence\":\""
                << attempt->sequence << "\"";
    }
    std::cout << "}}"
              << std::endl;
    KJ_REQUIRE(line() == id, "foreign test receipt");
    co_return;
  };
  if (drain) {
    KJ_REQUIRE(instance == "other", "foreign partner recovery process");
    probe::drainPartner(db, shard, epoch, expected, objects, std::move(config), wait, check, observe);
    return;
  }

  Disk local;
  local.term = epoch;
  ShardOpenings holder(shard, shardCount, epoch);
  TermChecks checks{};
  checks.marker = check;
  checks.active = []() -> kj::Promise<bool> { return true; };
  checks.retired = [](std::string) -> kj::Promise<bool> { return false; };
  checks.live = [&] { return holder.owns(db, epoch); };
  BucketTerms<ObjectStore, TermCodecs> terms(objects, {expected.format}, shard, {"owner", 1}, checks);
  auto latest = [&](Term candidate) -> kj::Promise<bool> {
    auto latest = co_await terms.latest(shard);
    if (!latest || latest->number != candidate || latest->instance != instance ||
        latest->owner.nodeId != "owner" || latest->owner.nodeEpoch != 1) co_return false;
    co_return !(co_await terms.ended(shard, candidate));
  };
  KJ_REQUIRE(latest(epoch).wait(wait), "missing OPEN grant");
  BucketOpenStore store(listing, local, db, epoch, expected, latest, holder);

  OpenBoundary boundary(db, epoch, holder, local, check, observe);
  if (broken) {
    auto failure = kj::runCatchingExceptions([&] { boundary.select(store).wait(wait); });
    auto description = KJ_ASSERT_NONNULL(failure, "served a broken history").getDescription();
    KJ_REQUIRE(description.contains("cannot resolve database history"), "unexpected recovery failure");
    boundary.emit({"recovery-error", "cannot resolve database history"}).wait(wait);
    return;
  }
  auto directory = boundary.select(store).wait(wait);
  auto fs = kj::newDiskFilesystem();
  FileReplacement nextImage(fs->getCurrent(), kj::Path({"opened.sqlite"}), kj::WriteMode::CREATE);
  auto image = stageOpening(directory, db, boundary, objects, nextImage.get(), wait);
  auto point = verifiedPosition(image);
  if (persist) {
    const auto& plan = image.plan();
    KJ_REQUIRE(!plan.logs.empty() && image.boundary().has_value(), "missing verified persisted endpoint");
    FileKey file{db, plan.logs.back()};
    auto name = key(file);
    auto listed = std::ranges::find(directory.objects, name, &ListedObject::key);
    KJ_REQUIRE(listed != directory.objects.end());
    auto boot = CachedPosition::boot();
    KJ_REQUIRE(!boot.empty(), "missing native boot identity");
    CachedPosition cache{expected, {"owner", 1}, epoch, LocalCheckpoint{point,
        VerifiedEndpoint{file, listed->etag, listed->size, point.checksum,
          image.boundary()->pageSize, image.boundary()->pageCount}}};
    auto live = [&] { boundary.live(); };
    cache.run(fs->getCurrent(), db, boot, live);
    cache.save.reset();
    auto readBack = cache.run(fs->getCurrent(), db, boot, live);
    KJ_REQUIRE(readBack.has_value() && readBack->position == point && readBack->endpoint.has_value() &&
        readBack->endpoint->key == file && readBack->endpoint->etag == listed->etag);
    boundary.emit({"position-saved", name, listed->etag, 0, listed->size, point.through}).wait(wait);
  }
  local.save(point);
  if (prune) {
    // The selected snapshot covers one real small log. Feed only that log
    // as the victim page, retaining the complete captured cut and cover.
    File victim{File::SMALL_LOG, 1, 1, epoch};
    File cover{File::SNAPSHOT, 1, 1, epoch};
    const auto find = [&](File file) -> const ListedObject& {
      auto found = std::ranges::find(directory.objects, key(FileKey{db, file}), &ListedObject::key);
      KJ_REQUIRE(found != directory.objects.end(), "missing pruning witness");
      return *found;
    };
    const auto& listed = find(cover);
    CoverageState carry;
    carry.cutChain = directory.plan.cutChain;
    carry.snapshot = ListedFile{cover, listed.lastModifiedUnixMs, listed.pageDateUnixMs};
    KJ_REQUIRE(directory.plan.snapshot == cover && point.through == 1);
    auto adapter = makeUploadStore(objects, state::formatOnlyBody(expected.format));
    PruneSource source(holder, local, db, latest);
    bool paused = false, deleted = false;
    pruneUploads({db, epoch, 0, *adapter, source, bucketReadRules(), paused, deleted}, {find(victim)}, carry).wait(wait);
    auto reply = objects.get(key(FileKey{db, victim})).wait(wait);
    KJ_REQUIRE(reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey");
    boundary.emit({"covered-delete", key(FileKey{db, victim})}).wait(wait);
  }
  if (action != "open" && !persist && !prune) {
    auto record = terms.latest(shard).wait(wait);
    KJ_REQUIRE(record.has_value() && latest(epoch).wait(wait) && image.boundary());
    if (paired) {
      KJ_REQUIRE(record->partners == std::vector{probe::partner.nodeId} && record->confirmations == 1);
    } else {
      KJ_REQUIRE(record->partners.empty() && !record->confirmations);
    }
    auto prefix = *image.boundary();
    prefix.term = epoch;
    Delivery delivery(local, fs->getCurrent(), nextImage.get(),
        [&](OpenEvent event) { return boundary.emit(std::move(event)); }, {prefix, image.checksum()}, orphan);
    auto pinned = [&](const ltx::Page& visit) {
      auto lock = 0x40000000u / prefix.pageSize + 1;
      for (uint64_t n = 1; n <= prefix.pageCount; ++n) {
        if (n != lock) visit(n, delivery.oldPage(prefix.through, n));
      }
    };
    auto recovered = recoverImage(*local.position, prefix.pageSize, prefix.pageCount, pinned);
    auto budget = makeNodeUploadBudget();
    PublicationHooks hooks{};
    hooks.point = [&](uint64_t n) {
      KJ_REQUIRE(n == prefix.through);
      return delivery.prefix;
    };
    hooks.latest = latest;
    UploadPolicy policy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 68u << 20};
    std::optional<probe::Link> link;
    auto failed = kj::newPromiseAndFulfiller<Confirmation>();
    auto notification = kj::newPromiseAndFulfiller<void>();
    auto inherited = kj::newPromiseAndFulfiller<void>();
    std::shared_ptr<OwnerDelivery> outbound;
    std::shared_ptr<const Commit> orphaned;
    OwnerLog* log = nullptr;
    if (paired) {
      link.emplace(io, partner->takeSocket(), expected, *record);
      outbound = std::make_shared<OwnerDelivery>(db, *record, expected, OwnerDelivery::Hooks{
        [&](const std::string& name) -> kj::Promise<std::optional<PeerIdentity>> {
          co_return link->resolve(name);
        },
        [&](bool) { return delivery.openAndLeased(*record); },
        [&](std::shared_ptr<const OwnerTransfer> job) -> kj::Promise<TransferReply> {
          const auto* append = std::get_if<OwnerTransfer::Append>(&job->message);
          if (orphan && append) {
            KJ_REQUIRE(!orphaned);
            orphaned = append->record;
            co_await boundary.emit(probe::commitEvent("partner-send", *orphaned, job->target.registration.memberId));
          }
          auto reply = co_await link->transfer(job, [&] { return delivery.openAndLeased(*record); })
              .catch_([&](kj::Exception&& error) -> kj::Promise<TransferReply> {
            if (failed.fulfiller->isWaiting()) failed.fulfiller->reject(error.clone());
            return kj::mv(error);
          });
          const auto receivedAt = orphan && append ? probe::fixtureMonotonicNs() : 0;
          if (append) {
            if (reply.kind != TransferReply::CONFIRMED && failed.fulfiller->isWaiting()) {
              failed.fulfiller->reject(KJ_EXCEPTION(FAILED, "paired append did not confirm"));
            }
            if (orphan) {
              KJ_REQUIRE(reply.kind == TransferReply::CONFIRMED && reply.through == orphaned->number && reply.current());
              auto id = job->target.registration.memberId;
              {
                std::ofstream stamp("owner.ack-ns");
                stamp << receivedAt;
                stamp.close();
                KJ_REQUIRE(bool(stamp));
              }
              // The parent reads the peer's independently reopened journal bytes at this receipt.
              co_await boundary.emit(probe::commitEvent("partner-flush", *orphaned, id));
              co_await boundary.emit(probe::commitEvent("partner-ack", *orphaned, id));
            }
          }
          if (auto notice = std::get_if<PartnerPosition>(&job->message)) {
            KJ_REQUIRE(reply.kind == TransferReply::NONE);
            if (notice->through == prefix.through) {
              KJ_REQUIRE(notice->through + 1 == delivery.number);
              if (inherited.fulfiller->isWaiting()) inherited.fulfiller->fulfill();
            } else {
              KJ_REQUIRE(notice->through == delivery.number);
              notification.fulfiller->fulfill();
            }
          }
          co_return reply;
        },
        [&](std::string id, TransferReply::Kind kind, rpc::Position::Reader pos) {
          KJ_REQUIRE(log);
          if (kind == TransferReply::CONFIRMED) log->confirm(std::move(id), pos);
          else if (kind == TransferReply::RESUME) log->resume(std::move(id), pos);
        },
        [&]() -> kj::Promise<void> {
          if (inherited.fulfiller->isWaiting())
            inherited.fulfiller->reject(KJ_EXCEPTION(FAILED, "prefix failed"));
          if (notification.fulfiller->isWaiting())
            notification.fulfiller->reject(KJ_EXCEPTION(FAILED, "paired notice failed"));
          return kj::NEVER_DONE;
        }
      });
    }
    OwnerStream stream(image, *record, {}, holder, objects, expected, delivery, *budget,
        defaultPendingLimits(1000), policy, std::move(hooks), std::move(recovered), directory.objects,
        {}, {}, std::move(outbound));
    log = &stream.owner();
    boundary.serve(store, image).wait(wait);
    std::optional<GuardedWrite> guard;
    if (action == "guarded" || paired) {
      auto cut = holder.answeredCut(db);
      KJ_REQUIRE(cut.has_value());
      guard.emplace(image, FileKey{db, *cut}, holder, stream, policy, wait);
      attempt = guard->request.attempt;
      boundary.emit({"admission-before"}).wait(wait);
      KJ_REQUIRE(latest(epoch).wait(wait));
      auto refused = guard->writes.propose(guard->request);
      KJ_REQUIRE(!refused, "WAL admission refused");
      boundary.emit({"admission-granted"}).wait(wait);
      KJ_REQUIRE(latest(epoch).wait(wait) && guard->writes.live(*attempt));
      boundary.emit({"admission-live"}).wait(wait);
      guard->settle();
      boundary.emit({"local-commit", {}, {}, 0, 0, guard->history.current().through}).wait(wait);
    }
    auto frames = fs->getCurrent().openFile(kj::Path({"next.frames"}))->readAllBytes();
    CommitFrames payload{2000, prefix.pageSize,
        std::string(reinterpret_cast<const char*>(frames.begin()), frames.size())};
    auto ticket = guard
        ? guard->writes.take(*attempt, guard->request.firstFrame, payload.pageSize, payload.frames)
        : std::get<Ticket>(stream.owner().reserve(delivery.recordBytes(payload)));
    // The fixture has exactly one attempt and no retry clock. Surface
    // a transport refusal immediately instead of hanging on the timer.
    auto answer = stream.owner().append(std::move(ticket), std::move(payload), 1000)
        .exclusiveJoin(kj::mv(failed.promise)).wait(wait);
    KJ_REQUIRE(answer == Confirmation::CONFIRMED);
    if (guard) {
      KJ_REQUIRE(guard->history.confirmed(db, epoch, delivery.number));
      guard->sizes.sizeChanged(guard->history);
    }
    if (orphan) {
      KJ_REQUIRE(bool(orphaned) && orphaned->number == delivery.number);
      boundary.emit(probe::commitEvent("confirmed", *orphaned)).wait(wait);
    } else {
      boundary.emit({"confirmed", {}, {}, 0, 0, delivery.number}).wait(wait);
    }
    if (orphan) {
      // End this owner and the peer after the client's confirmation.
      // Only the inherited prefix may have been advertised.
      inherited.promise.wait(wait);
      KJ_REQUIRE(stream.owner().unuploaded(0, 1).size() == 1);
    } else {
      FileKey file{db, {File::SMALL_LOG, delivery.number, delivery.number, epoch}};
      stream.publish(file, [&](OpenEvent event) { return boundary.emit(std::move(event)); }).wait(wait);
      KJ_REQUIRE(stream.owner().unuploaded(0, 1).empty());
      if (paired) notification.promise.wait(wait);
    }
  } else {
    boundary.serve(store, image).wait(wait);
  }
  if (partner) partner->finish();
  KJ_REQUIRE(local.served);
  nextImage.commit();
}
}  // namespace

int main(int argc, char** argv) {
  try {
    KJ_REQUIRE(argc <= 2, "expected an optional shard count");
    uint64_t shardCount = 1;
    if (argc == 2) {
      std::string_view value(argv[1]);
      KJ_REQUIRE(!value.empty() && value.find_first_not_of("0123456789") == std::string_view::npos);
      shardCount = std::stoull(argv[1]);
      KJ_REQUIRE(shardCount > 0 && shardCount <= UINT32_MAX);
    }
    run(static_cast<uint32_t>(shardCount));
  } catch (const kj::Exception& error) {
    auto name = std::string_view(error.getFile());
    std::cerr << "isolated first open failed at " << name.substr(name.find_last_of('/') + 1)
              << " line " << error.getLine() << std::endl;
    return 1;
  } catch (...) {
    // Do not log input, request headers or the staged database.
    std::cerr << "isolated first open failed" << std::endl;
    return 1;
  }
}
