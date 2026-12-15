// Isolated worker for the cluster fixture. The parent owns the disposable
// bucket and the image directory. The node executable has no test channel.
#include "open-image.h"
#include "ox-write-probe.h"
#include "ox-peer-probe.h"
#include "owner-stream.h"
#include "owner-writes.h"
#include "bucket-terms.h"
#include "support.h"
#include "state/fresh-bucket.h"

#include <kj/async-io.h>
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

void run() {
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
  Shard shard{ns, shardOf(object, 1)};
  auto instance = line();
  Term epoch{WRITE_GENERATION, std::stoull(line())};
  auto action = line();
  bool paired = action == "paired";
  KJ_REQUIRE(action == "open" || action == "write" || action == "guarded" || paired);
  std::optional<probe::PartnerProcess> partner;
  if (paired) partner.emplace(expected, db, instance, epoch);
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  ObjectStore objects(std::move(config), io.provider->getNetwork(), io.provider->getTimer());
  KJ_REQUIRE(expected.format == state::integration::FORMAT, "unexpected fixture bucket format");
  state::integration::SetupStore<ObjectStore> reader(objects);
  state::MemberFeatures member{"owner", expected.clusterId, {}};
  auto check = [&]() -> kj::Promise<void> {
    auto error = co_await state::integration::check(reader, state::Access::READ, member);
    KJ_REQUIRE(!error, "bucket identity or features changed at first open");
  };
  check().wait(wait);
  Disk local;
  local.term = epoch;
  ShardOpenings holder(shard, 1, epoch);
  TermChecks checks{};
  checks.marker = check;
  checks.live = [&] { return holder.owns(db, epoch); };
  BucketTerms<ObjectStore, TermCodecs> terms(objects, {expected.format}, shard, {"owner", 1}, checks);
  auto latest = [&](Term candidate) -> kj::Promise<bool> {
    auto latest = co_await terms.latest(shard);
    if (!latest || latest->number != candidate.number || latest->instance != instance ||
        latest->owner.nodeId != "owner" || latest->owner.nodeEpoch != 1) co_return false;
    if ((co_await terms.start(shard, candidate.number)) != Start::OPEN) co_return false;
    co_return !(co_await terms.release(shard, candidate.number));
  };
  KJ_REQUIRE(latest(epoch).wait(wait), "missing OPEN grant");
  BucketOpenStore store(objects, local, db, epoch, expected, latest, holder);

  // One process per isolated recovery worker. A delayed receipt can only
  // block this worker. The parent associates the channel with one attempt.
  unsigned next = 0;
  std::optional<WriteAttempt> attempt;
  auto observe = [&](OpenEvent event) -> kj::Promise<void> {
    auto id = std::to_string(++next);
    std::cout << "{\"operation\":\"" << event.operation << "\",\"receiptId\":\"" << id
              << "\",\"detail\":{\"instance\":\"" << jsonEscape(instance) << "\",\"term\":\""
              << epoch.number << "\",\"key\":\"" << jsonEscape(event.name) << "\",\"etag\":\""
              << jsonEscape(event.validator) << "\",\"offset\":\"" << event.offset
              << "\",\"size\":\"" << event.size << "\",\"through\":\"" << event.through
              << "\",\"preChecksum\":\"" << event.preChecksum << "\",\"postChecksum\":\""
              << event.postChecksum << "\",\"pageSize\":" << event.pageSize;
    if (attempt) {
      std::cout << ",\"walOpen\":\"" << attempt->open << "\",\"walSequence\":\""
                << attempt->sequence << "\"";
    }
    std::cout << "}}"
              << std::endl;
    KJ_REQUIRE(line() == id, "foreign test receipt");
    co_return;
  };
  OpenBoundary boundary(db, epoch, holder, local, check, observe);
  auto directory = boundary.select(store).wait(wait);
  auto fs = kj::newDiskFilesystem();
  auto nextImage = fs->getCurrent().replaceFile(kj::Path({"opened.sqlite"}), kj::WriteMode::CREATE);
  auto image = stageOpening(directory, db, boundary, objects, nextImage->get(), wait);
  local.save({epoch, image.plan().through, image.checksum()});
  if (action != "open") {
    auto record = terms.latest(shard).wait(wait);
    KJ_REQUIRE(record.has_value() && latest(epoch).wait(wait) && image.boundary());
    if (paired) {
      KJ_REQUIRE(record->partners == std::vector{probe::partner.nodeId} && record->confirmations == 1);
    } else {
      KJ_REQUIRE(record->partners.empty() && !record->confirmations);
    }
    auto prefix = *image.boundary();
    prefix.term = epoch;
    Delivery delivery(local, fs->getCurrent(), nextImage->get(),
        [&](OpenEvent event) { return boundary.emit(std::move(event)); }, {prefix, image.checksum()});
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
    std::optional<AppendSender> sender;
    std::optional<kj::Promise<void>> notification;
    OwnerStream stream(image, *record, {}, holder, objects, expected, delivery, *budget,
        defaultPendingLimits(1000), policy, std::move(hooks), std::move(recovered), directory.objects);
    if (paired) {
      link.emplace(io, partner->takeSocket(), expected, *record);
      sender.emplace(*record, expected, AppendSender::Hooks{
        [&](std::string id) { return link->connect(std::move(id)); },
        [&](const TermRecord& owner, const data::Member& target) {
          return owner == *record && target == probe::partner && delivery.openAndLeased(owner);
        },
        [&](std::string id, rpc::Position::Reader pos) { stream.owner().confirm(std::move(id), pos); },
        [&](std::string id, rpc::Position::Reader pos) { stream.owner().resume(std::move(id), pos); }
      });
      delivery.sender = &*sender;
      delivery.notification = &notification;
    }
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
    auto answer = stream.owner().append(std::move(ticket), std::move(payload), 1000).wait(wait);
    KJ_REQUIRE(answer == Confirmation::CONFIRMED);
    if (guard) {
      KJ_REQUIRE(guard->history.confirmed(db, epoch, delivery.number));
      guard->sizes.sizeChanged(guard->history);
    }
    boundary.emit({"confirmed", {}, {}, 0, 0, delivery.number}).wait(wait);
    FileKey file{db, {File::SMALL_LOG, delivery.number, delivery.number, epoch}};
    stream.publish(file, [&](OpenEvent event) { return boundary.emit(std::move(event)); }).wait(wait);
    KJ_REQUIRE(stream.owner().unuploaded(0, 1).empty());
    if (paired) {
      KJ_REQUIRE(notification.has_value());
      notification->wait(wait);
    }
  } else {
    boundary.serve(store, image).wait(wait);
  }
  if (partner) partner->finish();
  KJ_REQUIRE(local.served);
  nextImage->commit();
}
}  // namespace

int main() {
  try {
    run();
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
