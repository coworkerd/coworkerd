// Isolated worker for the cluster fixture. The parent owns the disposable
// bucket and the image directory. The node executable has no test channel.
#include "open-image.h"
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

struct Disk final: LocalDatabase {
  Term term{};
  std::optional<File> intent, answered;
  std::optional<LocalPosition> position;
  bool served = false;
  bool openAndLeased(Term expected) const override { return expected == term; }
  std::optional<File> sentCut(Term expected) const override {
    KJ_REQUIRE(expected == term);
    return intent;
  }
  void rememberCut(File file) override {
    KJ_REQUIRE(!intent || *intent == file);
    intent = file;
  }
  void acknowledgeCut(File file) override {
    KJ_REQUIRE(intent == file);
    answered = file;
  }
  bool continuousSinceCut() const override { return answered.has_value(); }
  std::optional<LocalPosition> recorded() override { return position; }
  bool truncateAndVerify(LocalPosition) override { return false; }
  void reset() override { KJ_FAIL_REQUIRE("unexpected prior image"); }
  kj::Promise<Verification> apply(FileKey, const ltx::Codec&) override {
    KJ_FAIL_REQUIRE("the staged worker owns certificate and page verification");
  }
  void save(LocalPosition value) override { position = value; }
  void serve() override {
    KJ_REQUIRE(position.has_value() && position->term == term && answered && !served);
    served = true;
  }
};

// One actual kernel delivery in the isolated fixture. The
// frame copy is private to the case and never goes on the event pipe.
struct Delivery final: OwnerIO {
  Disk& local;
  const kj::Directory& directory;
  const kj::File& image;
  OpenBoundary& open;
  PublicationPoint prefix;
  uint64_t number = 0, before = 0, after = 0;

  Delivery(Disk& local, const kj::Directory& directory, const kj::File& image,
      OpenBoundary& open, PublicationPoint prefix)
      : local(local), directory(directory), image(image), open(open), prefix(std::move(prefix)) {}

  uint64_t recordBytes(const CommitFrames& data) const override { return data.frames.size(); }
  bool openAndLeased(const TermRecord& record) const override {
    return local.openAndLeased({WRITE_GENERATION, record.number});
  }
  uint64_t monotonicMs() const override { return 1; }
  kj::Promise<void> waitUntil(uint64_t) override { return kj::NEVER_DONE; }
  kj::Promise<void> flush(const Commit& commit) override {
    KJ_REQUIRE(commit.database == prefix.image.database && commit.term == local.term);
    number = commit.number;
    before = commit.preChecksum;
    after = commit.postChecksum;
    co_await open.emit({"commit", {}, {}, 0, 0, number, before, after, commit.payload.pageSize});
    auto copy = directory.openFile(kj::Path({"delivered.frames"}), kj::WriteMode::CREATE);
    copy->writeAll(kj::arrayPtr(commit.payload.frames.data(), commit.payload.frames.size()).asBytes());
    copy->sync();
    directory.sync();
  }
  std::string oldPage(uint64_t through, uint32_t page) override {
    KJ_REQUIRE(through == prefix.image.through && page && page <= prefix.image.pageCount);
    std::string bytes(prefix.image.pageSize, 0);
    auto buffer = kj::arrayPtr(reinterpret_cast<kj::byte*>(bytes.data()), bytes.size());
    KJ_REQUIRE(image.read(uint64_t(page - 1) * bytes.size(), buffer) == bytes.size());
    return bytes;
  }
  kj::Promise<void> ensureFacet(Database, Term) override { KJ_UNREACHABLE; }
  AppendSender* sender = nullptr;
  std::optional<kj::Promise<void>>* notification = nullptr;
  kj::Promise<void> send(std::string peer, const Commit& commit, bool prefixInBucket) override {
    KJ_REQUIRE(sender != nullptr);
    return sender->send(std::move(peer), commit, prefixInBucket);
  }
  void uploaded(std::string peer, const Database& db, Term term, uint64_t n) override {
    KJ_REQUIRE(sender != nullptr && notification != nullptr && n == number);
    notification->emplace(sender->uploaded(std::move(peer), db, term, n).eagerlyEvaluate(nullptr));
  }
};

// A guarded test starts the writer separately. Its synchronous WAL
// callback waits for the exact admission-live receipt. Only the test
// worker exchanges files in the case directory.
struct GuardedWrite {
  GrowthAccount growth;
  SizeHistory history;
  ObjectSize sizes;
  OwnerWrites writes;
  KernelWrite request{};

  GuardedWrite(const VerifiedHistory& image, const FileKey& cut, ShardOpenings& holder,
      OwnerStream& stream, const UploadPolicy& policy, kj::WaitScope& wait)
      : history(coldSize(image, cut, cut.file.term, 4096)),
        sizes(cut.database.object, cut.file.term, "fixture", hooks(holder)),
        writes(history, sizes, growth, stream.owner(),
            PublicationPolicy(ltxBlockEncoder(policy.singleRequestBytes)),
            [](uint64_t frames) { return frames; }) {
    growth.bindNamespace(cut.database.object.namespaceId, "fixture");
    sizes.prepare().wait(wait);
    // The complete inventory installs cold balances. Move only this
    // database to the resident ledger before admitting the writer.
    growth.reopenEvictedDatabase(cut.database, history.current().charge()->currentBytes);
    auto& db = request.database;
    auto& id = request.attempt;
    std::ifstream in("next.offer");
    in >> db.object.namespaceId >> db.object.objectId >> db.number >> id.open >> id.sequence
       >> request.pageSize >> request.previousPageCount >> request.finalPageCount
       >> request.firstFrame >> request.frameCount;
    KJ_REQUIRE(bool(in) && db == cut.database, "foreign WAL proposal");
  }

  ObjectSizeHooks hooks(ShardOpenings& holder) {
    ObjectSizeHooks h;
    h.current = [this, &holder](auto&, Term term, auto) {
      return holder.owns(history.current().database, term);
    };
    // This fixture provisions only the root and never creates facets.
    h.facets = [](Object) -> kj::Promise<std::vector<Database>> { return std::vector<Database>{}; };
    h.local = [this](auto&) { return std::vector{history.current()}; };
    h.coldVersion = [this](auto& ns) { return growth.coldVersion(ns); };
    h.install = [this](auto& object, auto, auto, auto charges) {
      KJ_REQUIRE(charges.size() == 1 && charges.contains(0));
      growth.loadVerifiedObject(object, {{0, charges.at(0).currentBytes}});
    };
    h.update = [this](auto& db, auto charge) {
      return growth.databaseBytes(db) == charge.currentBytes;
    };
    return h;
  }

  void settle() {
    enum class Outcome { COMMITTED, ROLLED_BACK, RECOVERY_REQUIRED };
    std::ifstream in("next.result");
    WriteAttempt id{};
    std::string result;
    in >> id.open >> id.sequence >> result;
    KJ_REQUIRE(bool(in) && id == request.attempt, "wrong WAL settlement");
    auto outcome = result == "committed" ? Outcome::COMMITTED :
        result == "rolled-back" ? Outcome::ROLLED_BACK : Outcome::RECOVERY_REQUIRED;
    KJ_REQUIRE(writes.settle(id, outcome) && outcome == Outcome::COMMITTED);
  }
};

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
    Delivery delivery(local, fs->getCurrent(), nextImage->get(), boundary, {prefix, image.checksum()});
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
    kj::Own<kj::AsyncIoStream> socket;
    std::optional<CoarseTwoPartyClient> client;
    std::optional<AppendSender> sender;
    std::optional<kj::Promise<void>> notification;
    OwnerStream stream(image, *record, {}, holder, objects, expected, delivery, *budget,
        defaultPendingLimits(1000), policy, std::move(hooks), std::move(recovered), directory.objects);
    if (paired) {
      socket = io.lowLevelProvider->wrapSocketFd(partner->takeSocket());
      client.emplace(*socket);
      sender.emplace(*record, expected, AppendSender::Hooks{
        [&](std::string id) -> kj::Promise<AppendSender::Peer> {
          KJ_REQUIRE(id == probe::partner.nodeId);
          return AppendSender::Peer{{{id, expected.clusterId, {}}, probe::partner.nodeEpoch},
              client->bootstrap().castAs<rpc::DataPeer>(), {2, 2}};
        },
        [&](const TermRecord& owner, const Member& target) {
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
