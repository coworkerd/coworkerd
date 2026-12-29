#include "append-transfer.h"

#include <kj/debug.h>

#include <algorithm>
#include <set>
#include <utility>

namespace coworkerd::data {

void writeDataPosition(rpc::Position::Builder out, const Database& database, uint32_t shard, Term term, uint64_t n) {
  auto scope = out.initShard();
  scope.setNamespaceId(database.object.namespaceId.c_str());
  scope.setShard(shard);
  scope.setTerm(term);
  auto db = out.initDatabase();
  db.setObjectId(database.object.objectId.c_str());
  db.setNumber(database.number);
  out.setCommit(n);
}

namespace {

PartnerPosition readPosition(rpc::Position::Reader position) {
  auto scope = position.getShard();
  auto ns = scope.getNamespaceId();
  auto db = position.getDatabase();
  auto object = db.getObjectId();
  KJ_REQUIRE(ns.size() == 64 && object.size() == 64, "invalid append identity");
  return {{{{ns.begin(), ns.size()}, {object.begin(), object.size()}}, db.getNumber()},
      scope.getShard(), scope.getTerm(), position.getCommit()};
}

bool sameStream(const PartnerPosition& position, const Commit& commit) {
  return position.database == commit.database && position.shard == commit.shard && position.term == commit.term;
}

}  // namespace

AppendSender::AppendSender(TermRecord owner, state::Bucket expected, Hooks hooks)
    : owner(std::move(owner)), expected(std::move(expected)), hooks(std::move(hooks)) {
  this->hooks.requireComplete();
}

void AppendSender::taskFailed(kj::Exception&& error) {
  KJ_LOG(ERROR, error);
}

kj::Promise<AppendSender::Channel> AppendSender::open(const std::string& partner) {
  KJ_REQUIRE(std::find(owner.partners.begin(), owner.partners.end(), partner) != owner.partners.end(),
      "unrecorded partner");
  auto peer = co_await hooks.connect(partner);
  KJ_REQUIRE(peer.generations.compatible(), "incompatible data log peer");
  KJ_REQUIRE(peer.identity.matches(expected, partner), "wrong append session");
  Member member{partner, peer.identity.epoch};
  KJ_REQUIRE(hooks.current(owner, member) && peer.current && peer.current(), "expired append session");
  auto call = peer.client.openDataLogRequest();
  auto sender = call.initOwner();
  sender.setNodeId(owner.owner.nodeId.c_str());
  sender.setNodeEpoch(owner.owner.nodeEpoch);
  sender.setInstance(owner.instance.c_str());
  sender.setDestinationEpoch(member.nodeEpoch);
  sender.setClusterId(expected.clusterId.c_str());
  auto opened = co_await call.send();
  KJ_REQUIRE(hooks.current(owner, member) && peer.current(), "expired data channel");
  co_return Channel{std::move(member), opened.getSink(), std::move(peer.current)};
}

kj::Promise<void> AppendSender::uploaded(std::string partner, Database db, Term term, uint64_t through) {
  KJ_REQUIRE(through && db.object.namespaceId == owner.shard.namespaceId &&
      validTerm(term) && term == owner.number, "unrelated bucket notice");
  auto channel = co_await open(partner);
  KJ_REQUIRE(hooks.current(owner, channel.member) && channel.current(), "expired upload notice");
  auto call = channel.sink.uploadedRequest();
  writeDataPosition(call.initThrough(), db, owner.shard.number, term, through);
  co_await call.send().ignoreResult();
}

kj::Promise<void> AppendSender::send(std::string partner, const Commit& commit, bool prefixInBucket) {
  auto& payload = commit.payload;
  KJ_REQUIRE(commit.number && !payload.frames.empty() && commit.shard == owner.shard.number &&
      owner.shard.namespaceId == commit.database.object.namespaceId &&
      validTerm(commit.term) && commit.term == owner.number, "unrelated commit");
  auto channel = co_await open(partner);
  auto& member = channel.member;
  auto& sink = channel.sink;
  auto frames = kj::arrayPtr(payload.frames.data(), payload.frames.size()).asBytes();
  size_t offset = 0;
  while (offset < frames.size()) {
    KJ_REQUIRE(hooks.current(owner, member) && channel.current(), "expired append session");
    // The wire limit applies to pieces. The owner already admitted the
    // entire record, including metadata, before SQLite committed.
    auto length = std::min<size_t>(4u << 20, frames.size() - offset);
    auto request = sink.appendRequest();
    auto part = request.initPart();
    writeDataPosition(part.initPosition(), commit.database, commit.shard, commit.term, commit.number);
    part.setUnixMs(payload.unixMs);
    part.setPreChecksum(commit.preChecksum);
    part.setPostChecksum(commit.postChecksum);
    part.setPageSize(payload.pageSize);
    part.setPrefixInBucket(prefixInBucket);
    part.setTotalBytes(frames.size());
    part.setOffset(offset);
    part.setFrames(frames.slice(offset, offset + length));
    offset += length;
    auto response = co_await request.send();
    KJ_REQUIRE(hooks.current(owner, member) && channel.current(), "expired append response");
    auto result = response.getResult();
    if (result.isPending()) continue;
    if (result.isRefused()) {
      if (result.getRefused() == DISK_FULL && hooks.diskFull) hooks.diskFull();
      co_return;
    }
    if (result.isResumeFrom()) {
      auto resume = result.getResumeFrom();
      KJ_REQUIRE(sameStream(readPosition(resume), commit) && resume.getCommit() < commit.number,
          "unrelated partner resume");
    } else {
      // The first piece can find a commit already in the bucket. Only a
      // cumulative position for this stream proves it, never PENDING.
      KJ_REQUIRE(result.isConfirmed(), "invalid append response");
      auto ack = result.getConfirmed();
      KJ_REQUIRE(sameStream(readPosition(ack), commit) && ack.getCommit() >= commit.number,
          "unrelated append confirmation");
    }

    // A gap reply can replace this very send while a retry is still
    // running. Keep the response and callback off its cancellation path.
    auto delivered = kj::newPromiseAndFulfiller<void>();
    deliveries.add(kj::evalLater([this, member = std::move(member), partner = std::move(partner),
        current = std::move(channel.current), response = kj::mv(response), done = kj::mv(delivered.fulfiller)]() mutable {
      if (!done->isWaiting()) return;
      if (done->rejectIfThrows([&] {
        KJ_REQUIRE(hooks.current(owner, member) && current(), "stale append reply");
        auto result = response.getResult();
        if (result.isResumeFrom()) hooks.resume(std::move(partner), result.getResumeFrom());
        else hooks.confirm(std::move(partner), result.getConfirmed());
      })) done->fulfill();
    }));
    co_await delivered.promise;
    co_return;
  }
}

struct AppendReceiver::Connection {
  Connection(Hooks hooks, Backend backend): hooks(std::move(hooks)), backend(std::move(backend)) {}
  Hooks hooks;
  Backend backend;
  std::set<std::shared_ptr<Input>> active;
  ~Connection() {
    for (auto& input: active) input->abandon();
  }
};

struct AppendReceiver::Sink final: rpc::DataLogSink::Server {
  explicit Sink(const std::shared_ptr<Connection>& connection)
      : session(connection), input(std::make_shared<Input>(connection->backend.begin())) {
    connection->active.insert(input);
  }
  ~Sink() noexcept(false) { close(); }

  // Disconnect can abandon a pending input while its flush callback is
  // outstanding. The callback retains the old input, never a recyclable
  // connection-local slot or a lookup by commit number.
  std::weak_ptr<Connection> session;
  std::shared_ptr<Input> input;
  bool started = false, busy = false;

  void close() {
    if (auto connection = session.lock(); connection && connection->active.erase(input)) {
      input->abandon();
    }
  }

  std::shared_ptr<Connection> current(const PartnerPosition& position) const {
    auto connection = session.lock();
    if (!connection || !connection->active.contains(input) || !connection->hooks.current(position)) return {};
    return connection;
  }

  kj::Promise<void> append(AppendContext context) override {
    KJ_REQUIRE(!busy, "concurrent pieces on one append sink");
    busy = true;
    bool more = false;
    KJ_DEFER({
      busy = false;
      if (!more) close();
    });
    auto part = context.getParams().getPart();
    auto position = readPosition(part.getPosition());
    auto total = part.getTotalBytes(), offset = part.getOffset();
    auto length = part.getFrames().size();
    auto connection = current(position);
    KJ_REQUIRE(connection != nullptr, "expired partner input");
    // A second start invalidates this sink, even if its prefix matches.
    // A tail cannot start a new attempt on a replacement connection.
    if ((started && offset == 0) || (!started && offset != 0)) {
      context.getResults().initResult().setRefused("invalid append start");
      co_return;
    }
    started = true;
    kj::Own<void> hold;
    if (connection->hooks.prepare) {
      auto ready = connection->hooks.prepare(position, length);
      connection.reset();
      hold = co_await ready;
      connection = current(position);
      KJ_REQUIRE(connection != nullptr, "withdrawn partner input");
    }
    auto pending = input->append(part, connection->hooks.nowMs());
    connection.reset();  // Do not keep a lost session alive across the flush.
    context.releaseParams();
    auto answer = co_await pending;
    bool admitted = true;
    if (answer.status == PartnerReply::FLUSHED || answer.status == PartnerReply::OUT_OF_ORDER) {
      auto source = current(position);
      if (source && source->hooks.admitted) {
        auto check = source->hooks.admitted(position, answer.status);
        source.reset();
        admitted = co_await check;
      }
    }
    auto result = context.getResults().initResult();
    if (!admitted || !current(position)) {
      result.setRefused("expired partner session");
    } else if (answer.status == PartnerReply::PENDING) {
      more = offset < total && length < total - offset;
      result.setPending();
    } else if (answer.status == PartnerReply::FLUSHED || answer.status == PartnerReply::OUT_OF_ORDER) {
      bool confirmed = answer.status == PartnerReply::FLUSHED;
      auto& reply = confirmed ? answer.cumulative : answer.resumeFrom;
      KJ_REQUIRE(reply.has_value() && reply->database == position.database && reply->shard == position.shard &&
          reply->term == position.term, "unrelated partner position");
      if (confirmed) {
        KJ_REQUIRE(reply->through >= position.through, "incomplete partner confirmation");
      } else {
        KJ_REQUIRE(reply->through < position.through, "invalid partner resume");
      }
      writeDataPosition(confirmed ? result.initConfirmed() : result.initResumeFrom(),
          reply->database, reply->shard, reply->term, reply->through);
    } else {
      result.setRefused(answer.status == PartnerReply::DISK_FULL ? DISK_FULL : "partner refused append"_kj);
    }
  }

  kj::Promise<void> uploaded(UploadedContext context) override {
    auto position = readPosition(context.getParams().getThrough());
    auto connection = current(position);
    KJ_REQUIRE(connection != nullptr, "expired upload notice");
    context.releaseParams();
    kj::Own<void> hold;
    if (connection->hooks.prepare) {
      auto ready = connection->hooks.prepare(position, std::nullopt);
      connection.reset();
      hold = co_await ready;
      connection = current(position);
      KJ_REQUIRE(connection != nullptr, "withdrawn upload notice");
    }
    auto pending = connection->backend.uploaded(position, connection->hooks.nowMs());
    connection.reset();
    co_await pending;
    KJ_REQUIRE(current(position) != nullptr, "expired upload reply");
  }
};

AppendReceiver::AppendReceiver(Hooks hooks, Backend backend)
    : connection(std::make_shared<Connection>(std::move(hooks), std::move(backend))) {
  connection->hooks.requireComplete();
}

rpc::DataLogSink::Client AppendReceiver::open(rpc::Sender::Reader sender) {
  KJ_REQUIRE(connection != nullptr, "disconnected data log session");
  auto& hooks = connection->hooks;
  auto id = sender.getNodeId(), cluster = sender.getClusterId();
  KJ_REQUIRE(hooks.owner.matches(hooks.expected, {id.begin(), id.size()}) &&
      sender.getNodeEpoch() == hooks.owner.epoch &&
      std::string_view(cluster.begin(), cluster.size()) == hooks.expected.clusterId,
      "unrelated data log sender");
  KJ_REQUIRE(hooks.generations.compatible() && hooks.accepts(sender), "incompatible data log peer");
  return kj::heap<Sink>(connection);
}

void AppendReceiver::disconnect() {
  connection.reset();
}

}  // namespace coworkerd::data
