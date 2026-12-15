#pragma once

// Only linked into the disposable-bucket worker. One peer process, one
// guarded root commit. The node has no fixture protocol or test listener.
#include "data-peer.h"
#include "node-sessions.h"
#include "partner-files.h"

#include <kj/filesystem.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

namespace coworkerd::data::probe {

inline const Member partner{"second", 2};

class Receipt: public PartnerIO {
public:
  Receipt(Database db, Term term, const kj::Directory& directory, const kj::Directory& journal)
      : db(std::move(db)), term(term), directory(directory), journal(journal), files(journal) {}

  bool complete(bool orphan) const {
    if (!number || prefix != number - 1 || notified == orphan) return false;
    auto stored = directory.openFile(kj::Path({"partner.prefix"}))->readAllText();
    PartnerFiles reopened(journal);
    auto row = reopened.lookup({db, 0, term, 0});
    if (stored != kj::str(number - 1) || !row || row->durable.through != number) return false;
    if (orphan) return row->uploadedThrough == prefix && row->notifiedThrough == prefix &&
        row->firstRetained == number && reopened.read(row->durable).postChecksum == after;
    return row->uploadedThrough == number && row->notifiedThrough == number &&
        row->uploadedChecksum == after && !row->firstRetained;
  }
  bool diskFull() const override { return false; }
  bool membershipValid() const override { return true; }
  PartnerNamespace namespaceState(std::string_view ns) const override {
    KJ_REQUIRE(ns == db.object.namespaceId);
    return {PartnerNamespace::REGISTERED, 1};
  }
  bool acceptsRecord(rpc::Append::Reader part) const override {
    return part.getTotalBytes() <= (64u << 20) - ownerRecordBytes(0);
  }
  kj::Promise<void> appendAndFlush(const Commit& commit, bool prefix, uint64_t now) override {
    KJ_REQUIRE(commit.database == db && commit.term == term && prefix && !number && commit.number);
    KJ_REQUIRE(!this->prefix || this->prefix == commit.number - 1);
    files.append(commit, prefix, now);
    // Rebuild from independent file handles while the owner upload
    // is still held. Only the recovered bytes reach the test witness.
    PartnerFiles reopened(journal);
    auto position = PartnerPosition{db, 0, term, commit.number};
    auto row = reopened.lookup(position);
    KJ_REQUIRE(row.has_value() && row->uploadedThrough == commit.number - 1 &&
        row->uploadedChecksum == commit.preChecksum && row->lastRetained == commit.number);
    save("partner.frames", reopened.read(position).payload.frames);
    number = commit.number;
    after = commit.postChecksum;
    return kj::READY_NOW;
  }
  std::optional<PartnerRecovery> lookup(const PartnerPosition& pos) const override {
    return files.lookup(pos);
  }
  RecoveryPage recover(const std::optional<PartnerScope>& scope, std::string cursor, uint32_t limit) const override {
    return files.recover(scope, std::move(cursor), limit);
  }
  kj::Promise<PartnerRecovery> trim(PartnerPosition pos, bool notice, uint64_t now) override {
    KJ_REQUIRE(pos.database == db && pos.shard == 0 && pos.term == term && pos.through);
    auto row = files.trim(pos, notice, now);
    // The recovered prefix notice can race the first append. Persist
    // it separately so it cannot impersonate the new upload.
    if (notice && (!number || pos.through == number - 1)) {
      KJ_REQUIRE(!prefix || prefix == pos.through);
      if (!prefix) save("partner.prefix", std::to_string(pos.through));
      prefix = pos.through;
    } else if (notice) {
      KJ_REQUIRE(pos.through == number);
      if (!notified) {
        save("partner.notice", std::to_string(number) + " " + std::to_string(after));
        notified = true;
      }
    } else {
      KJ_REQUIRE(number && pos.through == number - 1);
    }
    return row;
  }

  // This peer only receives appends and notices. A separate recovery
  // process can take over the journal after this connection closes.
  bool admissionClosed() const override { return files.admissionClosed(); }
  bool fenced(const Shard& shard, Term term) const override { return files.fenced(shard, term); }
  kj::Promise<void> discardDeleted(PartnerPosition) override { KJ_UNREACHABLE; }
  kj::Promise<void> settleFailedAppend(PartnerPosition) override {
    files.reload();
    return kj::READY_NOW;
  }
  kj::Promise<void> closeAdmissionAndFlush() override {
    files.closeAdmission();
    return kj::READY_NOW;
  }
  kj::Promise<void> fenceAndFlush(Shard shard, Term term) override {
    files.fence(shard, term);
    return kj::READY_NOW;
  }
  Commit readCommit(const PartnerPosition& pos) const override { return files.read(pos); }
  kj::Promise<void> ensureHint(AlarmHint) override { KJ_UNREACHABLE; }
  kj::Promise<void> createSmallLog(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<PartnerPage> uploadedFor(Shard shard, Term term, std::string cursor, uint32_t limit) override {
    return files.uploadedFor(std::move(shard), term, std::move(cursor), limit);
  }

protected:
  PartnerFiles& journalFiles() { return files; }

private:
  Database db;
  Term term;
  const kj::Directory& directory;
  const kj::Directory& journal;
  PartnerFiles files;
  uint64_t number = 0, after = 0, prefix = 0;
  bool notified = false;

  void save(kj::StringPtr path, const std::string& bytes) {
    auto file = directory.openFile(kj::Path::parse(path), kj::WriteMode::CREATE);
    file->writeAll(kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
    file->sync();
    directory.sync();
  }
};

// Only the address is substituted. The dialer still negotiates the
// durable-log CONNECT over the private socket inherited by the child.
class LocalNetwork final: public kj::Network {
public:
  explicit LocalNetwork(kj::Own<kj::AsyncIoStream> stream): stream(kj::mv(stream)) {}
  kj::Promise<kj::Own<kj::NetworkAddress>> parseAddress(kj::StringPtr text, unsigned) override {
    KJ_REQUIRE(text == "second");
    return kj::Own<kj::NetworkAddress>(kj::heap<Address>(*this));
  }
  kj::Own<kj::NetworkAddress> getSockaddr(const void*, unsigned) override { KJ_UNREACHABLE; }
  kj::Own<kj::Network> restrictPeers(kj::ArrayPtr<const kj::StringPtr>,
      kj::ArrayPtr<const kj::StringPtr>) override { KJ_UNREACHABLE; }

private:
  kj::Own<kj::AsyncIoStream> stream;
  struct Address final: kj::NetworkAddress {
    explicit Address(LocalNetwork& network): network(network) {}
    LocalNetwork& network;
    kj::Promise<kj::Own<kj::AsyncIoStream>> connect() override {
      KJ_REQUIRE(network.stream.get() != nullptr, "unexpected redial");
      return kj::mv(network.stream);
    }
    kj::Own<kj::ConnectionReceiver> listen() override { KJ_UNREACHABLE; }
    kj::Own<kj::NetworkAddress> clone() override { return kj::heap<Address>(network); }
    kj::String toString() override { return kj::str("second"); }
  };
};

class Link {
public:
  Link(kj::AsyncIoContext& io, kj::AutoCloseFd socket, const state::Bucket& expected, const TermRecord& open)
      : network(io.lowLevelProvider->wrapSocketFd(kj::mv(socket))), timer(io.provider->getTimer()),
        auth({}, open.owner.nodeId, timer), signer(auth, headers), clock(timer),
        epoch(std::make_shared<const Member>(open.owner)),
        remote{{partner.nodeId, expected.clusterId, {}}, partner.nodeEpoch},
        sessions(expected, open.owner, open.instance, {
          [this]() -> const MemberTable& { return table; },
          [this](auto id, auto address, auto identity) {
            return dial(std::move(id), std::move(address), std::move(identity));
          },
          [this](const std::string& id, const PeerSession& peer) {
            KJ_IF_SOME(saved, session) return id == partner.nodeId && &*saved == &peer;
            return false;
          },
          [this](const std::string&) -> PeerEvents& { return events; },
          [this, owner = open.owner.nodeId](const std::string& id) { return view.pair(owner, id); },
          [this, owner = open.owner] {
            auto it = table.members.find(owner.nodeId);
            return it != table.members.end() && it->second.epoch == std::to_string(owner.nodeEpoch);
          }
        }, [this](PeerEvent event) {
          KJ_REQUIRE(event.remote == partner);
          if (event.connected) ++connections;
        }, 2) {
    table.members[open.owner.nodeId] = {open.owner.nodeId, "first", std::to_string(open.owner.nodeEpoch),
        1, "active", 0, 0, 1, open.instance, 0, 2};
    table.members[partner.nodeId] = {partner.nodeId, "second", std::to_string(partner.nodeEpoch),
        1, "active", 0, 0, 1, "other", 0, 2};
    view = registrations.update(table);
  }

  PeerIdentity resolve(const std::string& id) const {
    KJ_REQUIRE(id == partner.nodeId);
    return remote;
  }

  kj::Promise<TransferReply> transfer(std::shared_ptr<const OwnerTransfer> job, std::function<bool()> held) {
    auto attempt = std::make_shared<const uint8_t>(0);
    TransferGate gate{epoch, registrations.pair(epoch->nodeId, partner.nodeId), attempt};
    auto reply = co_await sessions.transfer(std::move(job), gate, std::move(held));
    KJ_REQUIRE(connections == 1 && gate.current() && reply.current(), "lost paired socket");
    co_return reply;
  }

private:
  LocalNetwork network;
  kj::Timer& timer;
  kj::HttpHeaderTable headers;
  PeerAuth auth;
  DirectPeerAuthClient signer;
  PeerLivenessClock clock;
  RpcMessageCounts messages;
  MemberTable table;
  PeerRegistrations registrations;
  PeerRegistrations::View view;
  std::shared_ptr<const Member> epoch;
  PeerIdentity remote;
  kj::Maybe<kj::Rc<PeerSession>> session;
  kj::Maybe<kj::ForkedPromise<kj::Rc<PeerSession>>> connecting;
  PeerEvents events;
  unsigned connections = 0;
  NodeSessions sessions;

  kj::Promise<kj::Rc<PeerSession>> dial(std::string id, std::string address, std::string identity) {
    // Match DurableLogPeers::session. A recovered-prefix notice and
    // its first append share the pending CONNECT, never a sink.
    KJ_IF_SOME(saved, session) return saved.addRef();
    KJ_IF_SOME(pending, connecting) return pending.addBranch();
    connecting = open(std::move(id), std::move(address), std::move(identity)).fork();
    return KJ_ASSERT_NONNULL(connecting).addBranch();
  }

  kj::Promise<kj::Rc<PeerSession>> open(std::string id, std::string address, std::string identity) {
    auto result = co_await dialPeerSession(network, timer, headers, signer, {}, PEER_PURPOSE_DURABLE_LOG,
        0, messages, std::move(id), std::move(address), std::move(identity), 1);
    result->watchDisconnect(clock, [this] { events.lost(); });
    session = result.addRef();
    co_return kj::mv(result);
  }
};

struct Service final: kj::HttpService {
  Service(const kj::HttpHeaderTable& headers, RpcMessageCounts& messages, PartnerLog& log,
      DataConnection binding)
      : headers(headers), messages(messages), log(log), binding(std::move(binding)) {}
  const kj::HttpHeaderTable& headers;
  RpcMessageCounts& messages;
  PartnerLog& log;
  DataConnection binding;
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response&) override { KJ_UNREACHABLE; }
  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& request,
      kj::AsyncIoStream& stream, ConnectResponse& response, kj::HttpConnectSettings) override {
    KJ_REQUIRE(host == "coworkerd-peer" && peerHeader(request, "x-coworkerd-peer-protocol") == "2" &&
        peerHeader(request, "x-coworkerd-peer-purpose") == PEER_PURPOSE_DURABLE_LOG);
    kj::HttpHeaders accepted(headers);
    accepted.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
    response.accept(200, "OK", accepted);
    return serveDataPeer(stream, messages, log, std::move(binding));
  }
};

// Fork before creating an event loop. The child has no event pipe or
// storage client. Its registration is fixed by the isolated fixture.
inline void receive(int fd, const state::Bucket& bucket, const Database& db,
    const std::string& instance, Term term, bool orphan) {
  auto io = kj::setupAsyncIo();
  auto fs = kj::newDiskFilesystem();
  auto stream = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fd));
  const auto& directory = fs->getCurrent();
  auto journal = directory.openSubdir(kj::Path({"partner-records"}), kj::WriteMode::CREATE);
  directory.sync();
  Receipt disk(db, term, directory, *journal);
  PartnerLog log(partner.nodeId, disk, 30000, 68u << 20, ltx::codec());
  RpcMessageCounts messages;
  DataConnection binding{bucket, partner, {{"owner", bucket.clusterId, {}}, 1}, instance, {2, 2}, 1,
    [] { return true; }, [&](const PartnerPosition& pos) {
      return pos.database == db && pos.term == term && !pos.shard;
    }, [] { return 1; }, [](FinishRequest) -> kj::Promise<bool> { return false; }, {}, [] {}};
  kj::HttpHeaderTable headers;
  Service service(headers, messages, log, std::move(binding));
  kj::HttpServer server(io.provider->getTimer(), headers, service);
  server.listenHttp(kj::mv(stream)).wait(io.waitScope);
  KJ_REQUIRE(disk.complete(orphan) && messages.received && messages.sent);
}

class PartnerProcess {
public:
  PartnerProcess(const state::Bucket& bucket, const Database& db, const std::string& instance,
      Term term, bool orphan) {
    int pair[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
    kj::AutoCloseFd child(pair[1]);
    parent = kj::AutoCloseFd(pair[0]);
    KJ_SYSCALL(pid = fork());
    if (!pid) {
      close(pair[0]);
      close(STDIN_FILENO);
      close(STDOUT_FILENO);
      try {
        receive(child.release(), bucket, db, instance, term, orphan);
        _exit(0);
      } catch (...) {
        _exit(1);
      }
    }
  }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerProcess);

  kj::AutoCloseFd takeSocket() { return kj::mv(parent); }

  ~PartnerProcess() noexcept {
    // An early refusal, including the initial marker check, can close
    // the pipe without a commit. Preserve the worker's original error.
    if (pid > 0) {
      kj::runCatchingExceptions([&] { parent = nullptr; });
      kj::runCatchingExceptions([&] { KJ_SYSCALL(waitpid(pid, nullptr, 0)); });
    }
  }

  void finish() {
    KJ_REQUIRE(parent.get() < 0);

    int status;
    KJ_SYSCALL(waitpid(pid, &status, 0));
    pid = 0;
    KJ_REQUIRE(WIFEXITED(status) && WEXITSTATUS(status) == 0, "partner worker failed");
  }

private:
  kj::AutoCloseFd parent;
  pid_t pid;
};

}  // namespace coworkerd::data::probe
