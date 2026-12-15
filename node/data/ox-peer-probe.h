#pragma once

// Only linked into the disposable-bucket worker. One peer process, one
// guarded root commit. The node has no fixture protocol or test listener.
#include "data-peer.h"

#include <kj/filesystem.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

namespace coworkerd::data::probe {

inline const Member partner{"second", 2};

class Receipt final: public PartnerIO {
public:
  Receipt(Database db, Term term, const kj::Directory& directory)
      : db(std::move(db)), term(term), directory(directory) {}

  bool complete() const { return number && notified; }
  bool diskFull() const override { return false; }
  bool membershipValid() const override { return true; }
  PartnerNamespace namespaceState(std::string_view ns) const override {
    KJ_REQUIRE(ns == db.object.namespaceId);
    return {PartnerNamespace::REGISTERED, 1};
  }
  bool acceptsRecord(rpc::Append::Reader part) const override {
    return part.getTotalBytes() <= (64u << 20);
  }
  kj::Promise<void> appendAndFlush(const Commit& commit, bool prefix, uint64_t) override {
    KJ_REQUIRE(commit.database == db && commit.term == term && prefix && !number && commit.number);
    save("partner.frames", commit.payload.frames);
    number = commit.number;
    before = commit.preChecksum;
    after = commit.postChecksum;
    return kj::READY_NOW;
  }
  std::optional<PartnerRecovery> lookup(const PartnerPosition&) const override {
    if (!number) return {};
    return progress();
  }
  RecoveryPage recover(const std::optional<PartnerScope>&, std::string, uint32_t) const override {
    if (!number || notified) return {};
    return {{progress()}, {}};
  }
  kj::Promise<PartnerRecovery> trim(PartnerPosition pos, bool notice, uint64_t) override {
    KJ_REQUIRE(number && pos.database == db && pos.shard == 0 && pos.term == term);
    if (notice) {
      KJ_REQUIRE(pos.through == number);
      if (!notified) {
        save("partner.notice", std::to_string(number) + " " + std::to_string(after));
        notified = true;
      }
    } else {
      KJ_REQUIRE(pos.through == number - 1);
    }
    return progress();
  }

  // The writer must obtain one real partner vote and then publish the
  // small log. No takeover, independent upload or restart in this case.
  bool admissionClosed() const override { return false; }
  bool fenced(const Shard&, Term) const override { return false; }
  kj::Promise<void> discardDeleted(PartnerPosition) override { KJ_UNREACHABLE; }
  kj::Promise<void> settleFailedAppend(PartnerPosition) override { KJ_UNREACHABLE; }
  kj::Promise<void> closeAdmissionAndFlush() override { KJ_UNREACHABLE; }
  kj::Promise<void> fenceAndFlush(Shard, Term) override { KJ_UNREACHABLE; }
  Commit readCommit(const PartnerPosition&) const override { KJ_UNREACHABLE; }
  kj::Promise<void> ensureHint(AlarmHint) override { KJ_UNREACHABLE; }
  kj::Promise<void> createSmallLog(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<PartnerPage> uploadedFor(Shard, Term, std::string, uint32_t) override { KJ_UNREACHABLE; }

private:
  Database db;
  Term term;
  const kj::Directory& directory;
  uint64_t number = 0, before = 0, after = 0;
  bool notified = false;

  PartnerRecovery progress() const {
    PartnerPosition pos{db, 0, term, number};
    if (notified) return {pos, number, number, 0, 0, after};
    PartnerRecovery held{pos, number - 1, 0, number, number};
    if (number > 1) held.uploadedChecksum = before;
    return held;
  }

  void save(kj::StringPtr path, const std::string& bytes) {
    auto file = directory.openFile(kj::Path::parse(path), kj::WriteMode::CREATE);
    file->writeAll(kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
    file->sync();
    directory.sync();
  }
};

// Fork before creating an event loop. The child has no event pipe or
// storage client. Its registration is fixed by the isolated fixture.
inline void receive(int fd, const state::Bucket& bucket, const Database& db,
    const std::string& instance, Term term) {
  auto io = kj::setupAsyncIo();
  auto fs = kj::newDiskFilesystem();
  auto stream = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fd));
  Receipt disk(db, term, fs->getCurrent());
  PartnerLog log(partner.nodeId, disk, 30000, 68u << 20, ltx::codec());
  RpcMessageCounts messages;
  DataConnection binding{bucket, partner, {{"owner", bucket.clusterId, {}}, 1}, instance, {2, 2}, 1,
    [] { return true; }, [&](const PartnerPosition& pos) {
      return pos.database == db && pos.term == term && !pos.shard;
    }, [] { return 1; }, [](FinishRequest) -> kj::Promise<bool> { return false; }, {}, {}};
  serveDataPeer(*stream, messages, log, std::move(binding)).wait(io.waitScope);
  KJ_REQUIRE(disk.complete() && messages.received && messages.sent);
}

class PartnerProcess {
public:
  PartnerProcess(const state::Bucket& bucket, const Database& db, const std::string& instance, Term term) {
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
        receive(child.release(), bucket, db, instance, term);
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
