#include "node-admission.h"

#include <kj/io.h>

#include <algorithm>
#include <charconv>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace coworkerd::catalog {
namespace {

using Registration = state::NodeRegistration;

bool instanceId(std::string_view id) {
  return id.size() == 32 && id.find_first_not_of("0123456789abcdef") == id.npos;
}

std::string readLocal(int fd, size_t limit) {
  struct stat info;
  KJ_SYSCALL(::fstat(fd, &info));
  KJ_REQUIRE(S_ISREG(info.st_mode) && info.st_size > 0 && uint64_t(info.st_size) <= limit,
      "invalid node identity file");
  std::string bytes(info.st_size, '\0');
  ssize_t n;
  KJ_SYSCALL(n = ::read(fd, bytes.data(), bytes.size()));
  KJ_REQUIRE(n == info.st_size, "short node identity read");
  return bytes;
}

// Hold the never-replaced cluster binding open for the full lifetime of
// this membership. A successor cannot get the same directory meanwhile.
// This local lock does not establish feature or retirement exclusion.
class History {
public:
  History(const std::filesystem::path& directory, const std::string& cluster, const std::string& node)
      : header(cluster + "\n" + node + "\n") {
    int fd;
    KJ_SYSCALL(fd = ::open(directory.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
    root = kj::AutoCloseFd(fd);
    constexpr int flags = O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
    KJ_SYSCALL(fd = ::openat(root, "cluster-id", flags));
    lock = kj::AutoCloseFd(fd);
    KJ_SYSCALL(::flock(lock, LOCK_EX | LOCK_NB));
    KJ_REQUIRE(readLocal(lock, 32) == cluster, "wrong cluster binding");
    fd = ::openat(root, "node-registration", flags);
    if (fd < 0) {
      KJ_REQUIRE(errno == ENOENT, "cannot read node registration", errno);
      return;
    }
    saved = read(fd, node);
  }

  bool archived(const Registration& id) const {
    int fd = ::openat(root, archiveName(id).c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) {
      KJ_REQUIRE(errno == ENOENT, "cannot read old node identity");
      return false;
    }
    auto entries = read(fd, id.nodeId);
    return std::ranges::find(entries, id) != entries.end();
  }

private:
  static std::string archiveName(const Registration& id) {
    return "node-registration." + std::to_string(id.epoch);
  }

  std::vector<Registration> read(int fd, const std::string& node) const {
    kj::AutoCloseFd file(fd);
    std::vector<Registration> rows;
    auto bytes = readLocal(fd, header.size() + 2 * (20 + 1 + 32 + 1));
    KJ_REQUIRE(bytes.starts_with(header), "node registration belongs to another directory identity");
    std::string_view rest(bytes);
    rest.remove_prefix(header.size());
    do {
      uint64_t epoch;
      const auto end = rest.data() + rest.size();
      auto [at, error] = std::from_chars(rest.data(), end, epoch);
      KJ_REQUIRE(error == std::errc{} && epoch && rest.front() != '0' && end - at >= 34 &&
          *at == ' ' && at[33] == '\n' && rows.size() < 2 &&
          (rows.empty() || epoch > rows.back().epoch), "invalid node registration history");
      std::string instance(at + 1, 32);
      KJ_REQUIRE(instanceId(instance), "invalid saved instance");
      rows.push_back({node, std::move(instance), epoch});
      rest.remove_prefix(at + 34 - rest.data());
    } while (!rest.empty());
    return rows;
  }

  // A sole holder may restart more than once before recovering its old
  // term. Keep the exact winning tuple addressable without a disk scan.
  // Linking the existing snapshot also covers a crash before replacement.
  void preserve(const Registration& id) {
    if (::linkat(root, "node-registration", root, archiveName(id).c_str(), 0) != 0) {
      KJ_REQUIRE(errno == EEXIST && archived(id), "conflicting old node registration");
    }
    KJ_SYSCALL(::fsync(root));
  }

public:
  // Keep the previous confirmed tuple until a newer one actually wins.
  // A refused or interrupted attempt must not evict that evidence.
  void save(const std::optional<Registration>& previous, const Registration& next) {
    std::vector<Registration> updated;
    if (previous && *previous != next) {
      preserve(*previous);
      updated.push_back(*previous);
    }
    updated.push_back(next);
    std::string bytes = header;
    for (auto& entry: updated) bytes += std::to_string(entry.epoch) + " " + entry.instance + "\n";
    constexpr auto temp = "node-registration.next";
    if (::unlinkat(root, temp, 0) != 0) {
      KJ_REQUIRE(errno == ENOENT, "cannot discard interrupted preparation");
    }
    int fd;
    KJ_SYSCALL(fd = ::openat(root, temp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
    kj::AutoCloseFd file(fd);
    ssize_t n;
    KJ_SYSCALL(n = ::write(fd, bytes.data(), bytes.size()));
    KJ_REQUIRE(n == static_cast<ssize_t>(bytes.size()), "short node registration write");
    KJ_SYSCALL(::fsync(fd));
    KJ_SYSCALL(::renameat(root, temp, root, "node-registration"));
    KJ_SYSCALL(::fsync(root));
    saved.swap(updated);
  }

  int directory() const { return root.get(); }
  kj::AutoCloseFd keepLock() const {
    int fd;
    KJ_SYSCALL(fd = ::fcntl(lock, F_DUPFD_CLOEXEC, 0));
    return kj::AutoCloseFd(fd);
  }
  std::vector<Registration> saved;

private:
  const std::string header;
  kj::AutoCloseFd root, lock;
};

class Evidence;

class Session final: private state::NodeDirectory, private RegistrationWindow<ObjectStore> {
public:
  Session(const std::filesystem::path& directory, state::Bucket expected,
      state::MemberFeatures local, std::string instance, data::VoluntaryDepartureStore& departures,
      RegistrationWindow<ObjectStore>& window, std::function<bool()> owns, std::function<void()> stop)
      : expected(std::move(expected)), local(std::move(local)), instance(std::move(instance)),
        departures(departures), window(window), owns(std::move(owns)), stop(std::move(stop)) {
    KJ_REQUIRE(this->expected.format == state::integration::FORMAT && instanceId(this->expected.clusterId) &&
        state::sameCluster(this->expected, this->local) && this->local.role == state::MemberFeatures::NODE &&
        nodeIdName(this->local.memberId) && instanceId(this->instance) && this->owns && this->stop,
        "invalid membership binding");
    history = std::make_unique<History>(directory, this->expected.clusterId, this->local.memberId);
  }

  kj::Promise<bool> activate(ObjectStore& client, MemberRecord record, kj::Timer& timer, uint32_t delay) {
    if (attempt || !matches(record) || !owned()) co_return false;
    if (!objects) {
      objects = &client;
      retirements = data::makeRetirementStore(client, expected.format);
      gate.emplace(local.memberId, instance, *retirements, static_cast<state::NodeDirectory&>(*this), departures);
    }
    if (&client != objects || record.epoch < proposed) co_return false;
    // Membership only requests a new epoch after closing the previous
    // lease. A failed replacement must never restore the gate's old epoch.
    proposed = record.epoch;
    try {
      auto replay = window.prepare(client, history->directory(), expected, local, record, history->saved);
      if (pending && !replay) co_return false;
      if (replay) {
        KJ_REQUIRE(!history->saved.empty(), "pending registration lacks a proposal");
        const auto& prior = history->saved.back();
        pending = true;
        record.nodeId = prior.nodeId;
        record.instance = prior.instance;
        record.epoch = prior.epoch;
      } else if (record.epoch <= replayed) {
        co_return false;
      }
      attempt = Registration{record.nodeId, record.instance, record.epoch};
      KJ_DEFER(attempt.reset());
      using Publisher = EpochPublisher<ObjectStore>;
      const bool verify = confirmed && confirmed->epoch == record.epoch;
      // A retry must agree with the original create even if both the
      // caller's record and the read-back have changed in the same way.
      if (verify && !replay) {
        KJ_REQUIRE(memberRecordJson(*confirmed) == memberRecordJson(record), "changed registration candidate");
      }
      auto mode = replay ? Publisher::Mode::REPLAY :
          verify ? Publisher::Mode::VERIFY : Publisher::Mode::CREATE;
      Publisher publisher(client, *this, expected, local, record, timer, delay, [this] { halt(); },
          mode, replay ? *replay : std::string{});
      if (replay) {
        // A new permission for the old create can settle it, never grant
        // its epoch. A separate gate keeps it out of the live lease.
        data::NodeRegistrationGate recovery(local.memberId, record.instance, *retirements, *this, departures);
        replaying = &*replay;
        KJ_DEFER(replaying = nullptr);
        KJ_DEFER(if (publisher.confirmed()) replayed = record.epoch);
        co_await recovery.registerAndActivateEpoch(record.epoch, publisher);
        if (recovery.stoppedForGood()) halt();
        co_return false;
      }
      KJ_DEFER(if (publisher.confirmed() && !verify) confirmed = std::move(record));
      bool ok = co_await gate->registerAndActivateEpoch(record.epoch, publisher);
      if (gate->stoppedForGood()) halt();
      co_return ok && current(record);
    } catch (const kj::Exception& error) {
      if (!isStorageFailure(error)) halt();
      throw;
    }
  }

  std::optional<StoppedEpoch> consumeRestart(const std::string& boot) {
    StoppedEpoch prior{};
    if (!history->saved.empty()) {
      const auto& row = history->saved.back();
      prior = {expected.clusterId, row.nodeId, row.instance, row.epoch};
    }
    if (RestartExit::consume(history->directory(), prior.bytes(boot))) return prior;
    return {};
  }

  kj::AutoCloseFd keepLock() const { return history->keepLock(); }
  bool skip(uint64_t epoch) const { return epoch && epoch == replayed; }

  bool current(const MemberRecord& record) const {
    return matches(record) && record.epoch == proposed && gate && gate->activeEpoch() == record.epoch && owned();
  }

private:
  friend class Evidence;
  const state::Bucket expected;
  const state::MemberFeatures local;
  const std::string instance;
  data::VoluntaryDepartureStore& departures;
  RegistrationWindow<ObjectStore>& window;
  std::function<bool()> owns;
  std::function<void()> stop;
  uint64_t proposed = 0, replayed = 0;
  const std::string* replaying = nullptr;
  bool pending = false;
  mutable bool stopped = false;
  std::unique_ptr<History> history;
  ObjectStore* objects = nullptr;
  std::unique_ptr<data::RetirementStore> retirements;
  std::optional<data::NodeRegistrationGate> gate;
  std::optional<Registration> attempt, latest;
  std::optional<MemberRecord> confirmed;

  void halt() const {
    if (!std::exchange(stopped, true)) stop();
  }
  bool owned() const {
    if (!stopped && !owns()) halt();
    return !stopped;
  }
  bool matches(const MemberRecord& record) const {
    return record.nodeId == local.memberId && record.instance == instance && record.epoch;
  }

  bool heldFor(const ObjectStore& client, const state::Bucket& bucket,
      const state::MemberFeatures& member, const Registration& id) const override {
    return attempt == id && owned() && window.heldFor(client, bucket, member, id);
  }
  bool begin() override {
    if (!window.begin()) return false;
    pending = true;
    return true;
  }
  void settled() override {
    window.settled();
    pending = false;
  }

  std::optional<std::string> boundNodeId() const override {
    if (history->saved.empty()) return {};
    return local.memberId;
  }
  bool recorded(const Registration& id) const override {
    return std::ranges::find(history->saved, id) != history->saved.end();
  }
  kj::Promise<bool> retired(std::string node) override {
    return retirements->retired(std::move(node));
  }
  kj::Promise<std::optional<Registration>> newest(std::string node) override {
    latest = co_await readNewest(std::move(node), true);
    co_return latest;
  }

  kj::Promise<std::optional<Registration>> readNewest(std::string node, bool preparing = false) {
    const auto prefix = state::memberEpochsPrefix(node);
    ListingProgress progress(ListingProgress::Scope::INCREMENTAL);
    uint64_t epoch = 0;
    std::string token;
    do {
      auto page = co_await objects->listPage(prefix, 1000, std::move(token));
      progress.advance(page.nextToken);
      requireStorage(page.commonPrefixes.empty(), "incomplete registration listing");
      for (auto& entry: page.objects) {
        requireStorage(entry.key.starts_with(prefix), "foreign registration entry");
        auto parsed = state::parseKey(entry.key);
        if (parsed) {
          auto id = std::get_if<state::MemberKey>(&*parsed);
          if (id && id->kind == state::MemberKey::REGISTRATION) epoch = std::max(epoch, id->epoch);
        }
      }
      token = std::move(page.nextToken);
    } while (!token.empty());
    if (!epoch) {
      KJ_REQUIRE(!latest && history->saved.size() < 2, "confirmed registration disappeared");
      co_return std::nullopt;
    }
    KJ_REQUIRE(!latest || epoch >= latest->epoch, "newest registration went backwards");
    auto found = std::ranges::find(history->saved, epoch, &Registration::epoch);
    KJ_REQUIRE(found != history->saved.end(), "newest registration missing from node directory");
    // An observation can overlap a replacement. Never retain a vector
    // iterator across the GET or update the preparing gate from a reader.
    auto candidate = *found;
    auto response = co_await objects->get(state::key(state::MemberKey{node, epoch, state::MemberKey::REGISTRATION}));
    requireStorage(response.status == 200, "cannot verify newest registration");
    // A verified winner ends the request immediately. Only the gate
    // may settle it, never a concurrent directory observer. The same
    // bytes allow a fresh proposal, a different winner stops this node.
    if (replaying && attempt == candidate && preparing) {
      if (pending && owned()) {
        settled();
        if (response.bytes == *replaying) replayed = candidate.epoch;
      }
      KJ_REQUIRE(response.bytes == *replaying, "another registration won the pending epoch");
    }
    auto member = state::decodeNodeRegistration(response.bytes, candidate);
    KJ_REQUIRE(member.has_value() && state::sameCluster(expected, *member), "node registration identity changed");
    co_return candidate;
  }
  kj::Promise<bool> bindAndFlush(Registration next) override {
    if (!heldFor(*objects, expected, local, next)) co_return false;
    // The gate's read may already have settled the request. Otherwise
    // the pending hard link must keep naming this very snapshot.
    if (replaying) co_return pending && recorded(next);
    // Verification cannot replace the snapshot or prepare a new write.
    if (confirmed && confirmed->epoch == next.epoch) co_return latest == next && recorded(next);
    history->save(latest, next);
    co_return true;
  }
  bool activateIfCurrent(const Registration& id) override {
    return !replaying && latest == id && heldFor(*objects, expected, local, id);
  }
};

// Restrict data recovery to evidence for the same currently active
// process. An older registration can prove disk continuity without
// reactivating that epoch or publishing another one.
class Evidence final: public state::NodeDirectory {
public:
  explicit Evidence(std::shared_ptr<Session> session): session(std::move(session)) {}

  std::optional<std::string> boundNodeId() const override {
    if (!active()) return {};
    return session->boundNodeId();
  }
  bool recorded(const Registration& id) const override {
    return active() && id.nodeId == session->local.memberId && id.epoch && id.epoch <= session->proposed &&
        (session->recorded(id) || session->history->archived(id));
  }
  kj::Promise<std::optional<Registration>> newest(std::string node) override {
    const auto epoch = checked(node);
    std::optional<Registration> found;
    try {
      found = co_await session->readNewest(node);
    } catch (const kj::Exception& error) {
      // A late observation from a previous epoch cannot stop its
      // successor. A transport outage withholds proof for this use.
      if (!isStorageFailure(error) && active() && session->proposed == epoch) session->halt();
      throw;
    }
    KJ_REQUIRE(checked(node) == epoch, "node epoch changed during lookup");
    co_return found;
  }
  kj::Promise<bool> retired(std::string node) override {
    const auto epoch = checked(node);
    if (co_await session->retired(node)) {
      session->halt();
      co_return true;
    }
    KJ_REQUIRE(checked(node) == epoch, "node epoch changed during retirement check");
    co_return false;
  }
  kj::Promise<bool> bindAndFlush(Registration) override { co_return false; }
  bool activateIfCurrent(const Registration& id) override {
    return active() && id.nodeId == session->local.memberId &&
        id.instance == session->instance && id.epoch == session->proposed;
  }

private:
  std::shared_ptr<Session> session;
  bool active() const {
    return !session->attempt && session->gate && session->gate->activeEpoch() == session->proposed &&
        session->owned();
  }
  uint64_t checked(const std::string& node) const {
    KJ_REQUIRE(node == session->local.memberId && active(), "no active directory for node");
    return session->proposed;
  }
};

}  // namespace

NodeAdmission nodeAdmission(std::filesystem::path directory, state::Bucket expected,
    state::MemberFeatures local, std::string instance, data::VoluntaryDepartureStore& departures,
    RegistrationWindow<ObjectStore>& window, std::function<bool()> owns, std::function<void()> stop, std::string boot) {
  auto session = std::make_shared<Session>(directory, std::move(expected), std::move(local),
      std::move(instance), departures, window, std::move(owns), std::move(stop));
  Membership::EpochAdmission hooks{
    [session](ObjectStore& client, MemberRecord record, kj::Timer& timer, uint32_t delay) {
      return session->activate(client, std::move(record), timer, delay).attach(kj::cp(session));
    },
    [session](const MemberRecord& record) { return session->current(record); },
    [session](uint64_t epoch) { return session->skip(epoch); },
    session->consumeRestart(boot)
  };
  return {std::move(hooks), std::make_shared<Evidence>(session), [session] { return session->keepLock(); }};
}

}  // namespace coworkerd::catalog
