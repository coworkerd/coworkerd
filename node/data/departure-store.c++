#include "departure-store.h"
#include "state/fresh-bucket.h"
#include "support.h"

#include <kj/filesystem.h>
#include <kj/io.h>

#include <algorithm>
#include <charconv>
#include <fcntl.h>
#include <sys/file.h>

namespace coworkerd::data {
namespace {

using State = VoluntaryDepartureState;

unsigned flags(const State& s) {
  return unsigned(s.departureIntentPersisted) | (unsigned(s.partnerAppendsClosed) << 1) |
      (unsigned(s.ownerAdmissionClosed) << 2) | (unsigned(s.retirementDispatched) << 3);
}

std::string encode(const std::string& header, const State& s) {
  KJ_REQUIRE(!s.retirementDispatched || s.readyForRetirement(), "unfinished retirement");
  std::string body = header;
  auto number = [&](uint64_t n) { body += std::to_string(n) + '\n'; };
  number(flags(s));
  for (auto ids: {&s.unsettledAdmittedAppends, &s.pendingLiveUploads, &s.retainedDeletedDatabases}) {
    number(ids->size());
    for (auto& id: *ids) {
      KJ_REQUIRE(!id.empty(), "empty departure obligation");
      number(id.size());
      body += id;
    }
  }
  number(s.liveOwnedShards.size());
  for (auto& shard: s.liveOwnedShards) {
    (void)namespacePrefix(shard.namespaceId);
    body += shard.namespaceId;
    number(shard.number);
  }
  return body + sha256Hex(body);
}

State decode(const std::string& header, std::string_view input) {
  KJ_REQUIRE(input.starts_with(header) && input.size() >= header.size() + 64, "wrong departure identity");
  auto body = input.substr(0, input.size() - 64);
  KJ_REQUIRE(sha256Hex(body) == input.substr(body.size()), "damaged departure state");
  body.remove_prefix(header.size());
  auto number = [&]() {
    uint64_t n;
    auto end = body.data() + body.size();
    auto [next, ec] = std::from_chars(body.data(), end, n);
    KJ_REQUIRE(ec == std::errc{} && next != end && *next == '\n' &&
        (next == body.data() + 1 || body.front() != '0'), "invalid departure number");
    body.remove_prefix(next + 1 - body.data());
    return n;
  };
  auto take = [&](uint64_t size) {
    KJ_REQUIRE(size && size <= body.size(), "invalid departure identifier");
    std::string id(body.substr(0, size));
    body.remove_prefix(size);
    return id;
  };
  auto bits = number();
  KJ_REQUIRE(bits < 16, "unknown departure flags");
  State s;
  s.departureIntentPersisted = bits & 1;
  s.partnerAppendsClosed = bits & 2;
  s.ownerAdmissionClosed = bits & 4;
  s.retirementDispatched = bits & 8;
  for (auto ids: {&s.unsettledAdmittedAppends, &s.pendingLiveUploads, &s.retainedDeletedDatabases}) {
    for (auto n = number(); n; --n) {
      auto id = take(number());
      KJ_REQUIRE(ids->empty() || id > *ids->rbegin(), "unordered departure entries");
      ids->insert(ids->end(), std::move(id));
    }
  }
  for (auto n = number(); n; --n) {
    auto id = take(64);
    (void)namespacePrefix(id);
    auto shard = number();
    KJ_REQUIRE(shard <= UINT32_MAX);
    Shard key{std::move(id), uint32_t(shard)};
    KJ_REQUIRE(s.liveOwnedShards.empty() || ShardLess{}(*s.liveOwnedShards.rbegin(), key),
        "unordered departure shards");
    s.liveOwnedShards.insert(s.liveOwnedShards.end(), std::move(key));
  }
  KJ_REQUIRE(body.empty() && (!s.retirementDispatched || s.readyForRetirement()), "invalid departure state");
  return s;
}

// These are metadata transactions at startup and permanent departure.
// Never yield between reading, calling the CONTROL transform and syncing
// the replacement. The directory lock also excludes a second instance.
class LocalDeparture final: public VoluntaryDepartureStore {
public:
  LocalDeparture(kj::AutoCloseFd directory, state::Bucket bucket,
      std::string id, std::function<bool()> owns)
      : root(kj::newDiskDirectory(kj::mv(directory))),
        cluster(std::move(bucket.clusterId)), node(std::move(id)), owns(std::move(owns)),
        header("COWDEP01\n" + cluster + "\n" + node + "\n") {
    KJ_REQUIRE(bucket.format == state::integration::FORMAT && cluster.size() == 32 &&
        cluster.find_first_not_of("0123456789abcdef") == cluster.npos && nodeIdName(node) && this->owns);
    // The duplicate shares the existing lock. A separate open must fail
    // here. Close the duplicate on destruction without unlocking the fence.
    KJ_SYSCALL(::flock(fd(), LOCK_EX | LOCK_NB));
    verify();
  }
  ~LocalDeparture() noexcept override = default;

  kj::Promise<std::optional<State>> load(std::string id) override {
    KJ_REQUIRE(id == node && !busy, "unrelated departure read");
    busy = true;
    KJ_DEFER(busy = false);
    co_return read();
  }

  kj::Promise<State> update(std::string id, std::function<void(State&)> transform) override {
    KJ_REQUIRE(id == node && !busy && transform, "unrelated departure update");
    busy = true;
    KJ_DEFER(busy = false);
    auto s = read().value_or(State{});
    auto before = flags(s);
    transform(s);
    KJ_REQUIRE((flags(s) & before) == before, "cannot revoke permanent departure");
    auto bytes = encode(header, s);
    verify();
    auto file = root->replaceFile(kj::Path({name}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
    file->get().writeAll(kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
    file->get().sync();
    verify();
    syncPending = true;
    file->commit();
    written = true;
    confirm();
    verify();
    co_return s;
  }

private:
  static constexpr char name[] = "node-departure";
  kj::Own<kj::Directory> root;
  std::string cluster, node;
  std::function<bool()> owns;
  std::string header;
  bool busy = false, stopped = false, written = false, syncPending = true;
  int fd() const { return KJ_ASSERT_NONNULL(root->getFd()); }

  std::optional<std::string> contents(const char* path, bool allowMissing) const {
    int file = ::openat(fd(), path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (file < 0) {
      KJ_REQUIRE(allowMissing && errno == ENOENT, "unreadable departure metadata", path, errno);
      return std::nullopt;
    }
    auto stream = kj::newDiskReadableFile(kj::AutoCloseFd(file));
    auto info = stream->stat();
    KJ_REQUIRE(info.type == kj::FsNode::Type::FILE && info.size &&
        (allowMissing || info.size == cluster.size()), "invalid departure metadata");
    auto bytes = stream->readAllBytes();
    KJ_REQUIRE(bytes.size() == info.size, "incomplete departure read");
    return std::string(reinterpret_cast<const char*>(bytes.begin()), bytes.size());
  }

  void verify() {
    KJ_REQUIRE(!stopped, "lost departure fence");
    stopped = true;
    KJ_REQUIRE(contents("cluster-id", false) == cluster && owns(), "lost departure identity");
    stopped = false;
  }

  void confirm() {
    // A previous process may have replaced the file and lost the
    // directory sync. Establish durability before trusting that decision.
    if (syncPending) {
      root->sync();
      syncPending = false;
    }
  }

  std::optional<State> read() {
    verify();
    auto bytes = contents(name, true);
    if (!bytes) {
      KJ_REQUIRE(!written, "lost departure state");
      verify();
      return std::nullopt;
    }
    written = true;
    auto s = decode(header, *bytes);
    confirm();
    verify();
    return s;
  }
};

}  // namespace

std::vector<TermRecord> readDepartureRosters(const kj::Directory& directory, uint64_t format) {
  std::vector<TermRecord> result;
  for (const auto& entry: directory.listNames()) {
    std::string_view name(entry.begin(), entry.size());
    if (!name.ends_with(".holder")) continue;
    auto bytes = directory.openFile(kj::Path({entry}))->readAllText();
    KJ_REQUIRE(bytes.size() > 1 && (bytes[0] == '0' || bytes[0] == '1'), "invalid departure roster");
    auto term = decodeTerm(std::string_view(bytes.begin() + 1, bytes.size() - 1), format);
    KJ_REQUIRE(term.has_value() && term->partners.empty() && !term->confirmations, "invalid sole holder roster");
    auto canonical = key(EpochKey{term->shard, term->number, EpochKey::TERM});
    std::replace(canonical.begin(), canonical.end(), '/', '-');
    KJ_REQUIRE(name == canonical + ".holder", "departure roster does not match its name");
    result.push_back(std::move(*term));
  }
  return result;
}

std::unique_ptr<VoluntaryDepartureStore> makeDepartureStore(kj::AutoCloseFd directory,
    state::Bucket expected, std::string nodeId, std::function<bool()> owns) {
  return std::make_unique<LocalDeparture>(kj::mv(directory), std::move(expected), std::move(nodeId), std::move(owns));
}

}  // namespace coworkerd::data
