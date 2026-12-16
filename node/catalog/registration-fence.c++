#include "registration-fence.h"
#include "peer-capabilities.h"
#include "state/record-json.h"

#include <fcntl.h>
#include <set>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace coworkerd::catalog {
namespace {

constexpr auto PROPOSAL = "node-registration";
constexpr auto PENDING = "node-registration.pending";
constexpr auto REQUEST = "node-registration.request";
// Match the object client's maximum read-back size.
constexpr size_t MAX_REQUEST = 64 * 1024 * 1024;

bool sameFile(const struct stat& a, const struct stat& b) {
  return a.st_dev == b.st_dev && a.st_ino == b.st_ino;
}

struct stat info(int fd) {
  struct stat result;
  KJ_SYSCALL(::fstat(fd, &result));
  return result;
}

std::string readAt(int root, const char* name, size_t limit) {
  int fd;
  KJ_SYSCALL(fd = ::openat(root, name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK));
  kj::AutoCloseFd file(fd);
  auto stat = info(fd);
  KJ_REQUIRE(S_ISREG(stat.st_mode) && stat.st_size > 0 && uint64_t(stat.st_size) <= limit,
      "invalid node publication file", name);
  std::string bytes(stat.st_size, '\0');
  ssize_t n;
  KJ_SYSCALL(n = ::read(fd, bytes.data(), bytes.size()));
  KJ_REQUIRE(n == stat.st_size, "short node publication read", name);
  return bytes;
}

// decodeNodeRegistration checks the tuple, role, cluster and features.
// Check the remaining fields as written by the original publisher. A
// live peer reader can round counts or mask capabilities during upgrades.
bool validRequest(std::string_view bytes) {
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  auto tokens = state::decodeRecordJson(bytes, root);
  if (!tokens) return false;
  std::set<std::string_view> seen;
  for (auto field: root.asReader().getObject()) {
    std::string_view name(field.getName().begin(), field.getName().size());
    auto value = field.getValue();
    if (name == "format") return false;
    if (name == "address" || name == "state" || name == "peerCapabilities") {
      if (!value.isString()) return false;
      std::string_view text(value.getString().begin(), value.getString().size());
      if (text.find('\0') != text.npos || (name == "state" && text != "active") ||
          (name == "peerCapabilities" && !parsePeerCapabilities(text))) return false;
    } else if (name == "startedAtUnixMs" || name == "writtenAtUnixMs" ||
        name == "durableProcesses" || name == "interNodeGeneration") {
      if (!value.isNumber()) return false;
      auto number = state::exactInteger((*tokens)(value));
      if (!number || (name == "durableProcesses" && *number > 64) ||
          (name == "interNodeGeneration" && *number > UINT32_MAX)) return false;
    } else {
      continue;
    }
    if (!seen.insert(name).second) return false;
  }
  return seen.size() == 7;
}

std::string row(const state::NodeRegistration& id) {
  return std::to_string(id.epoch) + " " + id.instance + "\n";
}

}  // namespace

struct RegistrationFence::Files {
  kj::AutoCloseFd root;
  std::string header;

  Files(const std::filesystem::path& directory, const std::string& cluster, const std::string& node)
      : header(cluster + "\n" + node + "\n") {
    int fd;
    KJ_SYSCALL(fd = ::open(directory.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
    root = kj::AutoCloseFd(fd);
    // Separate from the session's cluster-id lock. Usage may still be
    // finishing after membership releases its own reference.
    KJ_SYSCALL(::flock(root, LOCK_EX | LOCK_NB));
    KJ_REQUIRE(readAt(root, "cluster-id", 32) == cluster, "wrong publication directory");
  }

  bool pending() const {
    struct stat link, proposal;
    if (::fstatat(root, PENDING, &link, AT_SYMLINK_NOFOLLOW) != 0) {
      KJ_REQUIRE(errno == ENOENT, "cannot check pending registration", errno);
      return false;
    }
    KJ_SYSCALL(::fstatat(root, PROPOSAL, &proposal, AT_SYMLINK_NOFOLLOW));
    KJ_REQUIRE(S_ISREG(link.st_mode) && sameFile(link, proposal), "unbound pending registration");
    return true;
  }

  void checkHistory(std::span<const state::NodeRegistration> saved) const {
    auto snapshot = header;
    for (const auto& entry: saved) snapshot += row(entry);
    KJ_REQUIRE(!saved.empty() && readAt(root, PROPOSAL, snapshot.size()) == snapshot,
        "pending registration no longer matches the directory");
  }

  void reserve(const state::NodeRegistration& id, const std::string& bytes) {
    auto snapshot = readAt(root, PROPOSAL, header.size() + 2 * 54);
    KJ_REQUIRE(snapshot.starts_with(header) && snapshot.ends_with("\n" + row(id)),
        "registration proposal was not flushed");
    // Only the link commits the request. An orphan left before linking
    // or after settlement is disposable. Never truncate an existing inode.
    if (::unlinkat(root, REQUEST, 0) != 0) {
      KJ_REQUIRE(errno == ENOENT, "cannot discard orphan request");
    }
    int fd;
    KJ_SYSCALL(fd = ::openat(root, REQUEST, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
    kj::AutoCloseFd file(fd);
    size_t offset = 0;
    while (offset < bytes.size()) {
      ssize_t n;
      KJ_SYSCALL(n = ::write(fd, bytes.data() + offset, bytes.size() - offset));
      KJ_REQUIRE(n > 0, "short registration request write");
      offset += n;
    }
    KJ_SYSCALL(::fsync(fd));
    KJ_SYSCALL(::fsync(root));
    KJ_SYSCALL(::linkat(root, PROPOSAL, root, PENDING, 0));
    KJ_SYSCALL(::fsync(root));
  }

  void settle() {
    KJ_REQUIRE(pending(), "lost pending registration");
    KJ_SYSCALL(::unlinkat(root, PENDING, 0));
    KJ_SYSCALL(::fsync(root));
    KJ_SYSCALL(::unlinkat(root, REQUEST, 0));
    KJ_SYSCALL(::fsync(root));
  }
};

RegistrationFence::RegistrationFence(const std::filesystem::path& directory, state::Bucket expected,
    state::MemberFeatures local, std::string instance, std::function<bool()> exclusive)
    : expected(std::move(expected)), local(std::move(local)), instance(std::move(instance)),
      exclusive(std::move(exclusive)) {
  KJ_REQUIRE(this->expected.format == state::integration::FORMAT &&
      state::sameCluster(this->expected, this->local) && this->local.role == state::MemberFeatures::NODE &&
      nodeIdName(this->local.memberId) && this->instance.size() == 32 &&
      this->instance.find_first_not_of("0123456789abcdef") == std::string::npos &&
      this->exclusive && owns(), "unbound registration fence");
  files = std::make_unique<Files>(directory, this->expected.clusterId, this->local.memberId);
}

RegistrationFence::~RegistrationFence() = default;

bool RegistrationFence::owns() const {
  if (!lost && !exclusive()) lost = true;
  return !lost;
}

kj::AutoCloseFd RegistrationFence::duplicateDirectory() const {
  KJ_REQUIRE(owns(), "registration directory no longer held");
  int fd;
  KJ_SYSCALL(fd = ::fcntl(files->root, F_DUPFD_CLOEXEC, 0));
  return kj::AutoCloseFd(fd);
}

std::optional<std::string> RegistrationFence::prepare(const ObjectStore& client, int directory,
    const state::Bucket& bucket, const state::MemberFeatures& member, const MemberRecord& record,
    std::span<const state::NodeRegistration> saved) {
  KJ_REQUIRE(owns() && (!objects || objects == &client) && sameFile(info(directory), info(files->root)) &&
      expected == bucket && local == member && record.nodeId == local.memberId &&
      record.instance == instance && record.epoch, "wrong registration fence binding");
  objects = &client;
  begun = false;
  candidate.reset();
  if (files->pending()) {
    files->checkHistory(saved);
    bytes = readAt(files->root, REQUEST, MAX_REQUEST);
    auto prior = state::decodeNodeRegistration(bytes, saved.back());
    KJ_REQUIRE(prior.has_value() && state::sameCluster(expected, *prior) && validRequest(bytes),
        "damaged pending registration request");
    // Replay the original bytes even across an upgrade. Current features
    // authorize this process, they do not describe the previous process.
    candidate = saved.back();
    outstanding = true;
    return bytes;
  }
  KJ_REQUIRE(!outstanding, "pending registration disappeared");
  bytes = state::encodeNodeRegistration(record, local);
  KJ_REQUIRE(bytes.size() <= MAX_REQUEST, "node registration too large");
  candidate = state::NodeRegistration{record.nodeId, record.instance, record.epoch};
  return {};
}

bool RegistrationFence::heldFor(const ObjectStore& client, const state::Bucket& bucket,
    const state::MemberFeatures& member, const state::NodeRegistration& id) const {
  return owns() && objects == &client && expected == bucket && local == member && candidate == id;
}

bool RegistrationFence::begin() {
  if (!owns() || !candidate || std::exchange(begun, true)) return false;
  if (outstanding) {
    KJ_REQUIRE(files->pending() && readAt(files->root, REQUEST, MAX_REQUEST) == bytes,
        "pending request changed before replay");
  } else {
    KJ_REQUIRE(!files->pending(), "unresolved node registration");
    files->reserve(*candidate, bytes);
    outstanding = true;
  }
  return true;
}

void RegistrationFence::settled() {
  KJ_REQUIRE(owns() && outstanding, "cannot settle an unowned registration");
  files->settle();
  outstanding = false;
}

}  // namespace coworkerd::catalog
