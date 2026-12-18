#include "node-bucket.h"

#include <kj/io.h>

#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace coworkerd::state::integration {
namespace {

void verifyBinding(int fd, const std::string& id) {
  struct stat info;
  KJ_SYSCALL(::fstat(fd, &info));
  KJ_REQUIRE(S_ISREG(info.st_mode) && info.st_size == static_cast<off_t>(id.size()),
      "invalid cluster binding");
  std::string saved(id.size(), '\0');
  ssize_t n;
  KJ_SYSCALL(n = ::read(fd, saved.data(), saved.size()));
  KJ_REQUIRE(n == static_cast<ssize_t>(saved.size()) && saved == id,
      "node data directory belongs to another cluster");
}

// The stack's cluster-id is exactly the marker's 32 lowercase hex bytes.
// Never truncate an existing file, including one left by a failed start.
// Sync both on every start in case a previous process wrote the complete
// id and stopped before the directory entry became durable.
void bindDirectory(const std::filesystem::path& directory, const std::string& id) {
  int root;
  KJ_SYSCALL(root = ::open(directory.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
  kj::AutoCloseFd dir(root);
  constexpr int flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
  int fd = ::openat(root, "cluster-id", flags | O_CREAT | O_EXCL, 0600);
  const bool created = fd >= 0;
  if (!created) {
    KJ_REQUIRE(errno == EEXIST, "cannot create cluster binding", errno);
    KJ_SYSCALL(fd = ::openat(root, "cluster-id", flags));
  }
  kj::AutoCloseFd file(fd);
  if (created) {
    size_t at = 0;
    while (at < id.size()) {
      ssize_t n;
      KJ_SYSCALL(n = ::write(fd, id.data() + at, id.size() - at));
      KJ_REQUIRE(n > 0, "short cluster binding write");
      at += n;
    }
  } else {
    verifyBinding(fd, id);
  }
  KJ_SYSCALL(::fsync(fd));
  KJ_SYSCALL(::fsync(root));
}

}  // namespace

kj::Promise<Bucket> inspectNodeBucket(ObjectStore& storage, std::string nodeId,
    std::filesystem::path directory, std::optional<Bucket> previous) {
  SetupStore markers(storage);
  MemberFeatures local{std::move(nodeId), {}, {}, MemberFeatures::NODE};
  auto error = co_await checkBucket(markers, FORMAT, std::move(previous), Access::READ, std::move(local));
  auto id = markers.localClusterId();
  KJ_REQUIRE(!error && id.has_value(), "missing, changed or incompatible node bucket");

  // A new stack may not exist yet. Inspect an existing file with the
  // same checks as startup, without following a symlink or opening a FIFO
  // in blocking mode. Only startup under exclusive ownership may bind it.
  int fd = ::open((directory / "cluster-id").c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
  if (fd < 0) {
    KJ_REQUIRE(errno == ENOENT, "cannot inspect cluster binding", errno);
  } else {
    kj::AutoCloseFd file(fd);
    verifyBinding(fd, *id);
  }
  co_return Bucket{FORMAT, *id};
}

NodeBucket::NodeBucket(MarkerStore& markers, Bucket proposed, MemberFeatures local,
    std::filesystem::path directory)
    : markers(markers), proposed(std::move(proposed)), local(std::move(local)), directory(std::move(directory)) {
  KJ_REQUIRE(this->proposed.format == FORMAT && sameCluster(this->proposed, this->local) &&
      this->local.role == MemberFeatures::NODE && !this->local.memberId.empty(), "unbound node");
}

const Bucket& NodeBucket::checked() const {
  KJ_REQUIRE(bound && !fenced, "node bucket unavailable");
  return proposed;
}

kj::Promise<void> NodeBucket::checkMarker() {
  KJ_REQUIRE(!fenced, "node bucket stopped");
  try {
    auto error = co_await integration::check(markers, Access::READ, local);
    KJ_REQUIRE(!error && markers.localClusterId() == proposed.clusterId, "incompatible node bucket");
    // A second check may have stopped this node while we were reading.
    KJ_REQUIRE(!fenced, "node bucket stopped");
    if (!bound) {
      bindDirectory(directory, proposed.clusterId);
      bound = true;
    }
  } catch (const kj::Exception& e) {
    // A failed transport request blocks this attempt. An incompatible
    // marker, malformed feature or failed local binding stops this node.
    if (!isStorageFailure(e)) fenced = true;
    throw;
  }
}

}  // namespace coworkerd::state::integration
