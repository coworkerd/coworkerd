#include "tool-init.h"

#include <cerrno>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace coworkerd::control {
namespace {
// A canonical marker line alone always means "may have been sent".
// Thus a proposal copied from stderr also permits verification only.
// Only a complete pending suffix permits the original conditional PUT.
constexpr std::string_view PENDING = "pending\n";

std::string line(const state::Bucket& bucket) { return state::encodeBucket(bucket) + '\n'; }

void save(int fd, std::string bytes) {
  size_t at = 0;
  while (at < bytes.size()) {
    ssize_t n;
    KJ_SYSCALL(n = ::write(fd, bytes.data() + at, bytes.size() - at));
    KJ_REQUIRE(n > 0, "short setup file write");
    at += n;
  }
}
}  // namespace

SetupProposal::SetupProposal(const std::optional<std::filesystem::path>& path, std::ostream& recovery) {
  using namespace state::integration;
  if (!path) {
    proposed = state::newBucket(FORMAT);
    recovery << line(proposed) << std::flush;
    KJ_REQUIRE(recovery.good(), "cannot print setup proposal");
    return;
  }
  auto parent = path->parent_path();
  auto name = path->filename();
  KJ_REQUIRE(!name.empty(), "expected a setup file");
  int root;
  KJ_SYSCALL(root = ::open(parent.empty() ? "." : parent.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
  kj::AutoCloseFd directory(root);
  constexpr int flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
  int fd = ::openat(root, name.c_str(), flags | O_CREAT | O_EXCL, 0600);
  const bool created = fd >= 0;
  if (!created) {
    KJ_REQUIRE(errno == EEXIST, "cannot create setup file", errno);
    KJ_SYSCALL(fd = ::openat(root, name.c_str(), flags));
  }
  file = kj::AutoCloseFd(fd);
  KJ_SYSCALL(::flock(fd, LOCK_EX | LOCK_NB));
  struct stat info;
  KJ_SYSCALL(::fstat(fd, &info));
  KJ_REQUIRE(S_ISREG(info.st_mode) && info.st_nlink == 1, "expected a private setup file");
  if (created) {
    proposed = state::newBucket(FORMAT);
    save(fd, line(proposed) + std::string(PENDING));
  } else {
    // Both canonical representations have fixed length for this format.
    auto length = line({FORMAT, std::string(32, '0')}).size();
    KJ_REQUIRE(info.st_size == off_t(length) || info.st_size == off_t(length + PENDING.size()),
        "invalid setup file length");
    std::string bytes(info.st_size, '\0');
    ssize_t n;
    KJ_SYSCALL(n = ::read(fd, bytes.data(), bytes.size()));
    KJ_REQUIRE(n == info.st_size, "incomplete setup file");
    sent = bytes.size() == length;
    KJ_REQUIRE(sent || bytes.ends_with(PENDING), "invalid setup file state");
    bytes.resize(length);
    auto saved = state::decodeBucket(bytes);
    KJ_REQUIRE(saved.has_value() && saved->format == FORMAT && bytes == line(*saved), "invalid setup proposal");
    proposed = std::move(*saved);
  }
  KJ_SYSCALL(::fsync(fd));
  KJ_SYSCALL(::fsync(root));
}

void SetupProposal::beforeDispatch() {
  KJ_REQUIRE(!sent, "setup marker already dispatched");
  sent = true;
  if (file != nullptr) {
    KJ_SYSCALL(::ftruncate(file, line(proposed).size()));
    KJ_SYSCALL(::fsync(file));
  }
}

}  // namespace coworkerd::control
