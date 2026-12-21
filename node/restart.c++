#include "restart.h"
#include "support.h"

#include <cerrno>
#include <kj/debug.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace coworkerd {
namespace {
constexpr char STOP[] = "node-clean-stop";
constexpr char TEMP[] = "node-clean-stop.next";
}

std::string StoppedEpoch::bytes(const std::string& boot) const {
  if (boot.empty() || cluster.empty() || node.empty() || !epoch || instance.empty()) return {};
  return "COWSTOP01\n" + boot + "\n" + cluster + "\n" + node + "\n" +
      std::to_string(epoch) + " " + instance + "\n";
}

void RestartExit::publish() const {
  KJ_REQUIRE(root.get() >= 0 && identity.get() >= 0 && usage.get() >= 0 && !record.empty());
  if (::unlinkat(root, TEMP, 0) < 0) { KJ_REQUIRE(errno == ENOENT, "stale restart preparation"); }
  int fd;
  KJ_SYSCALL(fd = ::openat(root, TEMP, O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0600));
  kj::AutoCloseFd file(fd);
  ssize_t count;
  KJ_SYSCALL(count = ::write(fd, record.data(), record.size()));
  KJ_REQUIRE(count == static_cast<ssize_t>(record.size()), "short clean-stop record");
  KJ_SYSCALL(::fsync(fd));
  if (monotonicTimeMs() >= deadline) return;
  KJ_SYSCALL(::renameat(root, TEMP, root, STOP));
  KJ_SYSCALL(::fsync(root));
}

bool RestartExit::consume(int root, const std::string& expected) {
  // Remove even an unusable hint before any create, including a replay.
  // A partial .next left by an interrupted exit is never consulted.
  int fd = ::openat(root, STOP, O_RDONLY | O_CLOEXEC | O_NONBLOCK | O_NOFOLLOW);
  if (fd < 0) {
    if (errno != ENOENT && ::unlinkat(root, STOP, 0) == 0) KJ_SYSCALL(::fsync(root));
    return false;
  }
  kj::AutoCloseFd file(fd);
  KJ_SYSCALL(::unlinkat(root, STOP, 0));
  KJ_SYSCALL(::fsync(root));
  struct stat st;
  if (expected.empty() || ::fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink ||
      st.st_size != static_cast<off_t>(expected.size())) return false;
  struct stat pending;
  if (::fstatat(root, "node-registration.pending", &pending, AT_SYMLINK_NOFOLLOW) == 0 ||
      errno != ENOENT) return false;
  std::string bytes(expected.size(), '\0');
  return ::read(fd, bytes.data(), bytes.size()) == st.st_size && bytes == expected;
}

}  // namespace coworkerd
