#include "usage-fence.h"

#include "state/fresh-bucket.h"
#include "support.h"

#include <kj/io.h>
#include <openssl/rand.h>

#include <cerrno>
#include <dirent.h>
#include <fcntl.h>
#include <set>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace coworkerd::catalog::usage {
namespace {

constexpr char WRITER[] = "usage-writer";
constexpr int READ = O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC;

std::string nonce() {
  unsigned char random[16];
  KJ_REQUIRE(RAND_bytes(random, sizeof(random)) == 1, "cannot draw usage attempt");
  return sha256Hex({reinterpret_cast<const char*>(random), sizeof(random)});
}

std::string_view line(std::string_view& data) {
  auto end = data.find('\n');
  requireStorage(end != data.npos, "truncated usage journal");
  auto field = data.substr(0, end);
  data.remove_prefix(end + 1);
  return field;
}

// Node-local files only. No additional bucket keys. Each snapshot is
// independently bounded and checked. The immutable seed index is looked
// up one exact identity at a time, without loading all tenants on restart.
std::optional<std::string> load(int root, const char* name, bool checked = true) {
  int fd;
  do { fd = ::openat(root, name, READ); } while (fd < 0 && errno == EINTR);
  if (fd < 0 && errno == ENOENT) return {};
  requireStorage(fd >= 0, "cannot open usage file");
  kj::AutoCloseFd file(fd);
  struct stat info;
  KJ_SYSCALL(::fstat(fd, &info));
  requireStorage(S_ISREG(info.st_mode) && info.st_size > 0 && info.st_size <= 16384, "invalid usage file");
  std::string bytes(info.st_size, '\0');
  size_t at = 0;
  while (at < bytes.size()) {
    ssize_t n;
    KJ_SYSCALL(n = ::read(fd, bytes.data() + at, bytes.size() - at));
    requireStorage(n > 0, "short usage read");
    at += n;
  }
  if (!checked) return bytes;
  std::string_view body(bytes);
  auto digest = line(body);
  requireStorage(sha256Hex(body) == digest, "corrupt usage file");
  return std::string(body);
}

void save(int root, const std::string& name, const std::string& body) {
  auto bytes = sha256Hex(body) + "\n" + body;
  requireStorage(bytes.size() <= 16384, "oversized usage file");
  constexpr char temp[] = "usage-writer.next";
  if (::unlinkat(root, temp, 0) < 0) {
    KJ_REQUIRE(errno == ENOENT, "cannot discard interrupted usage update");
  }
  int fd;
  KJ_SYSCALL(fd = ::openat(root, temp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
  kj::AutoCloseFd file(fd);
  size_t at = 0;
  while (at < bytes.size()) {
    ssize_t n;
    KJ_SYSCALL(n = ::write(fd, bytes.data() + at, bytes.size() - at));
    requireStorage(n > 0, "short usage write");
    at += n;
  }
  KJ_SYSCALL(::fsync(fd));
  KJ_SYSCALL(::renameat(root, temp, root, name.c_str()));
  KJ_SYSCALL(::fsync(root));
}

}  // namespace

struct Journal::Files {
  kj::AutoCloseFd root, lock;
  std::string binding, generation;
  std::optional<UsageIntent> intent;

  std::string header() const {
    return binding + generation + "\nfresh\n";
  }

  // The lock inode never changes. Bind consumption of the initial grant
  // to the generation before permitting even the first dispatch. A lost
  // replaceable snapshot must not allow a second initial grant.
  void bind() {
    struct stat info;
    KJ_SYSCALL(::fstat(lock, &info));
    requireStorage(S_ISREG(info.st_mode), "invalid usage lock");
    if (generation.empty()) {
      requireStorage(info.st_size == 0, "lost usage journal");
      return;
    }
    auto stamp = sha256Hex(header());
    if (info.st_size == 0) {
      ssize_t n;
      KJ_SYSCALL(n = ::write(lock, stamp.data(), stamp.size()));
      requireStorage(n == static_cast<ssize_t>(stamp.size()), "short usage binding");
    } else {
      requireStorage(load(root, "usage-writer.lock", false) == stamp, "wrong usage generation");
    }
    KJ_SYSCALL(::fsync(lock));
    KJ_SYSCALL(::fsync(root));
  }

};

Journal::Journal(const std::filesystem::path& directory, state::Bucket bucket, std::string node)
    : bucket(std::move(bucket)), node(std::move(node)), files(std::make_unique<Files>()) {
  state::nodePrefix(this->node);
  requireStorage(this->bucket.format == state::integration::FORMAT, "unsupported usage bucket");
  files->binding = "usage-v1\n" + state::encodeBucket(this->bucket) + "\n" + this->node + "\n";

  int fd;
  KJ_SYSCALL(fd = ::open(directory.c_str(), READ | O_DIRECTORY));
  files->root = kj::AutoCloseFd(fd);
  requireStorage(load(files->root, "cluster-id", false) == this->bucket.clusterId, "wrong usage cluster");
  // The admission authority already holds cluster-id. Use a separate
  // stable lock across atomic replacement and every wait on the writer.
  KJ_SYSCALL(fd = ::openat(files->root, "usage-writer.lock", O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK | O_CREAT, 0600));
  files->lock = kj::AutoCloseFd(fd);
  KJ_SYSCALL(::flock(fd, LOCK_EX | LOCK_NB));
  auto saved = load(files->root, WRITER);
  if (!saved) {
    files->bind();
    return;
  }
  std::string_view data(*saved);
  requireStorage(data.starts_with(files->binding), "wrong usage directory identity");
  data.remove_prefix(files->binding.size());
  files->generation = line(data);
  auto origin = line(data);
  requireStorage(files->generation.size() == 64 && origin == "fresh",
      "invalid usage origin");
  files->bind();
  if (data == "clean\n") return;
  auto attempt = line(data);
  auto method = line(data);
  auto key = line(data);
  requireStorage(attempt.size() == 64 && (method == "DELETE" || method == "PUT") &&
      state::parseKey(key).has_value() && data.empty(), "invalid usage reservation");
  files->intent = UsageIntent{std::string(attempt), method == "DELETE", std::string(key)};
}

Journal::~Journal() noexcept(false) = default;

kj::AutoCloseFd Journal::keepLock() const {
  int fd;
  KJ_SYSCALL(fd = ::fcntl(files->lock, F_DUPFD_CLOEXEC, 0));
  return kj::AutoCloseFd(fd);
}

bool Journal::provisioned() const { return !files->generation.empty(); }

void Journal::provision(UsageOrigin origin) {
  requireStorage(!provisioned() && origin.bucket == bucket && origin.node == node, "wrong usage origin");
  files->generation = nonce();
  save(files->root, WRITER, files->header() + "clean\n");
  files->bind();
}

const std::optional<UsageIntent>& Journal::pending() const { return files->intent; }

void Journal::begin(bool deleting, const std::string& name, const std::string& cutoff,
    const std::optional<state::UsageRowKey>& successor) {
  auto key = state::parseKey(name);
  requireStorage(provisioned() && !pending() && key && state::key(*key) == name, "invalid usage mutation");
  bool allowed = false;
  if (auto row = std::get_if<state::UsageRowKey>(&*key)) {
    // The writer also prunes strictly superseded rows in retained hours.
    bool prune = successor && row->revision < state::MAX_COUNTER && *successor ==
        state::UsageRowKey{node, row->tenantId, row->hour, row->revision + 1};
    allowed = row->nodeId == node && (deleting ? row->hour < cutoff || prune : row->hour >= cutoff);
  } else if (auto marker = std::get_if<state::UsageRetentionKey>(&*key)) {
    allowed = marker->nodeId == node && (deleting ? marker->firstHour < cutoff : marker->firstHour == cutoff);
  }
  requireStorage(allowed, "usage mutation outside writer scope");
  files->intent = UsageIntent{nonce(), deleting, name};
  save(files->root, WRITER, files->header() + files->intent->attempt +
      (deleting ? "\nDELETE\n" : "\nPUT\n") + name + "\n");
}

void Journal::settle() {
  requireStorage(pending().has_value(), "no usage reservation");
  save(files->root, WRITER, files->header() + "clean\n");
  files->intent.reset();
}

}  // namespace coworkerd::catalog::usage
