#include "root-objects.h"
#include "durable-log.h"
#include "durable-root-format.h"
#include "support.h"

#include <kj/debug.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <ostream>
#include <string_view>
#include <fcntl.h>
#include <unistd.h>

namespace coworkerd {

void checkRootStorageFormat(const std::filesystem::path& stack, bool initialize) {
  const auto directory = stack / "do", marker = directory / "format";
  if (std::filesystem::exists(marker)) {
    KJ_REQUIRE(readFile(marker) == DO_ROOT_FORMAT_BYTES,
        "this data directory has an incompatible Durable Object format marker; use a new directory");
    return;
  }
  KJ_REQUIRE(!std::filesystem::exists(directory) || std::filesystem::is_empty(directory),
      "this data directory contains old-format Durable Object files without a format marker; use a new directory");
  if (!initialize) return;
  std::filesystem::create_directories(directory);
  const int fd = ::open(marker.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
  if (fd < 0 && errno == EEXIST) {
    KJ_REQUIRE(readFile(marker) == DO_ROOT_FORMAT_BYTES, "incompatible Durable Object format marker; use a new directory");
    return;
  }
  KJ_REQUIRE(fd >= 0, "cannot create the local Durable Object format marker", strerror(errno));
  const auto close = kj::defer([fd]() { ::close(fd); });
  const std::string bytes = DO_ROOT_FORMAT_BYTES;
  size_t offset = 0;
  while (offset < bytes.size()) {
    const auto written = ::write(fd, bytes.data() + offset, bytes.size() - offset);
    if (written < 0 && errno == EINTR) continue;
    KJ_REQUIRE(written > 0, "cannot write the local Durable Object format marker", strerror(errno));
    offset += size_t(written);
  }
  KJ_REQUIRE(::fsync(fd) == 0, "cannot sync the local Durable Object format marker", strerror(errno));
  const int directoryFd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  KJ_REQUIRE(directoryFd >= 0, "cannot open the Durable Object data directory", strerror(errno));
  const auto closeDirectory = kj::defer([directoryFd]() { ::close(directoryFd); });
  KJ_REQUIRE(::fsync(directoryFd) == 0, "cannot sync the Durable Object data directory", strerror(errno));
}

RootStorageRef makeRootStorageRef(const std::string& namespaceId, const std::string& objectId,
    uint64_t dataEpoch) {
  RootStorageRef ref;
  ref.namespaceId = namespaceId;
  ref.objectId = objectId;
  ref.dataEpoch = dataEpoch;
  ref.uniqueKey = rootNamespaceUniqueKey(namespaceId);
  ref.storageId = durableHostId(ref.uniqueKey, durableHostName(namespaceId, objectId, dataEpoch));
  return ref;
}

void RootStorageRef::writeHomeFields(std::ostream& out, uint64_t term) const {
  KJ_REQUIRE(dataEpoch && dataEpoch <= term, "invalid local data epoch");
  // Both fields belong to the kernel's immutable Open. Only the node
  // uses the current term to authorize dispatch and replication.
  out << "\"dataEpoch\":\"" << dataEpoch << "\",\"shardEpoch\":\"" << dataEpoch
      << "\",\"openId\":\"1\",\"uniqueKey\":\"" << uniqueKey << "\",\"storageId\":\"" << storageId << '"';
}

std::filesystem::path RootStorageRef::directory(const std::filesystem::path& stack) const {
  return stack / "do" / uniqueKey;
}

std::filesystem::path RootStorageRef::databasePath(const std::filesystem::path& stack, uint32_t facetId,
    const char* suffix, const std::string& staging) const {
  const auto base = storageId + staging;
  const auto name = facetId == 0 ? base + ".sqlite" + suffix
      : base + "." + std::to_string(facetId) + ".sqlite" + suffix;
  return directory(stack) / name;
}

std::filesystem::path RootStorageRef::facetIndexPath(const std::filesystem::path& stack) const {
  return directory(stack) / (storageId + ".facets");
}

std::filesystem::path RootStorageRef::positionPath(const std::filesystem::path& stack) const {
  return directory(stack) / (storageId + ".position");
}

bool isObjectStorageDirectory(const std::string& name) {
  const std::string_view prefix = DURABLE_ROOT_UNIQUE_KEY_PREFIX;
  if (!name.starts_with(prefix)) return false;
  const auto namespaceId = std::string_view(name).substr(prefix.size());
  return namespaceId.size() == 64 && std::all_of(namespaceId.begin(), namespaceId.end(), [](char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
  });
}

std::string rootNamespaceUniqueKey(const std::string& namespaceId) {
  return std::string(DURABLE_ROOT_UNIQUE_KEY_PREFIX) + namespaceId;
}

}  // namespace coworkerd
