#include "replay-job.h"
#include "open-image.h"

#include <fcntl.h>

namespace coworkerd::data {

kj::Own<kj::ReadableFile> ReplayResult::reader() const {
  return kj::newDiskReadableFile(KJ_SYSCALL_FD(fcntl(*file, F_DUPFD_CLOEXEC, 0)));
}

std::shared_ptr<const ReplayResult> replayDatabase(const ReplayJob& job, ObjectStoreConfig config,
    const std::filesystem::path& directory, const std::function<bool()>& held) {
  auto live = [&] {
    KJ_REQUIRE(job.current() && held(), "cancelled database recovery");
  };
  live();
  auto io = kj::setupAsyncIo();
  ObjectStore objects(std::move(config), io.provider->getNetwork(), io.provider->getTimer());
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)));
  auto staging = root->createTemporary();
  auto image = stageHistory(job.directory, job.db, objects, *staging, io.waitScope, live);
  const auto& previous = image.boundary();
  auto size = previous ? previous->pageSize : job.emptyPageSize;
  requireStorage(size >= 512 && size <= 65536 && (size & (size - 1)) == 0, "invalid recovery page size");
  auto count = previous ? previous->pageCount : 0u;
  auto position = verifiedPosition(image);
  requireStorage(position.term <= job.term, "newer endpoint during recovery");
  // Build the sidecar on this same private, verified image, including
  // after page-size changes. Do not reuse slots from a different prefix.
  auto recovered = recoverImage(position, size, count, [&](const ltx::Page& visit) {
    live();
    std::string bytes(size, 0);
    auto buffer = kj::arrayPtr(reinterpret_cast<kj::byte*>(bytes.data()), bytes.size());
    auto lock = 0x40000000u / size + 1;
    for (uint64_t i = 1; i <= count; ++i) {
      if (i == lock) continue;
      requireStorage(staging->read((i - 1) * size, buffer) == size, "short staged database page");
      visit(i, bytes);
    }
  });
  live();
  auto fd = KJ_ASSERT_NONNULL(staging->getFd());
  return std::make_shared<const ReplayResult>(std::move(image), std::move(recovered),
      KJ_SYSCALL_FD(fcntl(fd, F_DUPFD_CLOEXEC, 0)));
}

}  // namespace coworkerd::data
