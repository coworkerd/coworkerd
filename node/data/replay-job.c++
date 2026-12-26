#include "replay-job.h"
#include "temporary-file.h"
#include "selected-read.h"
#include "open-image.h"

#include <array>
#include <bit>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>

namespace coworkerd::data {
namespace {

// Private socket for this one file. Kernel backpressure bounds outstanding
// page bytes independently of database size. Neither event loop blocks.
struct Frame {
  uint32_t page, bytes;
};

std::array<kj::OwnFd, 2> pageStream() {
  int pair[2];
#ifdef __linux__
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair));
#else
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
#endif
  std::array<kj::OwnFd, 2> result{kj::OwnFd(pair[0]), kj::OwnFd(pair[1])};
#ifndef __linux__
  for (auto& end: result) KJ_SYSCALL(fcntl(end.get(), F_SETFD, FD_CLOEXEC));
#endif
  return result;
}

// The worker holds the database file gate until it returns. If CONTROL
// closes its end of the page stream, interrupt even a stalled store read
// so the next generation need not wait for the store timeout.
struct PageSource {
  ObjectStore& objects;
  kj::Canceler reads;
  auto headObject(std::string key) {
    return reads.wrap(objects.headObject(std::move(key)));
  }
  auto getRange(std::string key, uint64_t at, uint64_t size, std::string etag) {
    return reads.wrap(objects.getRange(std::move(key), at, size, std::move(etag)));
  }
};

void sendBytes(int fd, const void* data, size_t bytes, const std::function<void()>& live) {
  auto cursor = static_cast<const char*>(data);
  while (bytes) {
    live();
    auto n = send(fd, cursor, bytes, MSG_NOSIGNAL | MSG_DONTWAIT);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EWOULDBLOCK || errno == EAGAIN)) {
      // Check the lease, cancellation and shutdown even if the receiving
      // loop has stopped draining its socket.
      pollfd event{fd, POLLOUT, 0};
      KJ_SYSCALL(poll(&event, 1, 100));
      continue;
    }
    KJ_REQUIRE(n > 0, "database opening stopped reading pages");
    cursor += n;
    bytes -= n;
  }
}

kj::Promise<void> receivePages(kj::AsyncInputStream& input, const ltx::Page& page) {
  std::string bytes;
  unsigned used = 0;
  for (;;) {
    Frame frame;
    co_await input.read(kj::arrayPtr(&frame, 1).asBytes());
    if (!frame.page && !frame.bytes) co_return;
    KJ_REQUIRE(frame.page && frame.bytes >= 512 && frame.bytes <= 65536 && std::has_single_bit(frame.bytes));
    bytes.resize(frame.bytes);
    co_await input.read(kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
    page(frame.page, bytes);
    if ((used += frame.bytes) >= 256 * 1024) {
      co_await kj::yield();
      used = 0;
    }
  }
}

kj::Own<const kj::File> stage(const ReplayFd& previous, const std::filesystem::path& directory) {
  if (previous) return kj::newDiskFile(KJ_SYSCALL_FD(fcntl(*previous, F_DUPFD_CLOEXEC, 0)));
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)));
  return temporaryFile(*root);
}

}  // namespace

kj::Promise<void> watchPageReceiver(kj::AsyncInputStream& peer, kj::Canceler& reads) {
  kj::byte unused;
  // A close with unread pages can give ECONNRESET instead of EOF.
  co_await peer.tryRead(&unused, 1, 1).ignoreResult().catch_([](kj::Exception&&) {});
  reads.cancel("database opening stopped reading pages");
}

kj::Own<kj::ReadableFile> ReplayResult::reader() const {
  return kj::newDiskReadableFile(KJ_SYSCALL_FD(fcntl(*file, F_DUPFD_CLOEXEC, 0)));
}

kj::Promise<std::optional<ltx::Metadata>> streamSelected(kj::LowLevelAsyncIoProvider& io, ReplayJob& job,
    FileKey file, ListedObject item, bool measure, ltx::Page page, const RunReplay& run) {
  KJ_REQUIRE(job.current() && job.db == file.database && file.file.term <= job.term &&
      file.file.kind != File::CUT && key(file) == item.key && !job.input && (!measure || !job.staging));
  auto pair = pageStream();
  auto input = io.wrapInputFd(kj::mv(pair[0]));
  auto work = job;
  work.input.emplace(ReplayJob::Input{file.file, std::move(item),
      std::make_shared<const kj::OwnFd>(kj::mv(pair[1])), measure});
  std::shared_ptr<const ReplayReply> result;
  auto complete = run(std::make_shared<const ReplayJob>(std::move(work))).then(
      [&](std::shared_ptr<const ReplayReply> reply) { result = std::move(reply); });
  co_await kj::joinPromisesFailFast(kj::arr(kj::mv(complete), receivePages(*input, page)));
  KJ_REQUIRE(job.current() && result && bool(result->staging) == (!measure && result->metadata.has_value()),
      "inconsistent recovery answer");
  job.staging = result->staging;
  co_return result->metadata;
}

std::shared_ptr<const ReplayReply> replayDatabase(const ReplayJob& job, ObjectStoreConfig config,
    const std::filesystem::path& directory, const std::function<bool()>& held) {
  auto live = [&] { KJ_REQUIRE(job.current() && held(), "cancelled database recovery"); };
  live();
  auto reply = std::make_shared<ReplayReply>();
  KJ_REQUIRE(!job.storeCursor || job.position);
  KJ_REQUIRE(!job.publishedCursor || (job.position && job.position->save && !job.storeCursor));
  if (job.position) {
    KJ_REQUIRE(!job.input && !job.seed && !job.prior && !job.staging);
    auto& request = *job.position;
    KJ_REQUIRE(!job.storeCursor || !request.save);
    KJ_REQUIRE(request.owner.nodeId == job.owner.nodeId &&
        (request.save || job.storeCursor ? request.owner == job.owner && request.serving == job.term :
            request.owner.nodeEpoch < job.owner.nodeEpoch && request.serving < job.term),
        "different checkpoint owner");
    auto stack = kj::newDiskDirectory(KJ_SYSCALL_FD(open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)));
    auto boot = CachedPosition::boot();
    if (job.publishedCursor) {
      // Only this final file needs a read. The local WAL position and
      // the owner log's confirmed checksum are independent of its bytes.
      const auto& cursor = *job.publishedCursor;
      const auto& save = *request.save;
      const auto& endpoint = save.endpoint.value();
      const auto& file = endpoint.key.file;
      KJ_REQUIRE(endpoint.key.database == job.db && file.term == job.term && file.kind != File::CUT);
      if (request.cursor(*stack, job.db, boot, live) != cursor || cursor.tip.through != file.end ||
          cursor.tip.pageSize != endpoint.pageSize || cursor.checksum != endpoint.checksum) return reply;
      auto io = kj::setupAsyncIo();
      ObjectStore objects(std::move(config), io.provider->getNetwork(), io.provider->getTimer());
      ListedObject item{key(endpoint.key), 0, endpoint.etag, endpoint.bytes};
      auto meta = readSelected(objects, endpoint.key, item, ltx::codec(), [](auto, auto) {}, io.waitScope, live);
      if (!meta || meta->header.first != file.start || meta->header.last != file.end ||
          meta->header.pageSize != endpoint.pageSize || meta->header.pageCount != endpoint.pageCount ||
          meta->trailer.postChecksum != endpoint.checksum) return reply;
      live();
      reply->candidate = request.run(*stack, job.db, boot, live, job.publishedCursor);
    } else if (job.storeCursor) {
      reply->cursor = request.cursor(*stack, job.db, boot, live, job.storeCursor);
    } else {
      reply->candidate = request.run(*stack, job.db, boot, live);
      if (reply->candidate) reply->cursor = request.cursor(*stack, job.db, boot, live);
    }
    live();
    return reply;
  }
  if (job.prior) {
    KJ_REQUIRE(!job.input && !job.staging && validTerm(job.term));
    auto io = kj::setupAsyncIo();
    ObjectStore objects(std::move(config), io.provider->getNetwork(), io.provider->getTimer());
    auto prefix = databasePrefix(job.db);
    // A conditional PUT may have landed after a lost reply, even
    // behind a page we already passed. Require adjacent complete scans
    // to agree, and use only the later scan's metadata for replay.
    OpenBoundary::Directory capture;
    auto scan = [&] {
      // A stopped live merge drops its weak attempt even though the
      // rebuild worker retains the gate. Check it before every page.
      std::vector<ListedObject> entries;
      ListingProgress listing;
      std::string token;
      do {
        live();
        auto page = objects.listPage(prefix, 1000, std::move(token)).wait(io.waitScope);
        live();
        listing.advance(page.nextToken);
        for (auto& item: page.objects) entries.push_back(std::move(item));
        token = std::move(page.nextToken);
      } while (!token.empty());
      return entries;
    };
    capture.objects = scan();
    while (!job.liveMerge) {
      auto next = scan();
      bool stable = std::ranges::equal(capture.objects, next, {}, &ListedObject::key, &ListedObject::key);
      capture.objects = std::move(next);
      if (stable) break;
    }
    auto planner = bucketReadRules().newPlanner();
    do {
      for (auto& item: capture.objects) {
        requireStorage(item.key.starts_with(prefix), "unrelated owner history");
        auto name = std::string_view(item.key).substr(prefix.size());
        planner->add({&name, 1});
      }
    } while (planner->repeat());
    auto plan = planner->finish();
    requireStorage(std::holds_alternative<ReadPlan>(plan), "missing owner prefix");
    capture.plan = std::get<ReadPlan>(std::move(plan));
    auto& selected = capture.plan;
    requireStorage((!selected.cutChain.empty() || selected.snapshot) &&
        (selected.cutChain.empty() || selected.cutChain.front().term <= job.term) &&
        (!selected.snapshot || selected.snapshot->term <= job.term) &&
        std::ranges::all_of(selected.logs, [&](const File& file) { return file.term <= job.term; }),
        "missing or superseded owner cut");
    auto history = verifyPriorHistory(capture, job.db, objects, io.waitScope, live);
    reply->prior = std::make_shared<const PriorHistory>(PriorHistory{std::move(history), std::move(capture.objects)});
    return reply;
  }
  kj::Maybe<kj::Own<const kj::File>> image;
  if (!job.input || !job.input->measure) {
    auto file = stage(job.staging, directory);
    reply->staging = job.staging ? job.staging :
        std::make_shared<const kj::OwnFd>(KJ_SYSCALL_FD(fcntl(KJ_ASSERT_NONNULL(file->getFd()), F_DUPFD_CLOEXEC, 0)));
    if (job.seed) {
      auto& batch = *job.seed;
      auto width = job.pageSize;
      KJ_REQUIRE(!job.input && !job.prior && batch.first && batch.first <= job.pageCount &&
          width >= 512 && width <= 65536 && std::has_single_bit(width) && !batch.bytes.empty() &&
          batch.bytes.size() % width == 0 && batch.bytes.size() / width <= job.pageCount - batch.first + 1);
      auto offset = uint64_t(batch.first - 1) * width;
      KJ_REQUIRE(file->stat().size == offset, "noncontiguous recovered pages");
      file->write(offset, kj::arrayPtr(batch.bytes.data(), batch.bytes.size()).asBytes());
      live();
      return reply;
    }
    if (!job.input) {
      file->sync();
      const auto& p = job.point;
      auto size = job.pageSize;
      requireStorage(size >= 512 && size <= 65536 && std::has_single_bit(size) &&
          file->stat().size == uint64_t(size) * job.pageCount, "wrong checkpoint size");
      auto recovered = recoverImage(p, size, job.pageCount, [&](const ltx::Page& visit) {
        std::string bytes(size, 0);
        auto lock = 0x40000000u / size + 1;
        for (uint64_t n = 1; n <= job.pageCount; ++n) {
          live();
          if (n == lock) continue;
          auto buffer = kj::arrayPtr(bytes.data(), bytes.size()).asBytes();
          requireStorage(file->read((n - 1) * size, buffer) == size, "short checkpoint page");
          visit(n, bytes);
        }
      });
      reply->verified = std::move(recovered.sidecar);
      live();
      return reply;
    }
    image = kj::mv(file);
  }
  const auto& input = *job.input;
  KJ_REQUIRE(bool(input.output) && input.file.term <= job.term && (!input.measure || !job.staging));
  auto io = kj::setupAsyncIo();
  ObjectStore objects(std::move(config), io.provider->getNetwork(), io.provider->getTimer());
  auto output = input.output->get();
  auto deliver = [&](uint32_t n, std::string_view bytes) {
    KJ_REQUIRE(n && bytes.size() <= 65536);
    KJ_IF_SOME(file, image) {
      file->write(uint64_t(n - 1) * bytes.size(), kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
    }
    Frame header{n, uint32_t(bytes.size())};
    sendBytes(output, &header, sizeof(header), live);
    sendBytes(output, bytes.data(), bytes.size(), live);
  };
  PageSource source{objects, {}};
  auto peer = io.lowLevelProvider->wrapInputFd(output);
  auto closed = watchPageReceiver(*peer, source.reads).eagerlyEvaluate(nullptr);
  reply->metadata = readSelected(source, {job.db, input.file}, input.item, ltx::codec(), deliver, io.waitScope, live);
  if (!reply->metadata) {
    reply->staging.reset();
  } else KJ_IF_SOME(file, image) {
    const auto& h = reply->metadata->header;
    file->truncate(uint64_t(h.pageSize) * h.pageCount);
    auto lock = 0x40000000u / h.pageSize + 1;
    if (h.pageCount >= lock) file->zero(uint64_t(lock - 1) * h.pageSize, h.pageSize);
  }
  Frame end{};
  sendBytes(output, &end, sizeof(end), live);
  return reply;
}

}  // namespace coworkerd::data
