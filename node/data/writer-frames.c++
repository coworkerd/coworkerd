#include "writer-frames.h"
#include "node-opening.h"
#include "writer-admission.h"

namespace coworkerd::data {

kj::Own<WriterFrames> WriterFrames::bind(NodeImage& image, ShipperOpen open, OwnerWrites& writes,
    SizeHistory& history, ObjectSize& sizes, OwnerLog& owner) {
  auto& db = image.image->history.database();
  auto& base = history.current();
  Term term{WRITE_GENERATION, image.winner.number};
  KJ_REQUIRE(image.writerCurrent() && !*image.writerBound && image.holder->cutAnswered(db, term) &&
      open.db == db && image.facet == open.facet && base.database == db && base.term == term &&
      base.through == image.image->history.plan().through && writes.boundTo(history, sizes, owner) &&
      image.ownsWriter && image.ownsWriter(history, owner) && writes.empty() && !writes.fenced(),
      "foreign or reused writer binding");
  // The resampled, post-reopen WAL must describe the exact saved
  // boundary. A valid header and matching salts do not prove its length
  // or the two rolling checksums at the end of that frame.
  KJ_REQUIRE(open.prepared.has_value() == image.image->physical.has_value(),
      "missing or unexpected prepared WAL");
  if (open.prepared) {
    auto& tip = image.image->physical->tip;
    auto& prepared = *open.prepared;
    auto& p = prepared.position;
    KJ_REQUIRE(open.storageId == tip.storageId && prepared.frames == tip.frames &&
        (!tip.frames || prepared.end == std::string_view(
            reinterpret_cast<const char*>(tip.end.data()), tip.end.size())), "different prepared WAL");
    KJ_REQUIRE(image.image->reused == p && p.through == base.through &&
        p.checksum == image.image->history.checksum(), "WAL does not cover the opening image");
  }
  auto receiver = kj::heap<WriterFrames>(std::move(open), writes, history, owner,
      image.writerCurrent, image.ownerCurrent, *image.delivered);
  // A timeout can destroy this receiver before a cumulative partner
  // answer arrives. Follow the original log for the ledger's lifetime.
  writes.confirmations = owner.observeConfirmed(db, base.term, [&history, &sizes](uint64_t through) {
    const auto& end = history.current();
    KJ_REQUIRE(history.confirmed(end.database, end.term, through), "stale size history");
    sizes.sizeChanged(history);
  });
  *image.writerBound = true;
  return receiver;
}

kj::Own<WriterFrames> WriterFrames::continueOpen(WriterFrames& old, NodeImage& next,
    OwnerWrites& writes, SizeHistory& history, ObjectSize& sizes, OwnerLog& owner) {
  KJ_REQUIRE(old.ready && !old.current() && old.writes.drainable() &&
      old.position() == history.current().through && !next.image->physical,
      "unsettled or unrelated SQLite continuation");
  auto open = old.open;
  open.prepared.reset();
  auto stream = bind(next, std::move(open), writes, history, sizes, owner);
  stream->wal = old.wal;
  stream->generation = old.generation;
  stream->lastRequest = old.lastRequest;
  stream->delivered.tip = old.delivered.tip;
  writes.last = old.writes.last;
  return stream;
}

kj::Promise<uint64_t> serveWriter(NodeImage image, ShipperOpen open, OwnerWrites& writes,
    SizeHistory& history, ObjectSize& sizes, OwnerLog& owner, kj::Own<kj::AsyncIoStream> admission,
    kj::Own<kj::AsyncIoStream> frames, std::function<uint64_t()> deadline) {
  auto& db = image.image->history.database();
  auto receiver = WriterFrames::bind(image, std::move(open), writes, history, sizes, owner);
  bool accepting = true;
  auto control = [&]() -> kj::Promise<void> {
    co_await serveWriterAdmission(*admission, writes, db,
        [&] { return accepting && image.writerCurrent(); });
    KJ_REQUIRE(!writes.interrupted(), "writer disconnected during publication");
  };
  auto deliver = [&]() -> kj::Promise<void> {
    while (co_await receiver->receive(*frames, deadline)) {}
    accepting = false;
  };
  co_await kj::joinPromisesFailFast(kj::arr(control(), deliver()));
  KJ_REQUIRE(writes.empty() && !writes.fenced(), "writer closed with unresolved publication");
  co_return receiver->position();
}

kj::Promise<bool> WriterFrames::receive(kj::AsyncIoStream& stream, std::function<uint64_t()> deadline) {
  kj::byte prefix[4];
  auto n = co_await stream.tryRead(prefix, 4, 4);
  if (!n) co_return false;
  KJ_REQUIRE(n == 4, "truncated shipper length");
  uint32_t size = 0;
  for (size_t i = 0; i < 4; ++i) size |= uint32_t(prefix[i]) << (8 * i);
  // MSG_FRAMES has four u16 strings, one type, six u64s, eight u32s,
  // one header flag and optionally a 32-byte WAL header. All frame bytes
  // must already have a settled reservation before the shipper can send.
  constexpr uint64_t envelope = 4 * (2 + UINT16_MAX) + 1 + 6 * 8 + 8 * 4 + 1 + 32;
  KJ_REQUIRE(size && size <= envelope + pendingBytes(), "unreserved WAL delivery");
  std::string body(size, 0);
  auto got = co_await stream.tryRead(body.data(), size, size);
  KJ_REQUIRE(got == size, "truncated WAL delivery");
  auto [request, result] = co_await deliver(std::move(body), deadline());
  KJ_REQUIRE(result == Confirmation::CONFIRMED && current(), "unconfirmed WAL delivery");
  // Threaded WAL revision 1, length 10, MSG_ACK, request, ACK_OK.
  kj::byte ack[14] = {10, 0, 0, 0, 1};
  for (size_t i = 0; i < 8; ++i) ack[5 + i] = kj::byte(request >> (8 * i));
  co_await stream.write(kj::arrayPtr(ack, sizeof(ack)));
  co_return true;
}

kj::Promise<WriterFrames::Reply> WriterFrames::deliver(std::string body, uint64_t deadlineMs) {
  KJ_REQUIRE(ready && leased(), "inactive WAL receiver");
  ready = false;
  uint64_t request;
  auto record = readShippedCommitBatch(body, open.id, request);
  std::string().swap(body);
  KJ_REQUIRE(request > lastRequest && record.objectName == open.objectName &&
      record.storageId == open.storageId && record.facetId == (open.local ? open.local->facet : open.db.number) &&
      record.parentFacetId == (open.local ? open.local->parent : open.facet ? open.facet->parent : 0) &&
      record.facetName == (open.facet ? open.facet->name : ""), "foreign or repeated WAL request");
  KJ_REQUIRE(!lastRequest || (record.generation == generation ? record.header.empty() :
      record.generation > generation && !record.header.empty() && record.firstFrame == 1),
      "WAL generation changed without a new header");
  auto batch = writes.deliveries(record.firstFrame, record.frames, record.commits,
      record.pageSize, record.frameBytes);
  std::string error;
  KJ_REQUIRE(wal.apply(record, &error), "invalid shipped WAL", error.c_str());
  // Every entry was committed under its own live grant. A fence
  // stops new grants and replies, but cannot undo local publication.
  // Give the complete verified batch to the original log before
  // awaiting a vote. Losing the first reply must not orphan its tail.
  auto replies = kj::heapArrayBuilder<kj::Promise<Confirmation>>(batch.size());
  size_t at = 0;
  for (auto& [offer, unixMs]: batch) {
    KJ_REQUIRE(offer.database == open.db && leased(), "lost original owner before append");
    CommitFrames payload{unixMs, offer.pageSize, record.frameBytes.substr(at, offer.bytes()),
        offer.alarmDueUnixMs};
    at += offer.bytes();
    auto ticket = writes.take(offer.attempt, offer.firstFrame, offer.pageSize, payload.frames);
    replies.add(owner.append(std::move(ticket), std::move(payload), deadlineMs));
  }
  lastRequest = request;
  generation = record.generation;
  auto answers = replies.finish();
  auto result = Confirmation::CONFIRMED;
  for (auto& answer: answers) {
    auto status = co_await kj::mv(answer);
    // The owner has already assigned the number and owns the flush.
    // A lost reply cannot release its charge or rewind a following batch.
    ++through;
    if (status == Confirmation::NOT_CONFIRMED || !current()) result = Confirmation::NOT_CONFIRMED;
  }
  ready = true;
  if (result == Confirmation::NOT_CONFIRMED) co_return Reply{request, result};
  // Bind the checkpoint to the exact last confirmed frame, including
  // both salts and both rolling checksums. The first eight bytes of the
  // frame are the page number and commit marker.
  WalTip tip{open.storageId, open.id, through, record.pageSize,
      uint32_t(uint64_t(record.firstFrame) + record.frames - 1), {}};
  auto end = record.frameBytes.size() - record.pageSize - tip.end.size();
  std::copy_n(record.frameBytes.data() + end, tip.end.size(), tip.end.begin());
  delivered.tip = std::move(tip);
  co_return Reply{request, result};
}

}  // namespace coworkerd::data
