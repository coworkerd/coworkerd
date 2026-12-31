#pragma once

#include <kj/async-io.h>
#include <kj/debug.h>

#include <cstdint>

// The bytes between the node and the kernel after a CONNECT was answered with 200. Each direction is a sequence of
// records: a length of 4 bytes, big-endian, and that many bytes of content, at most MAX_RECORD_BYTES. A length of 0 says
// that the direction has ended normally, and nothing follows it. A direction that closes without one was cut. Only a
// record tells an end: a closed socket looks the same after both.
namespace coworkerd::egress {

constexpr size_t MAX_RECORD_BYTES = 16384;
constexpr size_t RECORD_LENGTH_BYTES = 4;

class RecordReader {
public:
  explicit RecordReader(kj::AsyncInputStream& input,
      kj::Array<kj::byte> buffer = kj::heapArray<kj::byte>(MAX_RECORD_BYTES))
      : input(input), buffer(kj::mv(buffer)) {
    KJ_REQUIRE(this->buffer.size() == MAX_RECORD_BYTES);
  }
  KJ_DISALLOW_COPY_AND_MOVE(RecordReader);

  enum class Kind {
    CONTENT,
    END,      // the direction has ended normally; the next one is CLOSED or INVALID
    CLOSED,   // the other side is gone: a cut, unless END came before
    INVALID,  // a longer length, or anything after an end
  };
  struct Record {
    Kind kind;
    kj::ArrayPtr<const kj::byte> content;  // whole, never empty; valid until the next call
  };
  // One call at a time. An incomplete record of a direction that was cut is dropped. A read that fails is a cut.
  kj::Promise<Record> next();

private:
  kj::AsyncInputStream& input;
  bool reading = false, ended = false, invalid = false;
  kj::Array<kj::byte> buffer;
};

class RecordWriter {
public:
  explicit RecordWriter(kj::AsyncOutputStream& output): output(output) {}
  KJ_DISALLOW_COPY_AND_MOVE(RecordWriter);

  // Nothing for no bytes: a length of 0 would be an end. More than one record for more than MAX_RECORD_BYTES.
  kj::Promise<void> content(kj::ArrayPtr<const kj::byte> bytes);
  // The direction has ended once this resolves, and not before: an end that is still queued is lost with the stream.
  kj::Promise<void> end();
  bool hasEnded() const { return state == State::ENDED; }

private:
  // A record whose write failed or was cancelled may be on the wire in part. What followed it would be taken for the
  // rest of it, so nothing is written any more.
  enum class State { OPEN, WRITING, ENDED } state = State::OPEN;
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes, State next);
  kj::AsyncOutputStream& output;
};

}  // namespace coworkerd::egress
