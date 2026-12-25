// The records between the node and the kernel: see egress-records.h.
#include "egress-records.h"

#include <kj/debug.h>

#include <algorithm>

namespace coworkerd::egress {

kj::Promise<RecordReader::Record> RecordReader::next() {
  KJ_REQUIRE(!reading, "a record is being read, or its read was cancelled");
  if (invalid) co_return Record{Kind::INVALID, nullptr};
  reading = true;
  size_t length = 0;
  Kind kind = Kind::CLOSED;
  try {
    kj::byte header[RECORD_LENGTH_BYTES];
    // After an end, one byte is enough to know.
    const size_t least = ended ? 1 : sizeof(header);
    if (co_await input.tryRead(header, least, sizeof(header)) >= least) {
      if (ended) kind = Kind::INVALID;
      else {
        for (auto byte : header) length = length << 8 | byte;
        if (length > MAX_RECORD_BYTES) kind = Kind::INVALID;
        else if (length == 0) kind = Kind::END;
        else if (co_await input.tryRead(buffer.begin(), length, length) == length) kind = Kind::CONTENT;
      }
    }
  } catch (const kj::Exception&) {
    kind = Kind::CLOSED;
  }
  reading = false;
  if (kind == Kind::END) ended = true;
  if (kind == Kind::INVALID) invalid = true;
  co_return Record{kind, kind == Kind::CONTENT ? buffer.first(length) : nullptr};
}

kj::Promise<void> RecordWriter::write(kj::ArrayPtr<const kj::byte> bytes, State next) {
  if (state != State::OPEN)
    kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "this direction has ended, or its last record was cut"));
  KJ_REQUIRE(bytes.size() <= MAX_RECORD_BYTES);
  state = State::WRITING;
  kj::byte header[RECORD_LENGTH_BYTES];
  for (size_t i = 0; i < sizeof(header); ++i)
    header[i] = static_cast<kj::byte>(bytes.size() >> 8 * (sizeof(header) - 1 - i));
  const kj::ArrayPtr<const kj::byte> pieces[] = {kj::arrayPtr(header, sizeof(header)), bytes};
  if (bytes.size() == 0) co_await output.write(pieces[0]);
  else co_await output.write(kj::arrayPtr(pieces));
  state = next;
}

kj::Promise<void> RecordWriter::content(kj::ArrayPtr<const kj::byte> bytes) {
  while (bytes.size() > 0) {
    const auto size = std::min(bytes.size(), MAX_RECORD_BYTES);
    co_await write(bytes.first(size), State::OPEN);
    bytes = bytes.slice(size, bytes.size());
  }
}

kj::Promise<void> RecordWriter::end() { return write(nullptr, State::ENDED); }

}  // namespace coworkerd::egress
