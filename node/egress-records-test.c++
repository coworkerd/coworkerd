#include "egress-records.h"

#include <kj/debug.h>

#include <algorithm>
#include <string>
#include <vector>

namespace {
using namespace coworkerd::egress;
using Kind = RecordReader::Kind;

kj::ArrayPtr<const kj::byte> bytes(const std::string& text) {
  return kj::arrayPtr(reinterpret_cast<const kj::byte*>(text.data()), text.size());
}
std::string length(size_t size) {
  std::string out;
  for (int shift : {24, 16, 8, 0}) out.push_back(static_cast<char>(size >> shift & 0xff));
  return out;
}
const std::string END(4, '\0');

// Takes only so many bytes and then waits, as a full socket does.
class Narrow final: public kj::AsyncOutputStream {
public:
  std::string taken;
  size_t room = 0;
  bool broken = false;
  void open(size_t more) {
    room += more;
    KJ_IF_SOME(f, waiting) { auto ready = kj::mv(f); waiting = kj::none; ready->fulfill(); }
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
    while (data.size() > 0) {
      if (broken) kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "the fixture's reader is gone"));
      const auto size = std::min(room, data.size());
      taken.append(reinterpret_cast<const char*>(data.begin()), size);
      room -= size;
      data = data.slice(size, data.size());
      if (data.size() == 0) break;
      auto paf = kj::newPromiseAndFulfiller<void>();
      waiting = kj::mv(paf.fulfiller);
      co_await paf.promise;
    }
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    for (auto piece : pieces) co_await write(piece);
  }
  kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
private:
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> waiting;
};

// Gives its bytes in the portions asked for by the test, and then ends or fails.
class Slow final: public kj::AsyncInputStream {
public:
  Slow(std::string data, size_t portion, bool fails = false): data(std::move(data)), portion(portion), fails(fails) {}
  kj::Promise<size_t> tryRead(void* buffer, size_t min, size_t max) override {
    size_t done = 0;
    while (done < min) {
      co_await kj::evalLater([] {});
      const auto size = std::min({portion, max - done, data.size() - at});
      if (size == 0) {
        if (fails) kj::throwFatalException(KJ_EXCEPTION(DISCONNECTED, "the fixture's writer reset the connection"));
        break;
      }
      memcpy(static_cast<char*>(buffer) + done, data.data() + at, size);
      at += size;
      done += size;
    }
    co_return done;
  }
private:
  std::string data;
  size_t at = 0;
  const size_t portion;
  const bool fails;
};

void written(kj::WaitScope& wait) {
  Narrow out;
  out.room = 1 << 20;
  RecordWriter writer(out);
  writer.content(bytes("abc")).wait(wait);
  writer.content(nullptr).wait(wait);
  KJ_REQUIRE(out.taken == length(3) + "abc", "no bytes are no record");
  out.taken.clear();
  const std::string large(MAX_RECORD_BYTES * 2 + 5, 'x');
  writer.content(bytes(large)).wait(wait);
  KJ_REQUIRE(out.taken == length(MAX_RECORD_BYTES) + std::string(MAX_RECORD_BYTES, 'x') + length(MAX_RECORD_BYTES) +
      std::string(MAX_RECORD_BYTES, 'x') + length(5) + "xxxxx");
  out.taken.clear();
  KJ_REQUIRE(!writer.hasEnded());
  writer.end().wait(wait);
  KJ_REQUIRE(out.taken == END && writer.hasEnded());
  for (bool again : {true, false}) {
    auto error = KJ_ASSERT_NONNULL(kj::runCatchingExceptions([&] {
      (again ? writer.end() : writer.content(bytes("late"))).wait(wait);
    }));
    KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
  }
  KJ_REQUIRE(out.taken == END, "nothing follows an end");
}

// The write of a record is given up in the middle, at every byte. An end must not complete it.
void torn(kj::WaitScope& wait) {
  const std::string secret = "secret";
  for (size_t taken = 0; taken < 4 + 6; ++taken) {
    for (bool fails : {false, true}) {
      Narrow out;
      out.room = taken;
      RecordWriter writer(out);
      {
        auto writing = writer.content(bytes(secret));
        KJ_REQUIRE(!writing.poll(wait));
        if (fails) {
          out.broken = true;
          out.open(0);
          KJ_REQUIRE(kj::runCatchingExceptions([&] { writing.wait(wait); }) != kj::none);
          out.broken = false;
        }
      }
      out.open(1 << 20);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.end().wait(wait); }) != kj::none);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { writer.content(bytes("more")).wait(wait); }) != kj::none);
      KJ_REQUIRE(out.taken == (length(6) + secret).substr(0, taken), taken);
      KJ_REQUIRE(!writer.hasEnded());
      Slow in(out.taken, 3);
      RecordReader reader(in);
      KJ_REQUIRE(reader.next().wait(wait).kind == Kind::CLOSED, "the other side sees a cut", taken);
    }
  }
}

// An end counts when it is written, not when it is queued.
void endWaits(kj::WaitScope& wait) {
  for (size_t room = 0; room < 4; ++room) {
    Narrow out;
    out.room = room;
    RecordWriter writer(out);
    auto ending = writer.end();
    KJ_REQUIRE(!ending.poll(wait) && !writer.hasEnded(), room);
    out.open(4 - room);
    ending.wait(wait);
    KJ_REQUIRE(out.taken == END && writer.hasEnded());
  }
}

void read(kj::WaitScope& wait) {
  const std::string whole(MAX_RECORD_BYTES, 'w');
  struct Case { std::string sent; std::vector<std::string> contents; std::vector<Kind> last; };
  const auto good = length(3) + "abc" + length(1) + "d";
  const std::vector<Case> cases = {
    {good + END, {"abc", "d"}, {Kind::END, Kind::CLOSED}},
    {good, {"abc", "d"}, {Kind::CLOSED}},
    {END, {}, {Kind::END, Kind::CLOSED}},
    {"", {}, {Kind::CLOSED}},
    {length(MAX_RECORD_BYTES) + whole + END, {whole}, {Kind::END, Kind::CLOSED}},
    // Cut inside a length and inside a content: the whole records before it count, the incomplete one does not.
    {good + END.substr(1), {"abc", "d"}, {Kind::CLOSED}},
    {good + length(3) + "ab", {"abc", "d"}, {Kind::CLOSED}},
    {good + length(3), {"abc", "d"}, {Kind::CLOSED}},
    // What the other side must not send.
    {good + length(MAX_RECORD_BYTES + 1) + whole + "x", {"abc", "d"}, {Kind::INVALID, Kind::INVALID}},
    {length(0x80000000u), {}, {Kind::INVALID}},
    {good + END + "x", {"abc", "d"}, {Kind::END, Kind::INVALID, Kind::INVALID}},
    {good + END + END, {"abc", "d"}, {Kind::END, Kind::INVALID}},
    {END + length(1) + "x", {}, {Kind::END, Kind::INVALID}},
  };
  for (const auto& test : cases) {
    for (size_t portion : {1u, 2u, 3u, 5u, 4096u, 1u << 20}) {
      for (bool fails : {false, true}) {
        Slow in(test.sent, portion, fails);
        RecordReader reader(in);
        for (const auto& content : test.contents) {
          auto record = reader.next().wait(wait);
          KJ_REQUIRE(record.kind == Kind::CONTENT && record.content == bytes(content), portion);
        }
        for (auto kind : test.last) KJ_REQUIRE(reader.next().wait(wait).kind == kind, portion, fails);
      }
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  const std::string mode = argv[1];
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  if (mode == "written") written(wait);
  else if (mode == "torn") torn(wait);
  else if (mode == "end-waits") endWaits(wait);
  else if (mode == "read") read(wait);
  else KJ_FAIL_REQUIRE("unknown case", mode.c_str());
}
