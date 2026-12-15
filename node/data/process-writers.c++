#include "process-writers.h"

namespace coworkerd::data {
namespace {
constexpr uint32_t REVISION = 3;
enum class Action: uint8_t {
  SELECT = 1, PAGES, VERIFIED, ATTACH, PROPOSE, COMMITTED, ROLLED_BACK,
  RECOVERY_REQUIRED, RECORD
};

struct Input {
  std::string_view rest;
  std::string_view take(size_t size) {
    KJ_REQUIRE(size <= rest.size(), "short writer message");
    auto result = rest.substr(0, size);
    rest.remove_prefix(size);
    return result;
  }
  uint64_t read(size_t width) {
    uint64_t value = 0;
    auto bytes = take(width);
    for (auto i = width; i; --i) value = value * 256 + uint8_t(bytes[i - 1]);
    return value;
  }
  uint8_t byte() { return read(1); }
  uint32_t word() { return read(4); }
  uint64_t id() { return read(8); }
  std::string text() { return std::string(take(read(2))); }
  void end() const { KJ_REQUIRE(rest.empty(), "long writer message"); }
};
struct Output {
  std::string bytes;
  void put(uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i) bytes.push_back(char(value >> (8 * i)));
  }
  void byte(uint8_t value) { put(value, 1); }
  void word(uint32_t value) { put(value, 4); }
  void id(uint64_t value) { put(value, 8); }
};

uint8_t status(admission::Answer result) {
  switch (result) {
    case admission::Answer::ACCEPT: return 0;
    case admission::Answer::OBJECT_SIZE: return 3;
    case admission::Answer::QUOTA: return 4;
    default: return 1;
  }
}
}  // namespace

struct ProcessWriters::Slot {
  WriterRoute route;
  NodeImage image;
  OwnerWrites& writes;
  SizeHistory& history;
  ObjectSize& sizes;
  OwnerLog& owner;
  WriterAdmission gate;
  uint64_t binding = 0, open = 0, last = 0;
  uint32_t next = 1, frames = 0;
  bool verified = false, closed = false;
  kj::Own<WriterFrames> receiver;

  Slot(WriterRoute route, NodeImage image, OwnerWrites& writes, SizeHistory& history,
      ObjectSize& sizes, OwnerLog& owner)
      : route(std::move(route)), image(std::move(image)), writes(writes), history(history),
        sizes(sizes), owner(owner), gate(writes) {}

  const Database& database() const { return image.image->history.database(); }

  void select(Output& out) {
    auto& position = image.image->recovered.database;
    auto& cursor = image.image->physical;
    auto& db = database();
    KJ_REQUIRE(image.writerCurrent() && !*image.writerBound && !closed &&
        (!cursor || cursor->tip.storageId == route.storageId));
    out.bytes += db.object.namespaceId;
    out.bytes += db.object.objectId;
    out.word(db.number);
    out.id(cursor ? cursor->tip.openId : 0);
    out.id(position.through);
    out.word(position.pageSize);
    out.word(position.pageCount);
    frames = cursor ? cursor->tip.frames : 0;
    out.word(frames);
    if (cursor) {
      auto& end = cursor->tip.end;
      out.bytes.append(reinterpret_cast<const char*>(end.data()), end.size());
    } else {
      out.bytes.append(16, 0);
    }
  }

  void verifyPages(Input& in) {
    auto& recovered = image.image->recovered;
    auto& meta = recovered.database;
    auto width = meta.pageSize;
    KJ_REQUIRE(!verified && image.writerCurrent() && in.word() == next && width &&
        !in.rest.empty() && in.rest.size() <= (256u << 10) && in.rest.size() % width == 0);
    auto lock = 0x40000000u / width + 1;
    while (!in.rest.empty()) {
      KJ_REQUIRE(next <= meta.pageCount && next != lock &&
          ltx::pageChecksum(next, in.take(width)) == recovered.sidecar.checksums.at(next - 1),
          "kernel reopened a different page");
      if (++next == lock) ++next;
    }
  }

  void attach(Input& in) {
    KJ_REQUIRE(verified && open && receiver.get() == nullptr && in.id() == open && in.word() == frames);
    ShipperOpen input{open, database(), route.objectName, route.storageId, image.facet};
    input.local = ShipperOpen::Local{route.facet, route.parent};
    if (auto& cursor = image.image->physical) {
      auto& tip = cursor->tip;
      auto& position = image.image->reused;
      KJ_REQUIRE(position.has_value());
      input.prepared.emplace(ShipperOpen::Prepared{database(), *position, tip.pageSize, tip.frames, {}, {}});
      if (tip.frames) {
        input.prepared->header = in.take(32);
        input.prepared->end.assign(reinterpret_cast<const char*>(tip.end.data()), tip.end.size());
      }
    }
    in.end();
    receiver = WriterFrames::bind(image, std::move(input), writes, history, sizes, owner);
  }

  uint8_t admit(Action action, Input& in) {
    using Result = admission::Action;
    KJ_REQUIRE(receiver.get() && !closed);
    WriteAttempt attempt{in.id(), in.id()};
    if (action == Action::PROPOSE) {
      KernelWrite offer{database(), attempt, in.word(), in.word(), in.word(), in.word(), in.word()};
      in.end();
      auto result = gate.propose(std::move(offer), image.writerCurrent());
      if (result != admission::Answer::ACCEPT) return status(result);
      // SQLite is at the final publication check. Reserve and check in
      // the same log-loop turn, before emitting the only grant.
      result = gate.answer(Result::LIVE, attempt, image.writerCurrent());
      if (result != admission::Answer::ACCEPT) gate.answer(Result::ROLLED_BACK, attempt, false);
      return status(result);
    }
    in.end();
    switch (action) {
      case Action::COMMITTED: return status(gate.answer(Result::COMMITTED, attempt, false));
      case Action::ROLLED_BACK: return status(gate.answer(Result::ROLLED_BACK, attempt, false));
      case Action::RECOVERY_REQUIRED: return status(gate.answer(Result::RECOVERY_REQUIRED, attempt, false));
      default: KJ_FAIL_REQUIRE("unknown WAL action");
    }
  }
};

ProcessWriters::ProcessWriters(uint32_t pid, uint64_t generation): pid(pid), generation(generation) {
  KJ_REQUIRE(pid && generation);
}
ProcessWriters::~ProcessWriters() noexcept { disconnect(); }

void ProcessWriters::registerWriter(WriterRoute route, NodeImage image, OwnerWrites& writes,
    SizeHistory& history, ObjectSize& sizes, OwnerLog& owner) {
  auto& db = image.image->history.database();
  KJ_REQUIRE(!stopped && !route.objectName.empty() && !route.uniqueKey.empty() &&
      db.object.namespaceId.size() == 64 && db.object.objectId.size() == 64 &&
      route.storageId.size() == 64 && bool(route.facet) == bool(db.number) &&
      (image.facet ? image.facet->name == route.name : route.name.empty() && !route.parent) &&
      image.writerCurrent() && image.ownsWriter(history, owner) &&
      writes.boundTo(history, sizes, owner) && !*image.writerBound);
  auto key = route.objectName + "/" + std::to_string(route.facet);
  KJ_REQUIRE(!routes.contains(key));
  routes.emplace(std::move(key), std::make_unique<Slot>(std::move(route), std::move(image),
      writes, history, sizes, owner));
}

void ProcessWriters::disconnect() noexcept {
  if (stopped) return;
  stopped = true;
  for (auto& [id, slot]: bindings) slot->gate.disconnect();
}

uint64_t ProcessWriters::pendingBytes() const {
  uint64_t total = 0;
  for (auto& [id, slot]: bindings) total += slot->writes.committedBytes();
  return total;
}

kj::Promise<std::string> ProcessWriters::receive(std::string body, uint64_t deadlineMs) {
  KJ_ON_SCOPE_FAILURE(disconnect());
  Input in{body};
  Output out;
  auto type = in.byte();
  if (!negotiated) {
    KJ_REQUIRE(!stopped && type == 1 && in.word() == pid);
    in.id();  // Child monotonic time.
    KJ_REQUIRE(in.word() == REVISION && in.id() == generation, "writer binding revision or generation mismatch");
    in.end();
    negotiated = true;
    out.byte(5);
    out.word(REVISION);
    out.id(generation);
    co_return std::move(out.bytes);
  }
  KJ_REQUIRE(ready());
  auto id = in.id();
  KJ_REQUIRE(id);
  if (type == 12) {
    auto binding = in.id();
    auto action = static_cast<Action>(in.byte());
    KJ_REQUIRE(binding);
    out.byte(9);
    out.id(id);
    out.id(binding);
    out.byte(static_cast<uint8_t>(action));
    out.byte(0);
    if (action == Action::SELECT) {
      WriterRoute route{in.text(), in.text(), in.text(), in.word(), in.word(), in.text()};
      in.end();
      auto found = routes.find(route.objectName + "/" + std::to_string(route.facet));
      KJ_REQUIRE(found != routes.end() && !bindings.contains(binding), "unregistered WAL selection");
      auto& slot = *found->second;
      KJ_REQUIRE(!slot.binding && route == slot.route, "wrong dispatched database");
      slot.select(out);
      slot.binding = binding;
      slot.last = id;
      bindings.emplace(binding, &slot);
    } else {
      auto& slot = *bindings.at(binding);
      KJ_REQUIRE(!slot.closed && id > slot.last, "replayed WAL binding action");
      slot.last = id;
      switch (action) {
        case Action::PAGES: slot.verifyPages(in); break;
        case Action::VERIFIED:
          KJ_REQUIRE(!slot.verified && slot.image.writerCurrent() &&
              slot.next > slot.image.image->recovered.database.pageCount, "incomplete kernel verification");
          slot.verified = true;
          break;
        case Action::ATTACH: slot.attach(in); break;
        case Action::RECORD: {
          KJ_REQUIRE(slot.receiver.get() && slot.image.writerCurrent() && !slot.gate.pending());
          WalTip tip{slot.route.storageId, in.id(), in.id(), in.word(), in.word(), {}};
          in.take(tip.end.size()).copy(reinterpret_cast<char*>(tip.end.data()), tip.end.size());
          in.end();
          KJ_REQUIRE(tip.openId == slot.open);
          auto sum = slot.image.checksumAt(tip.through);
          co_await slot.image.recordCursor(WalCursor{std::move(tip), sum});
          KJ_REQUIRE(ready() && slot.image.writerCurrent());
          break;
        }
        case Action::PROPOSE: out.bytes.back() = char(slot.admit(action, in)); break;
        default:
          // Settlement is ordered before any following FRAMES and
          // carries no reply. A lost connection keeps the original hold.
          slot.admit(action, in);
          out.bytes.clear();
          break;
      }
    }
  } else if (type == 3) {
    auto key = in.text();
    auto& slot = *routes.at(key);
    auto& route = slot.route;
    KJ_REQUIRE(!slot.closed && !slot.open && slot.verified && slot.image.writerCurrent() &&
        !opens.contains(id) && route.objectName == in.text() && route.storageId == in.text() &&
        route.facet == in.word() && route.parent == in.word() && route.name == in.text());
    auto salts = in.take(8);
    KJ_REQUIRE(in.word() == slot.frames);
    if (slot.frames) {
      auto& end = slot.image.image->physical->tip.end;
      for (size_t i = 0; i < salts.size(); ++i)
        KJ_REQUIRE(uint8_t(salts[i]) == end[i ^ 3], "different WAL generation");
    }
    in.take(32);  // File sizes and timings are not evidence of the selected position.
    in.end();
    slot.open = id;
    opens.emplace(id, &slot);
    out.byte(7);
    out.id(id);
    out.byte(0);
  } else if (type == 2) {
    auto& slot = *opens.at(id);
    KJ_REQUIRE(slot.receiver.get() && !slot.closed);
    auto request = co_await slot.receiver->deliver(std::move(body), deadlineMs);
    KJ_REQUIRE(ready() && slot.image.writerCurrent());
    out.byte(1);
    out.id(request);
    out.byte(0);
    co_return std::move(out.bytes);
  } else if (type == 4) {
    auto& slot = *opens.at(id);
    KJ_REQUIRE(slot.receiver.get() && !slot.closed &&
        in.text() == slot.route.objectName + "/" + std::to_string(slot.route.facet));
    in.take(48);
    in.text();
    in.id();
  } else if (type == 13) {
    auto& slot = *bindings.at(id);
    KJ_REQUIRE(slot.receiver.get() == nullptr);
    slot.closed = true;
    bindings.erase(id);
    if (slot.open) opens.erase(slot.open);
  } else if (type == 7) {
    auto& slot = *opens.at(id);
    KJ_REQUIRE(!slot.closed && in.text() == slot.route.objectName + "/" + std::to_string(slot.route.facet));
    in.take(16);
    in.end();
    slot.closed = true;
    slot.gate.disconnect();
    opens.erase(id);
    bindings.erase(slot.binding);
  } else {
    KJ_FAIL_REQUIRE("unexpected writer message", type);
  }
  in.end();
  co_return std::move(out.bytes);
}
}  // namespace coworkerd::data
