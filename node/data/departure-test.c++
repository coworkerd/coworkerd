#include "departure.h"

#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

void expect(bool value, const char* reason) {
  if (!value) throw std::runtime_error(reason);
}

template <class Action>
void reject(Action action) {
  try { action(); } catch (const kj::Exception&) { return; }
  throw std::runtime_error("unsafe departure");
}

const TermRecord old{{std::string(64, 'a'), 2}, 7, {"holder", 1}, "original", "first",
    "restart", 1, {}, 0, {}, 0};

// Substitute for leaving's two permanent callers. In either case a plan
// made before the admission fence cannot be the list used to retire.
void leaving(kj::WaitScope& wait, bool resuming) {
  auto change = kj::newPromiseAndFulfiller<void>();
  bool closed = resuming, stopped = false, opened = false, retired = false;
  unsigned pages = 0;
  std::vector<uint64_t> released;
  auto next = old;
  ++next.number;
  next.nonce = "next";
  DepartureTerms terms{
    [&] {
      expect(closed, "partner admission open");
      stopped = true;
    },
    [&]() -> kj::Promise<void> {
      expect(stopped, "acquisitions not fenced");
      co_await kj::mv(change.promise);
      opened = true;
    },
    [&](std::optional<OwnedPosition> cursor) -> kj::Promise<OwnedPage> {
      ++pages;
      expect(opened, "used initial list");
      if (!cursor) return OwnedPage{{old}, true};
      expect(cursor->shard == old.shard && cursor->number == old.number, "wrong cursor");
      return OwnedPage{{next}, false};
    }
  };
  auto resolve = [&](TermRecord t) -> kj::Promise<bool> {
    expect(opened && closed && stopped && !retired, "unsafe release");
    if (t.number == next.number) released.push_back(t.number);
    return true;  // old was drained during the change
  };
  auto permanent = [&]() -> kj::Promise<void> {
    closed = true;
    co_await terms.visit(old.owner.nodeId, resolve);
    retired = true;
  };
  auto leave = [&]() -> kj::Promise<void> {
    expect(!closed, "unexpected retry");
    co_await permanent();
  };
  auto pending = resuming ? permanent() : leave();
  expect(!pending.poll(wait) && stopped && !pages && !retired, "retired before change settled");
  change.fulfiller->fulfill();
  pending.wait(wait);
  expect(retired && pages == 2 && released == std::vector<uint64_t>{8}, "missed new sole holder");
}

void incomplete(kj::WaitScope& wait) {
  auto other = old;
  other.owner.nodeId = "another";
  for (auto batch: {OwnedPage{{old, old}, false}, OwnedPage{{other}, false}, OwnedPage{{}, true},
                     OwnedPage{{old}, false}}) {
    DepartureTerms terms{[] {}, [] { return kj::Promise<void>(kj::READY_NOW); },
        [&](auto) -> kj::Promise<OwnedPage> { return batch; }};
    auto resolve = [&](TermRecord) -> kj::Promise<bool> {
      return batch.terms.size() != 1 || batch.terms.front().owner.nodeId != old.owner.nodeId;
    };
    reject([&] { terms.visit(old.owner.nodeId, resolve).wait(wait); });
  }
}

struct Directory final: state::NodeDirectory {
  state::NodeRegistration original{old.owner.nodeId, old.instance, old.owner.nodeEpoch};
  state::NodeRegistration current{old.owner.nodeId, "return", 2};
  state::NodeRegistration published = current;
  std::optional<std::string> bound = old.owner.nodeId;
  bool keepOriginal = true, gone = false, live = true, expire = false;

  std::optional<std::string> boundNodeId() const override { return bound; }
  bool recorded(const state::NodeRegistration& value) const override {
    return value == current || (keepOriginal && value == original);
  }
  kj::Promise<std::optional<state::NodeRegistration>> newest(std::string) override {
    return std::optional{published};
  }
  kj::Promise<bool> retired(std::string) override {
    if (expire) live = false;
    return gone;
  }
  kj::Promise<bool> bindAndFlush(state::NodeRegistration) override { return false; }
  bool activateIfCurrent(const state::NodeRegistration&) override { return false; }
};

struct Store {
  TermRecord highest = old, recorded = old;
  std::optional<Start> started = Start::OPEN;
  std::optional<Release> released;
  bool exists = true;
  kj::Promise<bool> active(Shard) { return exists; }
  kj::Promise<std::optional<TermRecord>> latest(Shard) { return std::optional{highest}; }
  kj::Promise<std::optional<TermRecord>> previous(Shard shard, uint64_t before) {
    expect(shard == old.shard && before == old.number + 1, "read another predecessor");
    return std::optional{recorded};
  }
  kj::Promise<std::optional<Start>> start(Shard shard, uint64_t number) {
    expect(shard == old.shard && number == old.number, "read another start");
    return started;
  }
  kj::Promise<std::optional<Release>> release(Shard shard, uint64_t number) {
    expect(shard == old.shard && number == old.number, "read another release");
    return released;
  }
};

void returning(kj::WaitScope& wait) {
  Directory dir;
  Store store;
  SoleHolder guard(dir, dir.current, store, [&] { return dir.live; });
  using Op = SoleHolder<Store>::Operation;
  unsigned sent = 0;
  auto send = [&](TermRecord term) -> kj::Promise<void> {
    ++sent;
    expect(term.number == old.number && term.nonce == old.nonce, "wrote under successor");
    return kj::READY_NOW;
  };
  auto blocked = [&](Op op) {
    auto prior = sent;
    reject([&] { guard.dispatch(old, op, send).wait(wait); });
    expect(sent == prior, "sent before verifying identity");
  };
  blocked(Op::RELEASE);
  auto upload = kj::newPromiseAndFulfiller<void>();
  auto pending = guard.dispatch(old, Op::UPLOAD, [&](TermRecord t) -> kj::Promise<void> {
    co_await send(std::move(t));
    co_await kj::mv(upload.promise);
  });
  expect(!pending.poll(wait) && sent == 1, "missing upload");
  store.highest.number += 2;
  store.highest.owner.nodeId = "successor";
  upload.fulfiller->fulfill();
  pending.wait(wait);
  for (auto op: {Op::UPLOAD, Op::RELEASE}) {
    dir.bound = "other";
    blocked(op);
    dir.bound = old.owner.nodeId;
    dir.keepOriginal = false;
    blocked(op);
    dir.keepOriginal = true;
    dir.gone = true;
    blocked(op);
    dir.gone = false;
    dir.expire = true;
    blocked(op);
    dir.expire = false;
    dir.live = true;
    ++dir.published.epoch;
    blocked(op);
    --dir.published.epoch;
    store.exists = false;
    blocked(op);
    store.exists = true;
    store.recorded.nonce = "other";
    blocked(op);
    store.recorded = old;
    store.recorded.partners.push_back("peer");
    blocked(op);
    store.recorded = old;
    store.started.reset();
    blocked(op);
    store.started = Start::VOID;
    blocked(op);
    store.started = Start::OPEN;
    store.released = Release{old.shard, old.number, old.owner};
    blocked(op);
    store.released.reset();
  }
  guard.dispatch(old, Op::RELEASE, send).wait(wait);
  expect(sent == 2, "missing old release");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  leaving(wait, false);
  leaving(wait, true);
  incomplete(wait);
  returning(wait);
}
