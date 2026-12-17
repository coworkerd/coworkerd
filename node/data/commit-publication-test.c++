#include "commit-publication.h"

#include <array>
#include <stdexcept>

namespace {
using namespace coworkerd::data;

void expect(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

// Stand in for the two independent comparisons in the admission guard.
bool admits(uint64_t recordBytes, uint64_t peerLimit, std::optional<CommitPublication> file) {
  return recordBytes <= peerLimit && file && file->encodedBytes <= file->singleRequestBytes;
}

constexpr uint64_t request = 68ull << 20;
constexpr uint64_t largerPeerLimit = 80ull << 20;
const auto owner = ltxBlockEncoder({3, 0}, request);

void boundaries() {
  // The largest default bound is reached with the smallest legal pages.
  uint64_t maximum = 0;
  for (uint32_t page = 512; page <= 65536; page *= 2) {
    auto stride = 24 + page;
    auto frames = 67104768 / stride;
    auto file = commitPublication(page, frames * stride, owner);
    expect(admits(67104768, 67104768, file), "default peer limit outgrew a conditional request");
    maximum = std::max(maximum, file->encodedBytes);
  }
  expect(maximum == 70735306, "incomplete v3 bound");

  constexpr uint64_t frameBytes = 18432ull * (4096 + 24);
  constexpr uint64_t recordBytes = frameBytes + 256;
  auto file = commitPublication(4096, frameBytes, owner);
  expect(recordBytes < largerPeerLimit && file && file->encodedBytes > request &&
      !admits(recordBytes, largerPeerLimit, file), "raised peer limit bypassed the solo upload check");

  auto exact = ltxBlockEncoder({3, 0}, file->encodedBytes);
  expect(admits(recordBytes, recordBytes, commitPublication(4096, frameBytes, exact)), "refused equality");
  expect(!admits(recordBytes, recordBytes - 1, commitPublication(4096, frameBytes, exact)), "lost peer check");
  --exact.singleRequestBytes;
  expect(!admits(recordBytes, largerPeerLimit, commitPublication(4096, frameBytes, exact)),
      "admitted one encoded byte over the request limit");
}

void sharedLimit() {
  struct Limits { uint64_t recordLimit, encodedSmallLogLimit; };
  struct Upload { uint64_t singleRequestBytes; };
  struct Proposal { uint32_t pageSize; uint64_t encodedSmallLogBytes, recordBytes; uint32_t finalPageCount; };
  auto other = ltxBlockEncoder({3, 0}, request - 1);
  for (bool solo: {false, true}) {
    PublicationPolicy policy(owner, solo ? std::vector<CommitEncoder>{} : std::vector{other});
    auto limit = solo ? request : request - 1;
    Limits guard{largerPeerLimit, 0};
    Upload upload{0};
    auto partner = policy.configure(guard, upload, [](uint64_t value) { return value; });
    expect(guard.encodedSmallLogLimit == limit && upload.singleRequestBytes == limit &&
        partner == limit && guard.recordLimit == largerPeerLimit, "inconsistent publication limits");
    Proposal proposed{4096, 1, 4300, 1};
    ++guard.recordLimit;
    expect(policy.prepare(guard, proposed, 4120) &&
        proposed.encodedSmallLogBytes == commitPublication(4096, 4120, owner)->encodedBytes,
        "peer policy affected the bound");
    expect(!policy.prepare(guard, proposed, 4119) && !proposed.encodedSmallLogBytes, "stale bound admitted");
    proposed.recordBytes = guard.recordLimit + 1;
    expect(!policy.prepare(guard, proposed, 4120), "peer limit ignored");
    proposed.recordBytes = guard.recordLimit;
    expect(policy.prepare(guard, proposed, 4120), "peer equality refused");
    expect(!policy.prepare(guard, proposed, 18432ull * 4120), "oversize encoding admitted");
    expect(!policy.prepare(guard, proposed, 0), "missing frames for a nonempty image");
    proposed.finalPageCount = 0;
    expect(policy.prepare(guard, proposed, 0) && proposed.encodedSmallLogBytes == owner.bound(4096, 0),
        "forgot the overhead for an empty image");
    ++guard.encodedSmallLogLimit;
    expect(!policy.prepare(guard, proposed, 4120), "admitted under a different request policy");
  }
  for (auto invalid: {CommitEncoder{}, CommitEncoder{request, nullptr}, ltxBlockEncoder({3, 0}, 0)}) {
    try {
      PublicationPolicy policy(owner, {invalid});
    } catch (const std::invalid_argument&) { continue; }
    throw std::runtime_error("configured an unknown partner encoder");
  }
}

void switching(kj::WaitScope& wait) {
  enum Scenario { FIT, EXPANDS, LOWER_PEER, INCOMPLETE, ADMISSION, FLUSH, BLOCKED };
  for (auto mode: {FIT, EXPANDS, LOWER_PEER, INCOMPLETE, ADMISSION, FLUSH, BLOCKED}) {
    constexpr uint64_t bytes = 4300;
    auto limit = owner.bound(4096, 1).value();
    auto partner = ltxBlockEncoder({3, 0}, limit);
    if (mode == EXPANDS) {
      partner.bound = [](uint32_t size, uint64_t n) -> std::optional<uint64_t> {
        return owner.bound(size, n).value() + 1;
      };
    }
    auto peer = mode == LOWER_PEER ? bytes - 1 : bytes;
    uint64_t revision = 1;
    bool stopped = false, settled = false, draining = false, debt = true, installed = false;
    auto scanned = kj::newPromiseAndFulfiller<void>();
    auto disk = kj::newPromiseAndFulfiller<void>();
    auto upload = kj::newPromiseAndFulfiller<void>();
    PublicationSwitch change{
      [&] { return revision; },
      [&](PublicationSwitch::Check check) -> kj::Promise<bool> {
        auto fits = check(bytes, 4096, 4120, false);
        expect(fits == (mode != EXPANDS && mode != LOWER_PEER), "wrong encoding or peer bound");
        co_await scanned.promise;
        co_return mode != INCOMPLETE;
      },
      [&] { stopped = true; },
      [&]() -> kj::Promise<void> {
        expect(stopped, "settled before fencing");
        co_await disk.promise;
        settled = true;
      },
      [&]() -> kj::Promise<void> {
        expect(settled, "drained before late flush");
        draining = true;
        co_await upload.promise;
        if (mode != BLOCKED) debt = false;
      },
      [&] { return !debt; },
      [&](PublicationPolicy policy, uint64_t bound) {
        expect(bound == peer && policy.fits(peer, bytes, 4096, 4120) ==
            (mode != EXPANDS && mode != LOWER_PEER), "installed different limits");
        installed = true;
      }};
    auto pending = change.change(PublicationPolicy(owner, {partner}), peer);
    expect(!pending.poll(wait) && !stopped && !installed, "installed during inventory");
    if (mode == ADMISSION || mode == FLUSH || mode == BLOCKED) ++revision;
    scanned.fulfiller->fulfill();
    if (mode == FIT) {
      pending.wait(wait);
      expect(installed && !stopped, "compatible policy blocked admission");
      continue;
    }
    expect(!pending.poll(wait) && stopped && !draining && !installed, "late writes bypassed fence");
    disk.fulfiller->fulfill();
    expect(!pending.poll(wait) && draining && !installed, "skipped old publisher");
    upload.fulfiller->fulfill();
    if (mode == BLOCKED) {
      try {
        pending.wait(wait);
        throw std::runtime_error("lost unencodable record");
      } catch (const kj::Exception&) {}
      expect(!installed && debt && stopped, "changed policy with outstanding debt");
    } else {
      pending.wait(wait);
      expect(installed && !debt, "did not install after drain");
    }
  }
}

// A store answer removes the only scanned record while another commit
// takes its place. A count comparison would see no change. Its late disk
// completion must reach the old uploader before the new limit takes effect.
void rolling(kj::WaitScope& wait) {
  constexpr uint64_t peer = 9000;
  auto next = ltxBlockEncoder({3, 0}, owner.bound(4096, 2).value() - 1);
  expect(PublicationPolicy(owner).fits(peer, 8600, 4096, 8240) &&
      !PublicationPolicy(next).fits(peer, 8600, 4096, 8240), "wrong one-byte boundary");
  uint64_t revision = 1;
  bool admission = true, first = true, inflight = false, late = false, installed = false;
  auto scan = kj::newPromiseAndFulfiller<void>();
  auto flush = kj::newPromiseAndFulfiller<void>();
  auto answer = kj::newPromiseAndFulfiller<void>();
  PublicationSwitch gate{
    [&] { return revision; },
    [&](PublicationSwitch::Check check) -> kj::Promise<bool> {
      expect(first && check(4300, 4096, 4120, false), "wrong scanned commit");
      co_await scan.promise;
      co_return true;
    },
    [&] { admission = false; },
    [&]() -> kj::Promise<void> {
      co_await flush.promise;
      expect(!admission && inflight && !first, "lost admitted write");
      inflight = false;
      late = true;
      ++revision;
    },
    [&]() -> kj::Promise<void> {
      expect(late && !inflight, "drained before old flush");
      co_await answer.promise;
      late = false;
      ++revision;
    },
    [&] { return !first && !inflight && !late; },
    [&](PublicationPolicy, uint64_t bound) {
      expect(bound == peer && !admission && !first && !inflight && !late, "cut over before drain");
      installed = true;
    }};
  auto switchOver = gate.change(PublicationPolicy(next), peer);
  expect(!switchOver.poll(wait) && admission, "no concurrent scan");
  inflight = true;
  ++revision;
  first = false;
  ++revision;
  scan.fulfiller->fulfill();
  expect(!switchOver.poll(wait) && !admission && !installed, "skipped the changed inventory");
  flush.fulfiller->fulfill();
  expect(!switchOver.poll(wait) && late && !installed, "forgot old writer");
  answer.fulfiller->fulfill();
  switchOver.wait(wait);
  expect(installed, "never changed policy");
}

void cancelledFence(kj::WaitScope& wait) {
  auto next = [] { return PublicationPolicy(ltxBlockEncoder({3, 0}, 696)); };
  auto delayed = kj::newPromiseAndFulfiller<void>();
  unsigned scans = 0, stopped = 0, settled = 0, drained = 0, installed = 0;
  PublicationPath owner{
    [&](PublicationSwitch::Check) -> kj::Promise<bool> { return ++scans != 1; },
    [&] { ++stopped; },
    [&]() -> kj::Promise<void> { if (++settled == 1) co_await delayed.promise; },
    [&] { ++drained; return kj::READY_NOW; }, [] { return true; }};
  PublicationPath partner = owner;
  NodePublicationSwitch node([] { return 1; }, std::move(owner), std::move(partner),
      [&](PublicationPolicy, uint64_t) { ++installed; });
  {
    auto cancelled = node.change(next(), 900);
    expect(!cancelled.poll(wait) && scans == 1 && stopped == 2 && settled == 1 && !installed,
        "incomplete owner inventory did not fence both paths");
  }
  delayed.fulfiller->fulfill();
  node.change(next(), 900).wait(wait);
  expect(scans == 1 && stopped == 4 && settled == 3 && drained == 2 && installed == 1,
      "cancelled settlement reopened admission");
}

void jointInventory(kj::WaitScope& wait) {
  enum Case { FIT, PARTIAL, RETAINED, LATE, DEBT };
  for (auto mode: {FIT, PARTIAL, RETAINED, LATE, DEBT}) {
    uint64_t revision = 1;
    bool installed = false;
    struct Steps {
      unsigned stop = 0, settle = 0, drain = 0, empty = 0;
      bool all(unsigned n) const { return stop == n && settle == n && drain == n && empty == n; }
    } ownerSteps, partnerSteps;
    bool debt = mode == DEBT;
    auto late = kj::newPromiseAndFulfiller<void>();
    auto scan = kj::newPromiseAndFulfiller<void>();
    auto next = [] { return PublicationPolicy(ltxBlockEncoder({3, 0}, 696)); };
    PublicationPath owners{
      [](PublicationSwitch::Check check) -> kj::Promise<bool> { return check(600, 512, 536, false); },
      [&] { ++ownerSteps.stop; },
      [&] {
        expect(partnerSteps.stop == ++ownerSteps.settle, "owner settled before partner stop");
        return kj::READY_NOW;
      },
      [&] { ++ownerSteps.drain; return kj::READY_NOW; },
      [&] { return ++ownerSteps.empty == ownerSteps.drain; }};
    PublicationPath partners{
      [&](PublicationSwitch::Check check) -> kj::Promise<bool> {
        // The original reservation can exceed the current body size.
        bool fits = check(mode == RETAINED ? 901 : 600, 512, 536, false);
        expect(fits == (mode != RETAINED), "lost original partner reservation");
        co_await scan.promise;
        co_return mode != PARTIAL;
      },
      [&] { ++partnerSteps.stop; },
      [&]() -> kj::Promise<void> {
        if (++partnerSteps.settle == 1) co_await late.promise;
      },
      [&] { ++partnerSteps.drain; return kj::READY_NOW; },
      [&] { ++partnerSteps.empty; return !debt; }};
    NodePublicationSwitch node([&] { return revision; }, std::move(owners), std::move(partners),
        [&](PublicationPolicy, uint64_t limit) { installed = limit == 900; });
    auto change = node.change(next(), 900);
    expect(!change.poll(wait) && !installed && !ownerSteps.stop, "changed during partner inventory");
    expect(kj::runCatchingExceptions([&] { node.change(next(), 900).wait(wait); }) != kj::none,
        "accepted overlapping encoder change");
    if (mode == LATE || mode == DEBT) ++revision;
    scan.fulfiller->fulfill();
    if (mode != FIT) {
      expect(!change.poll(wait) && ownerSteps.stop && partnerSteps.stop && !ownerSteps.drain,
          "missed joint publication fence");
      late.fulfiller->fulfill();
    }
    if (debt) {
      expect(kj::runCatchingExceptions([&] { change.wait(wait); }) != kj::none && !installed,
          "installed with partner debt");
      // A retry still owes the fence. A second scan would see no new admissions.
      debt = false;
      change = node.change(next(), 900);
    }
    change.wait(wait);
    unsigned expected = mode == FIT ? 0 : mode == DEBT ? 2 : 1;
    expect(installed && ownerSteps.all(expected) && partnerSteps.all(expected),
        "wrong joint publication decision");
  }
}

void allWriters() {
  constexpr uint64_t wal = 4096 + 24;
  CommitEncoder larger{request + 1, [](uint32_t, uint64_t) -> std::optional<uint64_t> { return request + 1; }};
  auto stricter = ltxBlockEncoder({3, 0}, request - 1);
  std::array partners{larger, stricter};
  auto proof = commitPublication(4096, wal, owner, partners);
  expect(proof && proof->encodedBytes == request + 1 && proof->singleRequestBytes == request - 1 &&
      !admits(wal + 256, largerPeerLimit, proof), "ignored a writer or its limit");
  std::swap(partners[0], partners[1]);
  expect(!admits(wal + 256, largerPeerLimit, commitPublication(4096, wal, owner, partners)),
      "writer order changed publication safety");
  for (auto unknown: {ltxBlockEncoder({4, 0}, request), ltxBlockEncoder({3, 1}, request),
                     ltxBlockEncoder({3, 0}, 0), CommitEncoder{request,
                         [](uint32_t, uint64_t) -> std::optional<uint64_t> { return {}; }}}) {
    expect(!commitPublication(4096, wal, unknown), "accepted missing owner proof");
    partners[1] = unknown;
    expect(!commitPublication(4096, wal, owner, partners), "accepted missing partner proof");
  }
  expect(!commitPublication(512, UINT64_MAX / 536 * 536, owner), "wrapped encoded size");
  for (uint32_t bad: {0, 256, 513, 131072}) {
    expect(!commitPublication(bad, bad + 24, owner), "invalid SQLite page size");
  }
  expect(!commitPublication(4096, 0, owner) && !commitPublication(4096, wal - 1, owner),
      "partial or absent WAL frame");
}
}  // namespace

int main() {
  boundaries();
  allWriters();
  sharedLimit();
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  jointInventory(wait);
  cancelledFence(wait);
  switching(wait);
  rolling(wait);
}
