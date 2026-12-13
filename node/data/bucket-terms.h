#pragma once

#include "terms.h"
#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>
#include <utility>

namespace coworkerd { class ListingProgress; }

namespace coworkerd::data {

// Bind one acquisition to its namespace, tenant mapping, cluster and local
// membership epoch. The same bindings apply to background acquisitions.
struct TermChecks {
  std::function<bool()> live;                       // lease clock and local fences
  std::function<kj::Promise<void>()> marker;         // checked cluster id and features
  std::function<kj::Promise<bool>()> active;         // current mapping and namespaceActive
  std::function<kj::Promise<bool>(std::string)> retired;
};

// docs/durable-data-format.md §§6.1–6.5. Objects is the node's ObjectStore
// or a controlled store. The codecs use the verified bucket format. Terms,
// starts and releases are immutable for the life of the namespace.
template <class Objects, class Codecs, class Progress = ListingProgress>
class BucketTerms final: public TermStore {
public:
  BucketTerms(Objects& objects, Codecs codecs, Shard shard, Member member, TermChecks checks)
      : objects(objects), codecs(std::move(codecs)), shard(std::move(shard)),
        member(std::move(member)), checks(std::move(checks)) {}

  kj::Promise<bool> active(Shard scope) override {
    requireScope(scope);
    auto result = co_await checks.active();
    checkLive();
    co_return result;
  }

  kj::Promise<void> checkMarker() override {
    checkLive();
    co_await checks.marker();
    checkLive();
  }

  kj::Promise<std::optional<TermRecord>> latest(Shard scope) override {
    requireScope(scope);
    Progress progress;
    uint64_t highest = 0;
    std::string cursor;
    do {
      auto page = co_await objects.listPage(epochsPrefix(scope), 1000, cursor);
      checkLive();
      progress.advance(page.nextToken);
      for (auto& item : page.objects) {
        auto parsed = parseKey(item.key);
        auto epoch = parsed ? std::get_if<EpochKey>(&*parsed) : nullptr;
        if (epoch && epoch->kind == EpochKey::TERM && epoch->shard == scope) {
          highest = std::max(highest, epoch->number);
        }
      }
      cursor = std::move(page.nextToken);
    } while (!cursor.empty());
    if (!highest) co_return std::nullopt;
    co_return co_await readTerm(highest);
  }

  kj::Promise<std::optional<TermRecord>> previous(Shard scope, uint64_t before) override {
    requireScope(scope);
    if (before <= 1) co_return std::nullopt;
    // A gap is an error. Do not walk around it to a lower term.
    co_return co_await readTerm(before - 1);
  }

  kj::Promise<bool> createTerm(TermRecord proposal) override {
    requireScope(proposal.shard);
    KJ_REQUIRE(proposal.owner.nodeId == member.nodeId && proposal.owner.nodeEpoch == member.nodeEpoch,
        "term belongs to another membership epoch");
    auto bytes = codecs.encodeTerm(proposal);
    auto winner = co_await create({shard, proposal.number, EpochKey::TERM}, bytes);
    // Keep the original bytes, including the nonce. Re-encoding a decoded
    // record could erase an unknown field and turn another write into ours.
    co_return winner == bytes;
  }

  kj::Promise<Start> createStart(Shard scope, uint64_t number, Start intent) override {
    requireScope(scope);
    auto winner = co_await create({scope, number, EpochKey::START}, codecs.encodeStart(intent));
    auto result = codecs.decodeStart(winner);
    KJ_REQUIRE(result.has_value(), "invalid term start");
    co_return *result;
  }

  kj::Promise<bool> released(Shard scope, uint64_t number) override {
    requireScope(scope);
    auto response = co_await objects.get(key(EpochKey{scope, number, EpochKey::RELEASED}));
    checkLive();
    if (response.status == 404) co_return false;
    requireStorage(response.status == 200, "cannot read release");
    auto release = codecs.decodeRelease(response.bytes);
    KJ_REQUIRE(release.has_value() && release->shard == scope && release->number == number,
        "invalid release identity");
    auto record = co_await readTerm(number);
    KJ_REQUIRE(record.owner.nodeId == release->owner.nodeId && record.owner.nodeEpoch == release->owner.nodeEpoch,
        "release belongs to another owner");
    co_return true;
  }

  kj::Promise<bool> declaredLost(std::string nodeId) override {
    checkLive();
    auto result = co_await checks.retired(std::move(nodeId));
    checkLive();
    co_return result;
  }

private:
  Objects& objects;
  Codecs codecs;
  Shard shard;
  Member member;
  TermChecks checks;

  void checkLive() const { KJ_REQUIRE(checks.live(), "shard acquisition fenced"); }
  void requireScope(const Shard& scope) const {
    KJ_REQUIRE(scope == shard, "unrelated shard");
    checkLive();
  }

  kj::Promise<std::string> read(std::string name) {
    auto response = co_await objects.get(std::move(name));
    checkLive();
    requireStorage(response.status == 200, "cannot establish immutable term record");
    co_return std::move(response.bytes);
  }

  kj::Promise<TermRecord> readTerm(uint64_t number) {
    auto bytes = co_await read(key(EpochKey{shard, number, EpochKey::TERM}));
    auto term = codecs.decodeTerm(bytes);
    KJ_REQUIRE(term.has_value() && term->number == number && term->shard == shard, "invalid term identity");
    co_return std::move(*term);
  }

  kj::Promise<std::string> create(EpochKey target, std::string bytes) {
    auto name = key(target);
    checkLive();
    bool created = false;
    try {
      created = (co_await objects.createOnce(name, bytes)).created;
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
    }
    checkLive();
    if (created) co_return std::move(bytes);
    // A 409 can mean another write is still in flight. Only a successful
    // read establishes the winner. Never dispatch another PUT here.
    co_return co_await read(std::move(name));
  }
};

}  // namespace coworkerd::data
