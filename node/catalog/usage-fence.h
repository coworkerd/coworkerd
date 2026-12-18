#pragma once

#include "node-usage.h"

#include <filesystem>
#include <functional>

namespace coworkerd::catalog {

// Local evidence for §12. An absent total in a supplied entry means a
// positively established empty history, never an unsuccessful lookup.
// The authority supplies final totals independently of the legacy GET.
struct UsageBaseline {
  state::UsageProofKey id;
  std::optional<UsageCounts> total;
};

struct UsageOrigin {
  state::Bucket bucket;
  std::string node;
  enum Kind { IMPORTED, FRESH } kind = IMPORTED;
  std::vector<UsageBaseline> evidence;
};

// Distinguish successive attempts on the same key, even across crashes.
struct UsageIntent {
  std::string attempt;
  bool deleting;
  std::string key;
  bool operator==(const UsageIntent&) const = default;
};

template <typename Objects>
struct UsageAuthority {
  // Same lifetime and permanent process exclusion as node admission.
  // Bind to this exact client and verified node directory. The launcher
  // must keep the authority and the fixed client alive through shutdown.
  std::function<bool(const Objects&, const state::Bucket&, const std::string&)> owns;

  // Only for initial provisioning, after excluding all prior producers
  // and settling their PUTs AND DELETEs. FRESH means this identity could
  // never have had legacy charges. Missing local state cannot imply FRESH.
  // Ordinary restarts leave this callback empty.
  std::function<kj::Promise<UsageOrigin>()> provision;

  // Optional external positive evidence that THIS outstanding operation
  // cannot still land. Silence, timeout, election and GET are insufficient.
  // Without such evidence a dirty restart must refuse the writer.
  std::function<kj::Promise<UsageIntent>(UsageIntent)> exclude;
};

namespace usage {

class Journal {
public:
  Journal(const std::filesystem::path& directory, state::Bucket bucket, std::string node);
  ~Journal() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(Journal);
  const state::Bucket bucket;
  const std::string node;
  bool provisioned() const;
  void provision(UsageOrigin);
  kj::Promise<void> publish(std::function<kj::Promise<void>(state::UsageProofKey, UsageCounts)> put);
  std::optional<UsageBaseline> lookup(const state::UsageProofKey&) const;
  const std::optional<UsageIntent>& pending() const;
  void begin(bool deleting, const std::string& name, const std::string& cutoff,
      const std::optional<state::UsageRowKey>& successor);
  void settle();
private:
  struct Files;
  std::unique_ptr<Files> files;
};

}  // namespace usage

// One CONTROL-loop instance per node. Use the same instance for the
// ledger and all sweeps. Cancel both before destroying it. Only usage
// mutations go through this client. Single flight bounds the crash log
// and makes a concurrent flush retryable without losing its dirty row.
template <typename Objects>
class UsageFence {
public:
  using Ledger = NodeUsage<UsageFence, UsageFence>;

  UsageFence(Objects& objects, const std::filesystem::path& directory,
      state::Bucket expected, std::string node, UsageAuthority<Objects> authority)
      : objects(objects), journal(directory, std::move(expected), std::move(node)),
        authority(std::move(authority)) {}
  // The launcher uses this overload. Only an exclusively provisioned
  // first start may assert freshHistory. Passing true again is never a
  // recovery mechanism. Neither a directory nor a missing key is proof.
  UsageFence(Objects& objects, const std::filesystem::path& directory,
      state::Bucket expected, std::string node, std::function<bool()> owns, bool freshHistory = false)
      : UsageFence(objects, directory, expected, node,
            launcher(objects, expected, node, std::move(owns), freshHistory)) {}
  KJ_DISALLOW_COPY_AND_MOVE(UsageFence);

  kj::Promise<std::unique_ptr<Ledger>> open(uint64_t nowMs, uint32_t retentionHours) {
    return Ledger::open(*this, *this, journal.node, nowMs, retentionHours);
  }

  const state::Bucket& bucket() const { return journal.bucket; }

  kj::Promise<void> excludePrior(std::string node) {
    requireStorage(node == journal.node && !std::exchange(started, true) && owned(),
        "cannot acquire usage directory");
    if (!journal.provisioned()) {
      requireStorage(bool(authority.provision), "missing usage origin");
      auto origin = co_await authority.provision();
      requireStorage(owned(), "lost usage directory during provisioning");
      journal.provision(std::move(origin));
    }
    if (journal.pending()) {
      requireStorage(bool(authority.exclude), "unsettled prior usage mutation");
      auto excluded = co_await authority.exclude(*journal.pending());
      requireStorage(owned() && excluded == *journal.pending(), "wrong usage settlement");
      journal.settle();
    }
    // Restore deletion authority before admitting any caller, including
    // direct mutations during the first LIST. No sweep can run yet.
    state::UsageRetention retention(objects);
    confirmed = cutoff = co_await retention.read(node);
    requireStorage(owned(), "lost usage directory during retention recovery");
    co_await journal.publish([this](state::UsageProofKey id, UsageCounts counts) -> kj::Promise<void> {
      if (id.hour < cutoff) co_return;
      auto body = state::encodeUsageRecord(id, counts);
      auto reply = co_await create(state::key(id), body);
      if (!reply.created) {
        auto prior = co_await state::readUsageProof(objects, id);
        requireStorage(owned() && prior && Ledger::same(*prior, counts), "conflicting usage proof");
      }
    });
    requireStorage(owned(), "lost usage directory at startup");
    ready = true;
  }

  bool held(const std::string& node) const {
    return node == journal.node && ready && owned();
  }

  kj::Promise<void> excludeBefore(std::string node, std::string target) {
    state::key(state::UsageRetentionKey{node, target});
    requireStorage(held(node) && !sealing, "cannot seal usage history");
    // Stop admission before waiting. Even a cancelled seal cannot allow
    // another late create if its marker has already been dispatched.
    sealing = true;
    KJ_DEFER(sealing = false);
    cutoff = std::max(cutoff, target);
    if (busy) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      drained = kj::mv(pair.fulfiller);
      KJ_DEFER(drained = nullptr);
      co_await pair.promise;
    }
    requireStorage(held(node) && !journal.pending(), "usage mutation did not settle");
  }

  std::optional<UsageCounts> acknowledged(const state::UsageProofKey& id) const {
    if (!held(id.nodeId) || id.hour < cutoff) return {};
    auto evidence = journal.lookup(id);
    return evidence ? evidence->total : std::nullopt;
  }

  bool confirmsEmpty(const state::UsageProofKey& id) const {
    if (!held(id.nodeId) || id.hour < cutoff) return false;
    auto evidence = journal.lookup(id);
    return evidence && !evidence->total;
  }

  auto listPage(std::string prefix, uint32_t limit, std::string token, std::string delimiter = {}) {
    requireStorage(held(journal.node), "unfenced usage list");
    return objects.listPage(std::move(prefix), limit, std::move(token), std::move(delimiter));
  }
  auto get(std::string name) {
    requireStorage(held(journal.node), "unfenced usage read");
    return objects.get(std::move(name));
  }

  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    requireStorage(held(journal.node), "unfenced usage create");
    // UsageWriter checks the greatest revision before publication. Even
    // a direct conditional create cannot start at a later revision or
    // skip a row. Recheck ownership and the admission bound after the GET.
    auto parsed = state::parseKey(name);
    if (auto row = parsed ? std::get_if<state::UsageRowKey>(&*parsed) : nullptr;
        row && row->revision > 1) {
      requireStorage(row->nodeId == journal.node && row->hour >= cutoff, "invalid usage replacement");
      --row->revision;
      auto prior = co_await state::readUsageRow(objects, *row);
      requireStorage(prior.has_value(), "missing usage predecessor");
    }
    co_return co_await create(std::move(name), std::move(bytes));
  }

  kj::Promise<ObjectResponse> remove(std::string name) {
    requireStorage(held(journal.node), "unfenced usage delete");
    // Cleanup needs a confirmed seal. The only retained row we may
    // delete is a predecessor with a readable, exact next revision.
    std::optional<state::UsageRowKey> verified;
    auto parsed = state::parseKey(name);
    if (auto row = parsed ? std::get_if<state::UsageRowKey>(&*parsed) : nullptr;
        row && row->hour >= confirmed) {
      requireStorage(row->nodeId == journal.node && row->revision < UINT64_MAX, "invalid usage predecessor");
      ++row->revision;
      auto successor = co_await state::readUsageRow(objects, *row);
      requireStorage(successor.has_value(), "cannot prune latest usage revision");
      verified = std::move(*row);
    }
    begin(true, name, verified);
    KJ_DEFER(finish());
    auto reply = co_await objects.remove(std::move(name));
    requireStorage(((reply.status == 200 || reply.status == 204) && reply.bytes.empty()) ||
        (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey"), "unsettled usage delete");
    settle();
    co_return reply;
  }

private:
  Objects& objects;
  usage::Journal journal;
  UsageAuthority<Objects> authority;
  bool started = false, ready = false, busy = false, sealing = false;
  mutable bool stopped = false;
  // Admission stops before draining. Deletion waits for confirmation.
  std::string cutoff, confirmed;
  friend Ledger;
  const std::string& restoredHour() const { return confirmed; }
  void confirmedHour(const std::string& hour) {
    requireStorage(hour <= cutoff && held(journal.node), "invalid confirmed usage bound");
    confirmed = std::max(confirmed, hour);
  }
  kj::Own<kj::PromiseFulfiller<void>> drained;

  static UsageAuthority<Objects> launcher(Objects& objects, state::Bucket expected, std::string node,
      std::function<bool()> owns, bool freshHistory) {
    UsageAuthority<Objects> result;
    result.owns = [&objects, expected, node, owns = std::move(owns)](
        const Objects& client, const state::Bucket& bucket, const std::string& id) {
      return &client == &objects && expected == bucket && node == id && owns && owns();
    };
    if (freshHistory) {
      result.provision = [expected, node]() -> kj::Promise<UsageOrigin> {
        co_return UsageOrigin{expected, node, UsageOrigin::FRESH, {}};
      };
    }
    return result;
  }

  bool owned() const {
    if (!stopped) {
      stopped = true;
      if (authority.owns && authority.owns(objects, bucket(), journal.node)) stopped = false;
    }
    return !stopped;
  }

  kj::Promise<CreateResult> create(std::string name, std::string bytes) {
    begin(false, name);
    KJ_DEFER(finish());
    CreateResult reply;
    try {
      reply = co_await objects.createOnce(std::move(name), std::move(bytes));
    } catch (const kj::Exception& error) {
      // Only the single-attempt client's definitive failure proves the
      // PUT cannot land. Cancellation never passes this typed check.
      if (isStorageFailure(error) && !isWriteOutcomeUnknown(error)) settle();
      throw;
    }
    requireStorage(!reply.readBack && !reply.retries &&
        ((reply.created && reply.status == 200) || (!reply.created && reply.status == 412)),
        "unsettled usage create");
    settle();
    co_return reply;
  }

  void begin(bool deleting, const std::string& name,
      const std::optional<state::UsageRowKey>& successor = {}) {
    requireStorage(owned() && !busy && !sealing, "usage writer busy or stopped");
    // Reject a stale local listing before recording an intent. Once
    // reserved, even a failed sync may have replaced the disk file.
    try {
      journal.begin(deleting, name, deleting ? confirmed : cutoff, successor);
    } catch (...) {
      if (journal.pending()) stopped = true;
      throw;
    }
    requireStorage(owned(), "lost usage writer before dispatch");
    busy = true;
  }
  void settle() {
    requireStorage(owned(), "lost usage writer during mutation");
    journal.settle();
    requireStorage(owned(), "lost usage writer after settlement");
  }
  void finish() {
    // Never clear the disk intent on cancellation, an uncertain send,
    // ambiguous reply or a failed local sync. An identical GET is no help.
    if (journal.pending()) stopped = true;
    busy = false;
    if (drained.get() != nullptr) drained->fulfill();
  }
};

}  // namespace coworkerd::catalog
