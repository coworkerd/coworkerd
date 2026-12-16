#pragma once

#include "../membership.h"
#include "state/node-registration.h"

#include <charconv>

namespace coworkerd::catalog {

// CONTROL observes every membership publication, even if LOG coalesces two
// views. Drop an old identity synchronously. The same row returning after
// an omission needs its own proof, even if its printed fields are identical.
class AdmittedNodes {
public:
  using Read = std::function<kj::Promise<std::optional<state::MemberFeatures>>(state::NodeRegistration)>;

  AdmittedNodes(state::Bucket expected, Read read, std::function<bool()> active, std::function<void()> stop)
      : expected(std::move(expected)), read(std::move(read)), active(std::move(active)), stop(std::move(stop)) {}
  KJ_DISALLOW_COPY_AND_MOVE(AdmittedNodes);

  void observe(const std::string& self, const MembershipView& view, kj::TaskSet& tasks) {
    decltype(rows) next;
    if (active() && !view.stopping && !view.identityTaken && view.backend == "objectStore") {
      for (const auto& [id, member]: view.members) {
        if (member.id != id || !nodeIdName(id) || member.instance.empty()) continue;
        // The local epoch changes before the next listing replaces its row.
        if (id == self && (view.selfExpired || member.epoch != view.epoch ||
            member.instance != view.instance)) continue;
        uint64_t epoch;
        const auto& text = member.epoch;
        auto result = std::from_chars(text.data(), text.data() + text.size(), epoch);
        if (result.ec != std::errc{} || result.ptr != text.data() + text.size() ||
            !epoch || text.front() == '0') continue;
        state::NodeRegistration key{id, member.instance, epoch};
        auto it = rows.find(id);
        if (it != rows.end() && it->second->key == key) next.emplace(id, it->second);
        else next.emplace(id, std::make_shared<Row>(std::move(key)));
      }
    }
    rows.swap(next);
    dirty = true;
    if (!reading) tasks.add(refresh());
  }

  // Outstanding reads retain their old Row and fail the identity check
  // even if a later subscription sees the same printed registration.
  void clear() noexcept {
    rows.clear();
    dirty = false;
  }

  std::optional<state::MemberFeatures> lookup(const state::NodeRegistration& key) const {
    auto it = rows.find(key.nodeId);
    if (!active() || it == rows.end() || it->second->key != key) return {};
    return it->second->verified;
  }

private:
  struct Row {
    explicit Row(state::NodeRegistration key): key(std::move(key)) {}
    state::NodeRegistration key;
    std::optional<state::MemberFeatures> verified;
  };

  const state::Bucket expected;
  Read read;
  std::function<bool()> active;
  std::function<void()> stop;
  std::map<std::string, std::shared_ptr<Row>> rows;
  bool dirty = false, reading = false;

  // One GET at a time. Retry an unavailable row on a new member view.
  // Keep only the current table and one pass, independent of churn.
  kj::Promise<void> refresh() {
    reading = true;
    KJ_DEFER(reading = false);
    while (dirty && active()) {
      dirty = false;
      auto pass = rows;
      for (auto& [id, row]: pass) {
        auto current = [&] {
          auto found = rows.find(id);
          return found != rows.end() && found->second == row;
        };
        if (!active()) co_return;
        if (row->verified || !current()) continue;
        std::optional<state::MemberFeatures> member;
        try {
          member = co_await read(row->key);
        } catch (const kj::Exception& error) {
          if (!isStorageFailure(error)) throw;
          continue;
        }
        if (!active()) co_return;
        if (!current() || !member) continue;
        if (!state::sameCluster(expected, *member)) {
          stop();
          co_return;
        }
        row->verified = std::move(member);
      }
    }
  }
};

}  // namespace coworkerd::catalog
