#pragma once

#include "alarm-hints.h"

#include <algorithm>

namespace coworkerd::data {

// The hints of one object in the bucket as far as its owner knows them (§11).
// On LOG, with the open object. The owner writes them itself. What others have
// left takes one listing, and only if the scan of the shard at the start of
// the term saw a hint of this object.
class ObjectHints {
public:
  bool known() const { return complete; }
  // The scan saw none.
  void none() { complete = true; }
  // Before the request, whose answer can be lost.
  void created(const AlarmHint& hint) {
    if (std::ranges::find(names, hint) == names.end()) names.push_back(hint);
  }
  // One page. An object that has had very many gets the others next time.
  kj::Promise<void> learn(HintStore& store, Shard shard, std::string objectId) {
    auto page = co_await store.listObject(shard, objectId, {});
    for (auto& entry: page.objects) {
      auto parsed = parseKey(entry.key);
      auto* hint = parsed ? std::get_if<AlarmHint>(&*parsed) : nullptr;
      if (hint && hint->shard == shard && hint->objectId == objectId) created(*hint);
    }
    complete = page.nextToken.empty();
  }
  // The only hint names the time of the alarm. Whichever term it is from, it
  // wakes the object as well as a new one would.
  bool enough(const AlarmState& state) const {
    return complete && state.dueUnixMs && names.size() == 1 && names.front().dueUnixMs == *state.dueUnixMs;
  }

  // What reconcileHints() works on: the listing comes from here, and a removal
  // is handed on. Its name is never used again, so it may arrive at any time.
  class View final: public HintStore {
  public:
    using Remove = std::function<void(AlarmHint)>;
    View(ObjectHints& own, HintStore& store, Remove removed)
        : own(own), store(store), removed(std::move(removed)) {}
    kj::Promise<void> createOnce(AlarmHint hint) override {
      own.created(hint);
      return store.createOnce(std::move(hint));
    }
    kj::Promise<ObjectListingPage> list(Shard, std::string) override { KJ_UNREACHABLE; }
    kj::Promise<ObjectListingPage> listObject(Shard, std::string, std::string) override {
      ObjectListingPage page;
      for (auto& hint: own.names) page.objects.push_back({key(hint)});
      co_return page;
    }
    kj::Promise<bool> latest(Shard shard, Term term) override { return store.latest(std::move(shard), term); }
    kj::Promise<void> remove(AlarmHint hint) override {
      std::erase(own.names, hint);
      removed(std::move(hint));
      return kj::READY_NOW;
    }
    bool namespaceDeleted(const std::string& id) const override { return store.namespaceDeleted(id); }
    std::shared_ptr<NamespaceRevocations> sharedRevocations() const override { return store.sharedRevocations(); }

  private:
    ObjectHints& own;
    HintStore& store;
    Remove removed;
  };

private:
  std::vector<AlarmHint> names;
  bool complete = false;
};

}  // namespace coworkerd::data
