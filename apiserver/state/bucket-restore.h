#pragma once

#include "restore-reservation.h"
#include "../../node/data/restore-copy.h"

#include <list>
#include <utility>

namespace coworkerd::control {

// Keep with the tenant writer on its event loop. Each restore call gets
// its own copy adapter. Only unfinished publications belong to the writer.
class BucketRestore final: public data::RestoreIO, public data::RestoreActivation {
public:
  BucketRestore(TenantStore& store, state::NamespaceReader& names, SelectRestore select)
      : store(store), reservations(store, names), select(std::move(select)) {}

  kj::Promise<Reservation> reserve(data::RestoreCall) override;
  kj::Promise<state::Manifest> live(std::string tenantId) override;
  kj::Promise<void> activate(std::string tenantId, std::string name, std::string targetId,
      state::RestoreIntent, int64_t firstFileMs) override;

private:
  TenantStore& store;
  RestoreReservations reservations;
  SelectRestore select;

  struct Binding {
    std::string tenantId, name, targetId;
    state::RestoreIntent intent;
    bool operator==(const Binding&) const = default;
    bool matches(const state::Manifest&, bool active) const;
  };
  struct Pending {
    Binding binding;
    std::optional<Publication> edit;
    state::Change notice;
    state::ChangeKey position{};
    int64_t firstFileMs = 0;
    std::weak_ptr<kj::ForkedPromise<void>> flight;
  };
  std::list<Pending> pending;
  kj::Promise<void> publish(Pending&);
};

}  // namespace coworkerd::control
