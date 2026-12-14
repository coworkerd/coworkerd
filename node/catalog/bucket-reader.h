#pragma once

#include "tenant-catalog.h"

#include "state/tenant-objects.h"

#include <kj/debug.h>

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace coworkerd::catalog {

// Supply the hint decoder shared with the publisher. The read budget
// covers retained history independently of today's admission limit.
template <typename Objects, typename Source = CatalogSource>
class BucketReader {
public:
  using Hint = std::optional<uint64_t>(std::string_view);

  BucketReader(Objects& objects, uint64_t budget, Hint& hint)
      : objects(objects), budget(budget), hint(hint) {
    KJ_REQUIRE(budget > 0, "empty tenant read budget");
  }

  kj::Promise<std::optional<state::Manifest>> read(std::string id) {
    KJ_REQUIRE(state::validTenantId(id), "invalid tenant id");
    uint64_t oversized;
    try {
      if (!(co_await registered(id)) || co_await deleted(id)) co_return std::nullopt;
      uint64_t candidate = 0;
      auto current = co_await objects.headObject(state::key(state::ManifestKey{id, {}}));
      if (current && current->size <= budget)
        candidate = hint(co_await state::readTenantBytes(objects, *current)).value_or(0);

      for (;;) {
        std::optional<std::string> body;
        if (candidate) {
          auto object = co_await objects.headObject(state::key(state::ManifestKey{id, candidate}));
          if (!object) candidate = 0;
          else if (object->size <= budget) body = co_await state::readTenantBytes(objects, *object);
        }
        // Even a size rejection must precede the successor scan. An old
        // revision can reappear in a gap below retained history.
        auto next = co_await successor(id, candidate);
        if (next) {
          candidate = next;
          continue;
        }
        if (co_await deleted(id) || !candidate) co_return std::nullopt;
        if (body) {
          try {
            co_return state::decodeManifest(*body, id, candidate, budget);
          } catch (const std::invalid_argument&) {
            failStorage("invalid tenant manifest");
          } catch (const kj::Exception&) {
            failStorage("cannot decode tenant manifest");
          }
        }
        oversized = candidate;
        break;
      }
    } catch (kj::Exception& error) {
      // Only this read can establish the revision for this tenant.
      error.releaseDetail(Source::OVERSIZED_HEAD_DETAIL);
      throw;
    }
    auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("latest tenant manifest exceeds read budget"));
    error.setDetail(Source::OVERSIZED_HEAD_DETAIL, kj::heapArray(kj::str(oversized).asBytes()));
    kj::throwFatalException(kj::mv(error));
  }

private:
  Objects& objects;
  const uint64_t budget;
  Hint& hint;

  kj::Promise<bool> registered(const std::string& id) {
    state::TenantIdKey key{id, false};
    auto record = co_await state::readTenantRecord(objects, std::move(key), state::decodeTenantRegistration);
    co_return record.has_value();
  }

  kj::Promise<bool> deleted(const std::string& id) {
    state::TenantIdKey key{id, true};
    auto mark = co_await state::readTenantRecord(objects, std::move(key), state::decodeTenantDeletion);
    co_return mark.has_value();
  }

  kj::Promise<uint64_t> successor(const std::string& id, uint64_t after) {
    auto prefix = state::manifestsPrefix(id);
    std::string start = after ? state::key(state::ManifestKey{id, after}) : "";
    uint64_t largest = 0;
    ListingProgress progress;
    std::string token;
    do {
      auto page = co_await objects.listPage(prefix, 1000, std::move(token), {}, std::exchange(start, {}));
      progress.advance(page.nextToken);
      requireStorage(page.commonPrefixes.empty(), "unexpected manifest directory grouping");
      auto revision = state::latestManifestRevision(id, page.objects);
      if (revision && *revision > after) largest = std::max(largest, *revision);
      token = std::move(page.nextToken);
    } while (!token.empty());
    co_return largest;
  }
};

}  // namespace coworkerd::catalog
