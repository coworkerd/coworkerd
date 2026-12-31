#pragma once

#include "object-store.h"
#include "tenant-ids.h"

#include <algorithm>
#include <utility>

namespace coworkerd::state {

// Use the same absence and identity checks in the catalog, control plane
// and registry. A missing bucket is not a missing registration.
template <typename Objects, typename Record>
kj::Promise<std::optional<Record>> readTenantRecord(Objects& objects, TenantIdKey name,
    std::optional<Record> (*decode)(std::string_view)) {
  auto response = co_await objects.get(key(name));
  if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
  if (response.status != 200) failStorage("cannot read tenant id", response.status);
  auto record = decode(response.bytes);
  requireStorage(record && record->tenantId == name.tenantId, "invalid tenant id record");
  co_return record;
}

// Call only after checking this object's size against the read budget.
// S1 accepts at most 64 MiB per range and verifies the same strong ETag
// on every part, including retries for larger retained manifests.
template <typename Objects>
kj::Promise<std::string> readTenantBytes(Objects& objects, const ListedObject& object) {
  std::string result;
  while (result.size() < object.size) {
    auto count = std::min<uint64_t>(object.size - result.size(), 64 * 1024 * 1024);
    auto part = co_await objects.getRange(object.key, result.size(), count, object.etag);
    requireStorage(part.bytes.size() == count, "truncated tenant object");
    result += part.bytes;
  }
  co_return result;
}

}  // namespace coworkerd::state
