#pragma once

#include "keys.h"
#include "ltx.h"
#include "object-store.h"

#include <kj/debug.h>

namespace coworkerd::data {

// Called only on a recovery worker with its own event loop and S3 client.
// Never use an unpinned range, or conflate a missing object, corrupt input
// or storage failure with a changed validator. The opener owns retries.
template <class Store, class Live>
std::optional<ltx::Metadata> readSelected(Store& store, const FileKey& file, const ListedObject& item,
    const ltx::Codec& codec, const ltx::Page& page, kj::WaitScope& wait, Live live) {
  auto name = key(file);
  requireStorage(file.file.kind != File::CUT && item.key == name && item.size &&
      !item.etag.empty(), "missing selected input");
  live();
  auto head = store.headObject(name).wait(wait);
  live();
  requireStorage(head && head->key == name && ObjectStore::strongETag(head->etag) &&
      head->size, "cannot pin selected input");
  auto tag = std::string_view(head->etag);
  if (item.etag != tag && item.etag != tag.substr(1, tag.size() - 2)) return {};
  requireStorage(head->size == item.size, "length changed under one validator");

  struct Changed {};
  auto read = [&](uint64_t at, uint64_t bytes) {
    live();
    requireStorage(at < item.size && bytes && bytes <= item.size - at, "invalid selected range");
    ObjectResponse response;
    try {
      response = store.getRange(name, at, bytes, head->etag).wait(wait);
    } catch (const kj::Exception& e) {
      if (describeObjectCreateFailure(e).status != 412) throw;
      response.status = 412;
    }
    live();
    if (response.status == 412) throw Changed{};
    requireStorage(response.status == 206 && response.etag == head->etag &&
        response.bytes.size() == bytes, "invalid selected response");
    return std::move(response.bytes);
  };
  try {
    auto result = codec.read(item.size, read, [&](uint32_t n, std::string_view data) {
      live();
      page(n, data);
    });
    live();
    return result;
  } catch (const Changed&) {
    return {};
  }
}

}  // namespace coworkerd::data
