#pragma once

#include "keys.h"
#include "ltx.h"
#include "object-store.h"

#include <kj/debug.h>

namespace coworkerd::data {

// A mismatching HEAD is an observation of a particular replacement.
// A conditional range refusal alone does not identify the new bytes.
struct SelectedRead {
  std::optional<ltx::Metadata> metadata;
  std::optional<ListedObject> changedHead;
};

// Called only on a recovery worker with its own event loop and S3 client.
// Never use an unpinned range, or conflate a missing object, corrupt input
// or storage failure with a changed validator. The opener owns retries.
template <class Store, class Live>
SelectedRead readSelectedWithEvidence(Store& store, const FileKey& file, const ListedObject& item,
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
  if (item.etag != tag && item.etag != tag.substr(1, tag.size() - 2))
    return {std::nullopt, std::move(head)};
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
    return {std::move(result), std::nullopt};
  } catch (const Changed&) {
    return {};
  }
}

// Other replay paths restart their entire selection on any change.
template <class Store, class Live>
std::optional<ltx::Metadata> readSelected(Store& store, const FileKey& file, const ListedObject& item,
    const ltx::Codec& codec, const ltx::Page& page, kj::WaitScope& wait, Live live) {
  return readSelectedWithEvidence(store, file, item, codec, page, wait, std::move(live)).metadata;
}

}  // namespace coworkerd::data
