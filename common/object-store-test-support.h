#pragma once

#include "object-store.h"

#include <functional>
#include <map>
#include <set>

namespace coworkerd::test {

// Test-only operations matching ObjectStore. An adapter can forward just
// these calls while its test chooses the interleaving by key and upload id.
// No timers, network or store credentials are needed.
class TransferStore {
public:
  uint64_t nowUnixMs = 1000;
  size_t pageSize = 1;
  bool failNextPrecondition = false;
  std::function<kj::Promise<void>(std::string key, std::string id)> beforeComplete;
  std::set<std::string> loseCompletionReply, loseAbortReply;

  void replace(std::string key, std::string bytes) {
    objects[std::move(key)] = {std::move(bytes), tag(), nowUnixMs};
  }

  kj::Promise<std::optional<ListedObject>> headObject(std::string key) {
    auto it = objects.find(key);
    if (it == objects.end()) co_return std::nullopt;
    const auto& item = it->second;
    co_return ListedObject{key, item.modified, item.etag, item.bytes.size(), nowUnixMs};
  }

  kj::Promise<ObjectResponse> getRange(std::string key, uint64_t offset, uint64_t size, std::string etag) {
    auto it = objects.find(key);
    requireStorage(it != objects.end(), "missing test object");
    const auto& item = it->second;
    if (std::exchange(failNextPrecondition, false) || etag != item.etag)
      failStorage("412 PreconditionFailed");
    requireStorage(size && size <= 64 * 1024 * 1024 && offset <= item.bytes.size() && size <= item.bytes.size() - offset, "invalid test range");
    co_return ObjectResponse{206, item.bytes.substr(offset, size), nowUnixMs, item.modified, item.etag};
  }

  kj::Promise<std::string> beginMultipart(std::string key) {
    // The marker must remain usable even after the upload it named is
    // gone. Encode initiation time then sequence in the opaque test id.
    auto ordered = [](uint64_t value) {
      auto digits = std::to_string(value);
      return std::string(20 - digits.size(), '0') + digits;
    };
    auto id = ordered(nowUnixMs) + ordered(++nextId);
    uploads.emplace(Identity{std::move(key), id}, Upload{nowUnixMs, {}});
    co_return id;
  }

  kj::Promise<std::string> uploadPart(
      std::string key, std::string id, uint32_t number, std::string bytes) {
    requireStorage(number > 0 && number <= 10000, "invalid test part number");
    auto& part = find(key, id).parts[number];
    part = {std::move(bytes), tag(), nowUnixMs};
    co_return part.etag;
  }

  kj::Promise<void> completeMultipart(std::string key, std::string id, std::vector<std::string> etags) {
    if (beforeComplete) co_await beforeComplete(key, id);
    // A discard may have won while the test held this completion.
    const auto& upload = find(key, id);
    requireStorage(!etags.empty() && etags.size() <= 10000, "invalid test part count");
    std::string bytes;
    for (size_t i = 0; i < etags.size(); ++i) {
      auto part = upload.parts.find(i + 1);
      requireStorage(part != upload.parts.end() && part->second.etag == etags[i], "invalid test part");
      bytes += part->second.bytes;
    }
    if (objects.contains(key)) failConflict("conditional multipart create lost");
    replace(key, std::move(bytes));
    uploads.erase({key, id});
    if (loseCompletionReply.erase(id)) lost();
  }

  kj::Promise<bool> abortMultipart(std::string key, std::string id) {
    bool removed = uploads.erase({key, id}) != 0;
    if (loseAbortReply.erase(id)) lost();
    co_return removed;
  }

  kj::Promise<MultipartPage> listMultipartPage(
      std::string prefix, std::string keyMarker = {}, std::string uploadIdMarker = {}) {
    requireStorage(pageSize > 0 && pageSize <= 1000 && keyMarker.empty() == uploadIdMarker.empty(),
        "invalid test listing");
    MultipartPage page{};
    page.dateUnixMs = nowUnixMs;
    auto it = keyMarker.empty() ? uploads.lower_bound({prefix, ""}) : uploads.upper_bound({keyMarker, uploadIdMarker});
    for (; it != uploads.end() && it->first.first.starts_with(prefix); ++it) {
      if (page.uploads.size() == pageSize) {
        page.nextKey = page.uploads.back().key;
        page.nextUploadId = page.uploads.back().uploadId;
        break;
      }
      page.uploads.push_back({it->first.first, it->first.second, it->second.initiated});
    }
    co_return page;
  }

private:
  using Identity = std::pair<std::string, std::string>;
  struct Object {
    std::string bytes, etag;
    uint64_t modified;
  };
  struct Upload {
    uint64_t initiated;
    std::map<uint32_t, Object> parts;
  };
  std::map<std::string, Object> objects;
  std::map<Identity, Upload> uploads;
  uint64_t nextId = 0, version = 0;

  std::string tag() { return "\"" + std::to_string(++version) + "\""; }

  Upload& find(const std::string& key, const std::string& id) {
    auto it = uploads.find({key, id});
    requireStorage(it != uploads.end(), "NoSuchUpload");
    return it->second;
  }

  [[noreturn]] static void lost() {
    auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("lost multipart reply"));
    markWriteOutcomeUnknown(error);
    kj::throwFatalException(kj::mv(error));
  }
};

}  // namespace coworkerd::test
