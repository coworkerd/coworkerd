#pragma once

#include "state/change-recovery.h"

#include "tenant-store.h"
#include "state/fresh-bucket.h"
#include "state/tenant-objects.h"

#include <kj/debug.h>
#include <openssl/rand.h>

#include <chrono>
#include <stdexcept>
#include <utility>

namespace coworkerd::control {

// One verified bucket. The writer test must establish reliable conditional
// creation or current exclusive writer ownership at each dispatch (§2).
// TenantStore owns the successor scans and the final deletion check (§5).
template <typename Objects>
class BucketTenantStorage final: public TenantStorage {
public:
  BucketTenantStorage(Objects& objects, state::MarkerStore& markers, const state::Bucket& expected,
      state::MemberFeatures local, std::function<bool()> canWrite,
      uint64_t minimumAge, uint64_t readBudget = state::ManifestLimits{}.encodedBytes,
      std::function<void()> incompatible = {})
      : objects(objects), markers(markers), local(std::move(local)),
        canWrite(std::move(canWrite)), minimumAge(minimumAge), readBudget(readBudget),
        incompatible(std::move(incompatible)) {
    KJ_REQUIRE(expected.format == state::integration::FORMAT && state::sameCluster(expected, this->local),
        "unbound manifest writer");
    KJ_REQUIRE(readBudget && minimumAge && bool(this->canWrite), "missing storage limits or writer check");
  }
  KJ_DISALLOW_COPY_AND_MOVE(BucketTenantStorage);

  kj::Promise<void> checkCompatibility(state::Access access) {
    try {
      auto error = co_await state::integration::check(markers, access, local);
      if (!error) co_return;
      // A REWRITE refusal alone cannot distinguish a new optional
      // field from an incompatible member. Only the former permits
      // continued reads. A transport error proves neither.
      KJ_REQUIRE(access == state::Access::REWRITE && error == state::BucketError::UNKNOWN_FEATURE,
          "incompatible control bucket");
      auto readError = co_await state::integration::check(markers, state::Access::READ, local);
      KJ_REQUIRE(!readError, "incompatible control bucket");
    } catch (const kj::Exception& e) {
      if (incompatible && !isStorageFailure(e)) incompatible();
      throw;
    }
    KJ_FAIL_REQUIRE("unknown feature prevents a whole-object write");
  }

  kj::Promise<void> checkWriter() override {
    co_await checkCompatibility(state::Access::REWRITE);
    KJ_REQUIRE(canWrite(), "cannot publish to this bucket");
  }

  state::ComputationId randomComputation() override {
    state::ComputationId id;
    KJ_REQUIRE(RAND_bytes(id.data(), id.size()) == 1, "cannot draw a computation id");
    return id;
  }

  kj::Promise<bool> registered(std::string id) override {
    state::TenantIdKey key{std::move(id), false};
    auto record = co_await state::readTenantRecord(objects, std::move(key), state::decodeTenantRegistration);
    co_return record.has_value();
  }

  kj::Promise<bool> deleted(std::string id) override {
    state::TenantIdKey key{std::move(id), true};
    auto mark = co_await state::readTenantRecord(objects, std::move(key), state::decodeTenantDeletion);
    co_return mark.has_value();
  }

  kj::Promise<std::optional<StoredManifest>> read(state::ManifestKey name) override {
    KJ_REQUIRE(name.revision, "expected numbered manifest");
    auto body = co_await candidate(name);
    if (!body) co_return std::nullopt;
    try {
      auto view = state::decodeManifest(body->bytes, name.tenantId, name.revision, readBudget);
      co_return StoredManifest{std::move(view), std::move(body->bytes), std::move(body->etag)};
    } catch (const std::invalid_argument&) {
      failStorage("invalid tenant manifest");
    } catch (const kj::Exception&) {
      failStorage("cannot decode tenant manifest");
    }
  }

  kj::Promise<ObjectListingPage> listRevisions(std::string id, uint64_t after, std::string token) override {
    auto start = token.empty() && after ? state::key(state::ManifestKey{id, after}) : "";
    co_return co_await page(state::manifestsPrefix(id), 1000, std::move(token), std::move(start));
  }

  kj::Promise<TenantPage> list(std::string token, uint32_t limit) override {
    auto source = co_await page(state::tenantIdsPrefix(), limit, std::move(token), {});
    TenantPage result{{}, std::move(source.nextToken)};
    for (const auto& entry: source.objects) {
      auto parsed = state::parseKey(entry.key);
      auto id = parsed ? std::get_if<state::TenantIdKey>(&*parsed) : nullptr;
      if (id && !id->deleted) result.tenantIds.push_back(std::move(id->tenantId));
    }
    co_return result;
  }

  uint64_t sweepAgeMs() const override { return minimumAge; }

  kj::Promise<std::optional<uint64_t>> ageMs(state::Key name) override {
    auto head = co_await objects.headObject(state::key(name));
    if (!head) co_return std::nullopt;
    co_return age(head->pageDateUnixMs, head->lastModifiedUnixMs);
  }

  uint64_t monotonicMs() const override {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
  }

  kj::Promise<void> upload(state::CodeObject object) override {
    KJ_REQUIRE(state::verifyContent(object), "invalid tenant content");
    co_await objects.put(state::key(object.key), std::move(object.bytes));
  }

  kj::Promise<std::map<std::string, uint64_t>> contentLengths(std::string id) override {
    std::map<std::string, uint64_t> result;
    for (auto kind: {state::CodeKey::DEFINITION, state::CodeKey::PACKAGE, state::CodeKey::MODULE}) {
      ListingProgress progress;
      std::string token;
      do {
        auto found = co_await page(state::codePrefix(id, kind), 1000, std::move(token), {});
        progress.advance(found.nextToken);
        for (auto& entry: found.objects) result.emplace(std::move(entry.key), entry.size);
        token = std::move(found.nextToken);
      } while (!token.empty());
    }
    co_return result;
  }

  kj::Promise<std::optional<StoredCode>> fetch(state::CodeKey name) override {
    auto response = co_await objects.get(state::key(name));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "cannot read tenant content");
    auto elapsed = age(response.dateUnixMs, response.lastModifiedUnixMs);
    co_return StoredCode{{std::move(name), std::move(response.bytes)}, elapsed};
  }

  uint64_t manifestReadBudget() const override { return readBudget; }

  // Keep the intent on any unknown write outcome. A later immutable
  // publication at the same key also settles this obligation.
  kj::Promise<void> prepareChange(std::string fact) {
    co_await checkWriter();
    auto reply = co_await objects.put(state::pendingPrefix() + fact, "1");
    requireStorage(reply.status == 200, "cannot record pending change");
  }

  kj::Promise<void> settled(std::string fact) override {
    // The change is durable. A failed cleanup leaves a redundant hint
    // that the maintenance pass can announce and remove later.
    try {
      co_await checkWriter();
      auto reply = co_await objects.remove(state::pendingPrefix() + fact);
      requireStorage(reply.status == 200 || reply.status == 204 || reply.status == 404,
          "pending change cleanup failed");
    } catch (const kj::Exception& error) {
      KJ_LOG(WARNING, "retaining published change intent", error);
    }
  }

  kj::Promise<CreatedRevision> createRevision(state::ManifestKey name, std::string bytes) override {
    KJ_REQUIRE(name.revision, "expected numbered manifest");
    co_await prepareChange(state::key(name));
    co_await checkWriter();
    auto result = co_await objects.createOnce(state::key(name), std::move(bytes));
    // A 409 can be in flight. Even a 412 after read-back or a retry
    // cannot settle the first PUT. TenantStore tracks earlier calls.
    bool rejected = !result.created && result.status == 412 && !result.readBack && !result.retries;
    co_return CreatedRevision{result.created, {}, rejected};
  }

private:
  template <typename> friend class BucketClaims;
  template <typename> friend class BucketRegistry;
  Objects& objects;
  state::MarkerStore& markers;
  const state::MemberFeatures local;
  std::function<bool()> canWrite;
  const uint64_t minimumAge, readBudget;
  std::function<void()> incompatible;

  struct Body { std::string bytes, etag; };

  kj::Promise<std::optional<Body>> candidate(state::ManifestKey name) {
    try {
      auto head = co_await objects.headObject(state::key(name));
      if (!head) co_return std::nullopt;
      if (head->size <= readBudget) {
        auto bytes = co_await state::readTenantBytes(objects, *head);
        co_return Body{std::move(bytes), std::move(head->etag)};
      }
    } catch (kj::Exception& error) {
      // Only this object's measured length can authorize skipping it.
      error.releaseDetail(OVERSIZED_CANDIDATE_DETAIL);
      throw;
    }
    auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("tenant object exceeds read budget"));
    error.setDetail(OVERSIZED_CANDIDATE_DETAIL, kj::heapArray<kj::byte>(0));
    kj::throwFatalException(kj::mv(error));
  }

  // Supply one raw page. The caller retains ListingProgress for the
  // whole scan, including empty pages and resumed administrative scans.
  kj::Promise<ObjectListingPage> page(std::string prefix, uint32_t limit, std::string token, std::string start) {
    KJ_REQUIRE(limit && limit <= 1000, "invalid tenant page size");
    auto result = co_await objects.listPage(prefix, limit, std::move(token), {}, std::move(start));
    requireStorage(result.commonPrefixes.empty() && result.objects.size() <= limit, "invalid tenant page");
    for (const auto& entry: result.objects)
      requireStorage(entry.key.starts_with(prefix), "foreign tenant listing entry");
    co_return result;
  }

  static uint64_t age(uint64_t now, uint64_t modified) {
    requireStorage(modified && now >= modified, "missing or inconsistent tenant storage clock");
    return now - modified;
  }
};

}  // namespace coworkerd::control
