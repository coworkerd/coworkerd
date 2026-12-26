#pragma once

#include <kj/async-io.h>
#include <kj/compat/http.h>

#include <array>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace coworkerd {

// The store's time as the lease clock sees it (docs/cluster-state.md, section 3). A machine that its hypervisor paused
// counts the pause on none of its clocks; the store's clock does, and the other nodes judge this node's heartbeat by it.
// Every answer of the store carries the store's time (its Date header, whole seconds); this gauge puts the lease clock
// forward by the time the local clock did not count, so that the lease clock never runs slower than the store's.
//
// For an answer received at raw lease-clock reading r with Date d, d - r is at most what the store's clock is ahead of
// the raw lease clock at r (C): the store dated the answer before r, and a Date names the start of its second, so d - r
// lies within a second (and the answer's way back) below C. C grows only by time the local clock did not count. The
// gauge keeps H, the highest d - r seen; a later d - r above H is time the local clock did not count, and the lease
// clock goes forward by exactly that much. So the lease clock lags the store's by at most the second a Date hides; the
// first answers may put it forward once by less than that second, as their d - r climbs to C. The estimate is a bound
// on one answer, never a sum over answers. A slow answer lowers its own d - r and changes nothing; a store clock that
// steps back lowers later ones and changes nothing; a difference between the store's own clocks counts once (H keeps
// the highest), and the membership's grace is the margin for it. H sinks by DECAY of the raw clock's progress, so that a
// local clock running faster than the store's cannot hide a later pause; the lease clock may run that much faster than
// the store's, never slower. An answer without a usable Date changes nothing (the node behaves as without the gauge;
// the first such answer is logged).
class StoreTimeGauge {
public:
  static constexpr double DECAY = 0.001;
  // How far the lease clock is ahead of leaseClockMs(): it only grows.
  double aheadMs() const;
  // One answer of the store: the raw lease-clock reading (leaseClockMs()) when it came back and its Date (0: none
  // usable). Called before the answer goes to its caller, so whatever the caller judges afterwards counts it.
  void answered(double receivedRawMs, uint64_t dateUnixMs);
  struct Summary {
    double aheadMs = 0;
    uint64_t answers = 0, undated = 0, steps = 0;
    double lastStepMs = 0;
  };
  Summary summary() const;

private:
  mutable std::mutex mutex;
  bool started = false, warned = false;
  double ahead = 0, high = 0, lastRawMs = 0;
  Summary counts;
};

struct ObjectStoreConfig {
  std::string backend = "s3";
  std::filesystem::path directory;
  std::string endpoint;
  std::string bucket = "coworkerd";
  std::string region = "us-east-1";
  std::string accessKey;
  std::string secretKey;
  // The longest a prefetch waits for one object (node/bundle-cache.c++).
  uint32_t timeoutMs = 30000;
  // Every request: establishing its connection (resolving the name included), then waiting for the answer and between
  // two reads of its body or two writes of the request's. A create-if-absent waits up to createTimeoutMs for its answer:
  // SeaweedFS 4.48 queues the later writers of one key behind its owner's lock, about 1 s each.
  uint32_t connectTimeoutMs = 2000;
  uint32_t readTimeoutMs = 5000;
  uint32_t createTimeoutMs = 30000;
  // Kept-alive connections (not read from a configuration file). After a whole answer a connection is kept for the next
  // request, at most idleConnections of them per lane (the heartbeat's lane keeps two); a read (GET, HEAD, a listing) or
  // a DELETE goes on one kept for at most idleConnectionMs, an overwrite or a create only on one used within
  // writeIdleConnectionMs, else on a new connection. Both well below the stores' own idle timeouts (reported 3-5 s for
  // S3, MinIO's default 30 s, SeaweedFS 4.48's 120 s for `weed s3`): a store that closes a connection as a request goes
  // out on it fails that attempt; a plain PUT is never resent after a transport failure.
  uint32_t idleConnections = 64;
  uint32_t idleConnectionMs = 2000;
  uint32_t writeIdleConnectionMs = 1000;
  // Budget starting at the first retryable HTTP failure for one request or listing page. Zero derives it from the phase settings.
  uint32_t operationTimeoutMs = 0;
  uint32_t max503Retries = 3;  // Retry budget for transient HTTP responses.
  uint32_t retryInitialBackoffMs = 100;
  uint32_t retryMaxBackoffMs = 400;
  // The node's lease clock (StoreTimeGauge): every answer of a store made from this configuration is shown to it.
  // Not read from a configuration file; none in tools and tests.
  std::shared_ptr<StoreTimeGauge> storeTime;

  void validateRetries() const;
};

// Which connections a request goes on: the shared ones, or the membership heartbeat's own (writeHeartbeat), which no
// other request uses -- however many requests the shared connections carry, a heartbeat neither waits for one of them
// nor goes on one a burst of other requests left behind.
enum class ObjectStoreLane : uint8_t { SHARED = 0, HEARTBEAT = 1 };

// The connections of one lane: open on a request (inUse) or kept for the next (idle); established (created), and the
// requests that went on a kept one (reused). How the others ended: an error, a timeout or a cancellation in the middle
// of a request (discardedOnError: its state unknown, never used again); found closed by the store, or holding bytes no
// request asked for, when taken -- before anything was sent on it (closedByPeer); an answer that said
// `Connection: close` (closedByAnswer); kept longer than the lane allows (closedIdle); more than idleConnections kept
// (closedOverCap). closedByAnswer also counts a request with a body that was answered other than 2xx (the store may not
// have read the whole body). reusedReadFailures and reusedWriteFailures: requests that failed on a kept connection other
// than by a timeout (a read is then sent once more on a new connection; an overwrite or a create follows its own rule
// and may need to read the key back).
struct ObjectStoreConnections {
  uint64_t inUse = 0, idle = 0, created = 0, reused = 0, discardedOnError = 0, closedByPeer = 0, closedByAnswer = 0,
      closedIdle = 0, closedOverCap = 0, reusedReadFailures = 0, reusedWriteFailures = 0;
  std::string json() const;
};

// Every ObjectStore of this process, on every thread (the segment decoder's and the off-loop uploads' worker threads
// make one per job): connections established, requests on a kept one, connections discarded on an error.
struct ObjectStoreProcessConnections {
  uint64_t created = 0, reused = 0, discardedOnError = 0;
  std::string json() const;
};
ObjectStoreProcessConnections objectStoreProcessConnections();

// Requests, retries (including after HTTP 503), timeouts by phase, ambiguous creates resolved by read-back, and the
// connections of each lane.
struct ObjectStoreStats {
  uint64_t requests = 0, retries = 0, retries503 = 0, connectTimeouts = 0, readTimeouts = 0, failures = 0;
  uint64_t createsReadBack = 0, createsConfirmed = 0, createsFoundOther = 0, createsUnknown = 0;
  ObjectStoreConnections connections, heartbeatConnections;
  std::string json() const;
};

struct ObjectResponse {
  uint status;
  std::string bytes;
  // The response's Date header as Unix milliseconds: an HTTP-date names whole seconds, so this is a multiple of
  // 1000. 0 when the response carried none that reads as an HTTP-date, and from the directory backend, which has
  // no clock of its own.
  uint64_t dateUnixMs = 0;
  // The object's Last-Modified header (a GET's or HEAD's), the same way; 0 when there is none.
  uint64_t lastModifiedUnixMs = 0;
  std::string etag;
};

// A failure of the object store -- it could not be reached, did not answer in time, or answered with an error status
// or with something that is not an answer -- as opposed to a refusal of the caller's own. Every exception this client
// and the state layer above it (object-state.h) throw for one carries this detail, and the callers classify by it
// (isStorageFailure), never by the words of a description: one failure, one answer (503 STORAGE_UNAVAILABLE).
constexpr kj::Exception::DetailTypeId STORAGE_FAILURE_DETAIL = 0x636f776b2d73746full;
kj::Exception storageFailure(kj::Exception::Type type, kj::String description);
[[noreturn]] void failStorage(const std::string& description);
[[noreturn]] void failStorage(const std::string& description, unsigned httpStatus);
inline void requireStorage(bool condition, const std::string& description) { if (!condition) failStorage(description); }
bool isStorageFailure(const kj::Exception& error);
// A write may have applied, but its acknowledgement or read-back did not establish the outcome.
// This is distinct from an unavailable store before a write was sent.
constexpr kj::Exception::DetailTypeId WRITE_OUTCOME_UNKNOWN_DETAIL = 0x636f776b2d77756eull;
void markWriteOutcomeUnknown(kj::Exception& error);
bool isWriteOutcomeUnknown(const kj::Exception& error);
// A write that other writers kept winning: every attempt to create an aggregate's next revision met one another writer
// had created first (409 CONFLICT). The same detail mechanism, so that no reason's words decide it either.
constexpr kj::Exception::DetailTypeId WRITE_CONFLICT_DETAIL = 0x636f776b2d636f6eull;
[[noreturn]] void failConflict(const std::string& description);
bool isWriteConflict(const kj::Exception& error);

// One guard per scan, retained across calls. Check each returned cursor
// before processing its page. Seed a resumed scan with its initial nonempty
// cursor. An empty cursor ends the scan. Discard the guard after failure.
class ListingProgress {
public:
  // Bulk readers retain all objects and cap a walk at 100,000 pages.
  // Incremental readers discard each page. Keep one digest per token
  // throughout the walk, up to 131,072 continuations.
  enum class Scope { BULK, INCREMENTAL };
  ListingProgress() = default;
  explicit ListingProgress(Scope scope): scope(scope) {}
  void advance(std::string_view nextToken);
  void advance(std::string_view nextKeyMarker, std::string_view nextUploadIdMarker);

private:
  Scope scope = Scope::BULK;
  enum Mode { START, OBJECTS, MULTIPART, CLOSED };
  Mode mode = START;
  std::set<std::array<unsigned char, 32>> seen;
  void remember(std::string_view value);
};

// One object of a listing, with the Date header of the page that listed it: LastModified and Date both come from
// the store's clock, so their difference is the object's age without trusting this machine's clock.
struct ListedObject {
  std::string key;
  uint64_t lastModifiedUnixMs = 0;
  std::string etag;
  uint64_t size = 0;
  uint64_t pageDateUnixMs = 0;
};

// Every object under a prefix, in key order; the first page's Date header and how many pages it took.
struct ObjectListing {
  std::vector<ListedObject> objects;
  uint64_t dateUnixMs = 0;
  uint32_t pages = 0;
};

// One ListObjectsV2 page, including delimiter groups. An empty nextToken is the last page.
struct ObjectListingPage {
  std::vector<ListedObject> objects;
  std::vector<std::string> commonPrefixes;
  std::string nextToken;
  uint64_t dateUnixMs = 0;
};

struct MultipartUpload {
  std::string key, uploadId;
  uint64_t initiatedUnixMs;
};
struct MultipartPage {
  std::vector<MultipartUpload> uploads;
  std::string nextKey, nextUploadId;
  uint64_t dateUnixMs;
};

// A create-if-absent write: created, or the key existed already (the store kept the bytes it had).
struct CreateResult {
  bool created = false;
  uint status = 0;
  uint64_t dateUnixMs = 0;
  // The create's outcome required reading the key after an ambiguous answer or a transport failure.
  bool readBack = false;
  uint32_t retries = 0;  // Additional conditional PUTs actually attempted.
  bool confirmedAfter503 = false;  // Read-back confirmed our bytes after an HTTP 503 PUT reply.
};

// The terminal failure of create(), with the HTTP status, filtered S3 code, a fixed request category and retry count.
// A failed read-back has its own phase because its status is the GET's, not the PUT's.
struct ObjectCreateFailure {
  uint status = 0;
  std::string code, category;
  bool readBack = false;
  uint32_t retries = 0;
};
ObjectCreateFailure describeObjectCreateFailure(const kj::Exception& error);

// Credentials are never included in diagnostics. This client deliberately uses
// only path addressing and signed, single-chunk payloads, without an AWS SDK.
// Keys: tenant code and cluster state under members/, cluster/, tenants/, tenant-ids/, hostnames/, credentials/,
// namespaces/, nodes/, do/ and alarm-wake/
// (and check/, `coworkerd check`'s probes): '/'-separated segments of letters,
// digits, '.', '_' and '-', none of them "." or "..". Only the S3 backend keeps state: create, list and remove
// refuse the directory backend.
class ObjectStore {
public:
  // These validate transport paths only. The format decides which names exist.
  static bool stateKey(const std::string& key, bool prefix);
  static bool safeKey(const std::string& key);
  ObjectStore(ObjectStoreConfig config, kj::Network& network, kj::Timer& timer);
  // Its kept connections and their sweeps hold `this`; one instance serves the thread that made it. Every promise it
  // returns (a request's coroutine frame) must be done or destroyed before the ObjectStore is: the frame uses its
  // connections, header table and statistics.
  KJ_DISALLOW_COPY_AND_MOVE(ObjectStore);
  ~ObjectStore() noexcept(false);
  // On S3, exists(), headSize() and headObject() require permission to list
  // the key's prefix. They confirm a HEAD 404 by listing that exact prefix
  // through the first name or the end. A failed or conflicting listing is a store error.
  // If the identity can read the key but cannot list its prefix, use get()
  // and treat only HTTP 404 with NoSuchKey as absence.
  kj::Promise<bool> exists(std::string key);
  // S3 object length, or nullopt for a confirmed missing key.
  kj::Promise<std::optional<uint64_t>> headSize(std::string key);
  // Returns the quoted ETag for getRange(). Each range checks the
  // requested interval, response length and validator, including on retry.
  kj::Promise<std::optional<ListedObject>> headObject(std::string key);
  kj::Promise<ObjectResponse> getRange(std::string key, uint64_t offset, uint64_t size, std::string etag);

  // Single-attempt state writes. The caller must renew its lease check
  // before each mutation. createOnce preserves 409 (in flight) and 412
  // (present). After an ambiguous completion probe the key before aborting.
  kj::Promise<CreateResult> createOnce(std::string key, std::string bytes);
  kj::Promise<std::string> beginMultipart(std::string key);
  kj::Promise<std::string> uploadPart(std::string key, std::string uploadId, uint32_t number, std::string bytes);
  // Conditional creation only. On isWriteConflict (409 or 412), probe
  // the final key before treating the file as present. A lost response
  // carries isWriteOutcomeUnknown instead.
  kj::Promise<void> completeMultipart(std::string key, std::string uploadId, std::vector<std::string> etags);
  // false for NoSuchUpload (a competing completion may have won).
  kj::Promise<bool> abortMultipart(std::string key, std::string uploadId);
  // At most maxUploads uploads per page (max-uploads, sent only below the store's default of 1000).
  kj::Promise<MultipartPage> listMultipartPage(std::string prefix,
      std::string keyMarker = {}, std::string uploadIdMarker = {}, uint32_t maxUploads = 1000);

  // A single overwrite on the lane's connections. A failed PUT is never replayed here.
  kj::Promise<ObjectResponse> put(std::string key, std::string bytes, ObjectStoreLane lane = ObjectStoreLane::SHARED);
  kj::Promise<ObjectResponse> get(std::string key);
  // A conditional GET uses one previously observed strong entity tag.
  kj::Promise<ObjectResponse> getIfChanged(std::string key, std::string etag);
  static bool strongETag(std::string_view tag);
  // PUT with `If-None-Match: *`: written only where the key does not exist. 412 (Precondition Failed) and 409 (a
  // conditional write to the same key in flight) both mean that it exists; any other status is an error. A create can
  // take effect while its answer is lost (20 of 20 under a network cut), and then a second try meets 412: when the
  // answer does not come back, the key is read back -- these very bytes there mean this create made it, which is why
  // every creator's bytes carry its own identity (a process instance and a random value of the write). A retryable
  // 503 also triggers read-back. Only an absent key can be tried again, using the operation's remaining time.
  kj::Promise<CreateResult> create(std::string key, std::string bytes, std::string payloadSha256 = {});
  // Every object whose key starts with `prefix` (ListObjectsV2, page after page until the store says that was the
  // last one); `maxKeys` bounds one page.
  kj::Promise<ObjectListing> list(std::string prefix, uint32_t maxKeys = 1000);
  // With startAfter, start a new listing strictly after a key that need not exist.
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t maxKeys = 1000,
      std::string token = {}, std::string delimiter = {}, std::string startAfter = {});
  // One LIST page with max-keys=1; does not follow continuation tokens.
  kj::Promise<bool> hasAny(std::string prefix);
  // DELETE. A key that does not exist is removed as well (S3 answers 204 either way).
  // A 404 counts as success only with NoSuchKey. All other 404s are store errors.
  // A DELETE is sent once because the key may be recreated after an ambiguous response.
  kj::Promise<ObjectResponse> remove(std::string key);
  // A directory sweep may encounter future file names outside the normal
  // key alphabet. Delete exactly one listed name below a validated prefix.
  kj::Promise<void> removeListed(std::string prefix, std::string listedKey);
  // Also used by the independent authentication probe (bucket creation and
  // unsigned requests). Normal callers use the operations above.
  kj::Promise<ObjectResponse> request(kj::HttpMethod method, std::string key,
      std::string bytes = {}, bool sign = true);
  // Storage acceptance (`coworkerd check storage`) only: one signed request with query parameters (a bucket's
  // sub-resource or a multipart upload's) and, with contentMd5, the body's Content-MD5. With a data directory
  // (do/<namespace>/) or a directory below check/ as `key`, `listedKey` below it is sent the way removeListed() and
  // abortMultipart() send a listed name, so that names outside the key alphabet can be created and read back.
  kj::Promise<ObjectResponse> probe(kj::HttpMethod method, std::string key,
      std::vector<std::pair<std::string, std::string>> query = {}, std::string bytes = {}, std::string listedKey = {},
      bool contentMd5 = false);
  const ObjectStoreConfig& config() const { return settings; }
  const ObjectStoreStats& stats() const { return statistics; }

private:
  enum class PageOrder { KEY, CHECK_IN_MEMBER_SCAN };
  kj::Promise<ObjectListingPage> readListPage(std::string prefix, uint32_t maxKeys,
      std::string token, std::string delimiter, std::string startAfter, PageOrder order);

  // One request. Reads (GET, HEAD, a listing) are signed in the query and writes in the Authorization header:
  // SeaweedFS 3.97 wants Write during a header signature's verification even for reads (node/storage-probe.c++).
  struct Call {
    kj::HttpMethod method;
    std::string key;
    std::string bytes;
    bool sign = true;
    // Parameters besides the signature's (a listing's), signed with it.
    std::vector<std::pair<std::string, std::string>> query;
    bool ifNoneMatch = false;
    // Only headSize and headObject need the length.
    std::optional<uint64_t>* headLength = nullptr;
    // SHA-256 of the exact bytes when the producer already computed it off the event loop.
    std::string payloadSha256;
    ObjectStoreLane lane = ObjectStoreLane::SHARED;
    std::string ifNoneMatchTag;
    std::string ifMatchTag;
    uint64_t rangeStart = 0, rangeEnd = 0;
    std::string encodedSuffix;  // listed DELETE or abort
    bool contentMd5 = false;
  };
  // A kept-alive connection: only its stream. Each request makes an HTTP client on it and destroys it after the whole
  // answer, so that no client reads the connection while it is idle (bytes the store sends unasked stay in the socket,
  // where the peek before the next request finds them).
  struct Connection {
    kj::Own<kj::AsyncIoStream> stream;
    kj::TimePoint idleSince = kj::origin<kj::TimePoint>();
  };
  struct Lane {
    ObjectStoreConnections* counts = nullptr;
    uint32_t keep = 0;
    // Oldest first; a request takes the one kept last.
    std::deque<kj::Own<Connection>> idle;
    bool sweeping = false;
    kj::Promise<void> sweep = kj::READY_NOW;
  };
  ObjectStoreConfig settings;
  ObjectStoreStats statistics;
  kj::Network& network;
  kj::Timer& timer;
  kj::Own<kj::HttpHeaderTable> table;
  kj::HttpHeaderId dateHeader;
  kj::HttpHeaderId hashHeader;
  kj::HttpHeaderId authorizationHeader;
  kj::HttpHeaderId ifNoneMatchHeader;
  kj::HttpHeaderId ifMatchHeader;
  kj::HttpHeaderId etagHeader;
  kj::HttpHeaderId lastModifiedHeader;
  kj::HttpHeaderId contentMd5Header;
  // After `table`: the kept clients read their answers' headers with it.
  Lane lanes[2];
  kj::TimePoint recoveryDeadline(bool create = false) const;
  // Returns false when the limit or the operation deadline leaves no time for another attempt.
  kj::Promise<bool> waitToRetryTransient(uint32_t retries, kj::TimePoint deadline);
  kj::Promise<ObjectResponse> checkedHead(
      const std::string& key, std::optional<uint64_t>* length = nullptr);
  // A read-back inherits the create's HTTP retry budget when one is running. Otherwise a retryable reply starts its own.
  kj::Promise<ObjectResponse> send(Call call, kj::Maybe<kj::TimePoint> deadline = kj::none);
  // One attempt, every phase bounded (connect, write, answer, each read): on a kept connection of the call's lane
  // unless `fresh` or none is young enough for it, else on a new one, with an HTTP client of its
  // own. Kept again only after its whole answer was read and its client destroyed; any failure on it closes it.
  kj::Promise<ObjectResponse> exchange(const Call& call, kj::Maybe<kj::TimePoint> deadline, bool fresh = false);
  // The newest kept connection of the lane that is younger than `maxIdleMs` and still open, after closing the ones
  // past the lane's limit.
  kj::Maybe<kj::Own<Connection>> takeKept(Lane& lane, uint32_t maxIdleMs);
  void keep(Lane& lane, kj::Own<Connection> connection);
  void closeExpired(Lane& lane);
  kj::Promise<void> sweepKept(Lane& lane);
  kj::Exception sanitized(const kj::Exception& error);
};

std::string objectSha256(const std::string& bytes);
// The upload id of an InitiateMultipartUpload answer for `key` in `bucket`, read as beginMultipart() reads its own
// (storage acceptance sends some initiations itself).
std::string multipartInitiationId(const ObjectResponse& response, const std::string& bucket, const std::string& key);
// The code of an error answer's body (<Error><Code>AccessDenied</Code>...), "" when it has none; never the rest of it (a
// signature mismatch echoes the canonical request, with the access key's identifier).
std::string objectErrorCode(const std::string& body);
// "Sun, 06 Nov 1994 08:49:37 GMT" (an IMF-fixdate) as Unix milliseconds; 0 when it does not read as one. A header
// that came twice reaches here joined with ", "; the first date counts.
uint64_t httpDateUnixMs(std::string_view text);
// "2026-10-24T08:49:37.000Z" (a listing's LastModified) as Unix milliseconds; 0 when it does not read as one.
uint64_t isoTimeUnixMs(std::string_view text);
}  // namespace coworkerd
