#pragma once

#include "asset-reader.h"
#include "invocation-contract.h"
#include "json.h"
#include "reasons.h"
#include "support.h"

#include <kj/compat/http.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <mutex>
#include <sstream>

namespace coworkerd {

// The path of a request target, origin-form ("/a?b") or absolute
// ("http://host/a?b", as a Binding call carries it), without query or fragment.
inline std::string requestPath(kj::StringPtr url) {
  std::string value = url.cStr();
  if (!value.starts_with("/")) {
    const auto scheme = value.find("://");
    const auto path = scheme == std::string::npos ? std::string::npos : value.find('/', scheme + 3);
    const auto end = scheme == std::string::npos ? std::string::npos : value.find_first_of("?#", scheme + 3);
    value = path == std::string::npos || (end != std::string::npos && end < path) ? "/" : value.substr(path);
  }
  const auto end = value.find_first_of("?#");
  if (end != std::string::npos) value.resize(end);
  return value;
}

class AssetStats final {
public:
  enum class Source { INGRESS, BINDING, ASSETS_BINDING };
  struct AssetCounters {
    std::atomic<uint64_t> requests = 0, hits = 0, misses = 0, fallbacks = 0, notModified = 0, bytes = 0,
        toWorker = 0, notFound = 0, methodNotAllowed = 0, unavailable = 0,
        runWorkerFirst = 0, excluded = 0, navigationFallbacks = 0;
  };
  AssetCounters& counters(const std::string& workerId, Source source) {
    std::lock_guard lock(mutex);
    return workers[workerId][static_cast<size_t>(source)];
  }

  size_t size() const {
    std::lock_guard lock(mutex);
    return workers.size();
  }

  // Entries are never erased. Only map access takes this lock. Each request
  // updates the stable per-Worker and per-source counters without holding it.
  std::string json() const {
    std::vector<std::pair<std::string, const Sources*>> entries;
    {
      std::lock_guard lock(mutex);
      entries.reserve(workers.size());
      for (const auto& [id, sources] : workers) entries.emplace_back(id, &sources);
    }
    std::string out = "{";
    for (const auto& [id, sources] : entries) {
      std::array<Snapshot, 3> bySource{};
      Snapshot total{};
      for (size_t i = 0; i < fields.size(); ++i) {
        for (size_t j = 0; j < sources->size(); ++j) {
          bySource[j][i] = ((*sources)[j].*fields[i].second).load(std::memory_order_relaxed);
          total[i] += bySource[j][i];
        }
      }
      if (out.size() > 1) out += ',';
      auto totals = countersJson(total);
      totals.pop_back();
      out += json::quote(id) + ":" + totals + ",\"sources\":{\"ingress\":" + countersJson(bySource[0]) +
          ",\"binding\":" + countersJson(bySource[1]) + ",\"assetsBinding\":" + countersJson(bySource[2]) + "}}";
    }
    return out + '}';
  }

private:
  using Sources = std::array<AssetCounters, 3>;
  using Field = std::pair<const char*, std::atomic<uint64_t> AssetCounters::*>;
  static constexpr std::array fields{
      Field{"requests", &AssetCounters::requests}, Field{"hits", &AssetCounters::hits},
      Field{"misses", &AssetCounters::misses}, Field{"fallbacks", &AssetCounters::fallbacks},
      Field{"notModified", &AssetCounters::notModified}, Field{"bytes", &AssetCounters::bytes},
      Field{"toWorker", &AssetCounters::toWorker}, Field{"notFound", &AssetCounters::notFound},
      Field{"methodNotAllowed", &AssetCounters::methodNotAllowed}, Field{"unavailable", &AssetCounters::unavailable},
      Field{"runWorkerFirst", &AssetCounters::runWorkerFirst}, Field{"excluded", &AssetCounters::excluded},
      Field{"navigationFallbacks", &AssetCounters::navigationFallbacks}};
  using Snapshot = std::array<uint64_t, fields.size()>;

  static std::string countersJson(const Snapshot& values) {
    std::string out = "{";
    for (size_t i = 0; i < fields.size(); ++i) {
      if (i != 0) out += ',';
      out += json::quote(fields[i].first) + ":" + std::to_string(values[i]);
    }
    return out + '}';
  }

  mutable std::mutex mutex;
  std::map<std::string, Sources> workers;
};

// CONTROL can decide an asset or refusal before the accepting loop offers
// an HTTP response. Keep the exact headers and move the verified bytes.
class PreparedHttpReply final: public kj::HttpService {
public:
  PreparedHttpReply(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
      std::string bytes = {}, std::optional<uint64_t> length = {})
      : status(status), text(kj::str(text)), headers(headers.clone()),
        length(length.value_or(bytes.size())), bytes(std::move(bytes)) {}

  kj::Promise<void> send(Response& response) {
    auto output = response.send(status, text, headers, length);
    if (!bytes.empty()) co_await output->write(kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
  }
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    return send(response);
  }
private:
  uint status;
  kj::String text;
  kj::HttpHeaders headers;
  uint64_t length;
  std::string bytes;
};

// The asset layer of a version with assets: Cloudflare's router and
// asset worker as wrangler 4.136.1 implements them. It sends a request to the
// Worker or answers it from the assets, without workerd, a lease or placement:
// at the ingress, for a Service Binding call to a Worker with assets, and for
// the ASSETS Binding, whose calls the assets always answer (env.ASSETS.fetch).
class AssetLayer final {
public:
  using Source = AssetStats::Source;

  AssetLayer(AssetReader& reader, AssetStats& stats, kj::Timer& timer, double ttlMs,
      const kj::HttpHeaderTable& headerTable)
      : reader(reader), stats(stats), timer(timer), ttlMs(ttlMs), headerTable(headerTable) {}

  double deadline() const { return monotonicTimeMs() + ttlMs; }

  // Binding selection can supply a per-request package. Keep the timer,
  // header table and counters on this loop and leave its reader unchanged.
  AssetLayer withReader(AssetReader* selected) const {
    return AssetLayer(selected ? *selected : reader, stats, timer, ttlMs, headerTable);
  }

  // False when the request belongs to the Worker.
  kj::Promise<bool> serve(const VersionDefinition& version, Source source, kj::HttpMethod method, const std::string& path,
      const kj::HttpHeaders& headers, kj::HttpService::Response& response, double deadline) {
    auto reply = co_await prepare(version, source, method, path, headers, deadline);
    KJ_IF_SOME(http, reply) {
      co_await http->send(response);
      co_return true;
    }
    co_return false;
  }

  // An absent reply selects the Worker from this same version.
  kj::Promise<kj::Maybe<kj::Own<PreparedHttpReply>>> prepare(const VersionDefinition& version, Source source,
      kj::HttpMethod method, const std::string& path, const kj::HttpHeaders& headers, double deadline) {
    auto& counters = stats.counters(version.workerId, source);
    ++counters.requests;
    auto manifest = co_await readIndex(version.contentHash, deadline);
    const auto& index = manifest.index;
    if (!index) {
      ++counters.unavailable;
      co_return unavailable(manifest.reason, deadline);
    }
    if (source != Source::ASSETS_BINDING) {
      using Route = coworkerd::AssetRoute;
      const auto route = coworkerd::routeAsset(version, *index, path, requestHeader(headers, "sec-fetch-mode") == "navigate");
      if (route.target == Route::Target::WORKER) {
        ++counters.toWorker;
        if (route.reason == Route::Reason::MISS) ++counters.misses; else ++counters.runWorkerFirst;
        co_return kj::none;
      }
      if (route.reason == Route::Reason::EXCLUDED) ++counters.excluded;
      if (route.reason == Route::Reason::NAVIGATION) ++counters.navigationFallbacks;
    }
    // The asset worker: html_handling lookups, then not_found_handling.
    auto intent = coworkerd::resolveAsset(*index, coworkerd::assetRequestPath(path), version.assetsNotFoundHandling);
    if (!intent.asset) {
      ++counters.misses;
      ++counters.notFound;
      co_return kj::heap<PreparedHttpReply>(404, "Not Found", kj::HttpHeaders(headerTable));
    }
    // A path the asset layer answers takes only GET and HEAD, with or without a Worker.
    if (method != kj::HttpMethod::GET && method != kj::HttpMethod::HEAD) {
      ++counters.methodNotAllowed;
      co_return kj::heap<PreparedHttpReply>(405, "Method Not Allowed", kj::HttpHeaders(headerTable));
    }
    if (intent.fallback) { ++counters.misses; ++counters.fallbacks; } else ++counters.hits;
    const auto& asset = *intent.asset;
    const auto status = intent.status;
    const kj::StringPtr text = status == 404 ? "Not Found" : "OK";
    kj::HttpHeaders out(headerTable);
    auto etag = kj::str("\"", asset.sha256.c_str(), "\"");
    out.addPtrPtr("ETag", etag);
    out.setPtr(kj::HttpHeaderId::CONTENT_TYPE, asset.contentType.c_str());
    if (!requestHeader(headers, "authorization") && !requestHeader(headers, "range"))
      out.addPtrPtr("Cache-Control", "public, max-age=0, must-revalidate");
    auto condition = requestHeader(headers, "if-none-match");
    if (condition && etagMatches(*condition, etag)) {
      ++counters.notModified;
      co_return kj::heap<PreparedHttpReply>(304, "Not Modified", out);
    }
    if (method == kj::HttpMethod::HEAD) {
      auto length = kj::str(asset.bytes);
      out.setPtr(kj::HttpHeaderId::CONTENT_LENGTH, length);
      co_return kj::heap<PreparedHttpReply>(status, text, out, std::string{}, asset.bytes);
    }
    // Bytes from the local module cache, fetched by hash on first use and
    // verified on every read: a failure is an explicit 503, never other bytes.
    auto read = co_await readBytes(asset.sha256, deadline);
    if (!read.reason.empty()) {
      ++counters.unavailable;
      co_return unavailable(read.reason, deadline);
    }
    counters.bytes += read.bytes.size();
    co_return kj::heap<PreparedHttpReply>(status, text, out, std::move(read.bytes));
  }

  // A request header by case-insensitive name; repeated fields joined as a list.
  static std::optional<std::string> requestHeader(const kj::HttpHeaders& headers, kj::StringPtr name) {
    std::optional<std::string> found;
    headers.forEach([&](kj::StringPtr key, kj::StringPtr value) {
      if (key.size() != name.size()) return;
      for (size_t i = 0; i < key.size(); ++i) if (std::tolower(static_cast<unsigned char>(key[i])) != name[i]) return;
      found = found ? *found + ", " + value.cStr() : std::string(value.cStr());
    });
    return found;
  }
  // If-None-Match: "*" or a list with the entity tag, strong or weak.
  static bool etagMatches(const std::string& condition, kj::StringPtr etag) {
    std::istringstream list(condition);
    for (std::string item; std::getline(list, item, ',');) {
      const auto first = item.find_first_not_of(" \t"), last = item.find_last_not_of(" \t");
      if (first == std::string::npos) continue;
      item = item.substr(first, last - first + 1);
      if (item == "*" || item == etag.cStr() || item == std::string("W/") + etag.cStr()) return true;
    }
    return false;
  }

private:
  kj::Own<PreparedHttpReply> unavailable(const std::string& reason, double deadline) {
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    return kj::heap<PreparedHttpReply>(503, "Service Unavailable", headers, unavailableJson(reason, deadline));
  }

  static std::string unavailableJson(const std::string& reason, double deadline) {
    // The package reader reports fixed cache and verification failures. No
    // object-store response text or loop-local diagnostics enter the response.
    std::ostringstream body;
    exactDeadlinePrecision(body)
        << "{\"error\":\"execution rejected before start\",\"reason\":\"" << jsonEscape(reason)
        << "\",\"code\":\"ASSET_UNAVAILABLE\",\"observedAtUnixMs\":" << wallTimeMsForTest()
        << ",\"expiresAtMonotonicMs\":" << deadline << "}";
    return body.str();
  }

  kj::Duration remaining(double deadline) const {
    return static_cast<int64_t>(std::clamp(deadline - monotonicTimeMs(), 0.0, 86400000.0) * 1000) * kj::MICROSECONDS;
  }

  kj::Promise<AssetIndexRead> readIndex(const std::string& hash, double deadline) {
    try {
      co_return co_await timer.timeoutAfter(remaining(deadline), reader.readAssetIndex(hash, deadline));
    } catch (const kj::Exception& error) {
      co_return AssetIndexRead{nullptr, reasons::detail(reasons::ASSETS_UNAVAILABLE,
          error.getType() == kj::Exception::Type::OVERLOADED ? "package manifest: fetch timed out (call deadline)" : "package manifest: read failed")};
    }
  }

  kj::Promise<AssetRead> readBytes(const std::string& hash, double deadline) {
    try {
      co_return co_await timer.timeoutAfter(remaining(deadline), reader.readAssetBytes(hash, deadline));
    } catch (const kj::Exception& error) {
      co_return AssetRead{{}, reasons::detail(reasons::ASSETS_UNAVAILABLE,
          error.getType() == kj::Exception::Type::OVERLOADED ? "fetch timed out (call deadline)" : "read failed")};
    }
  }

  AssetReader& reader;
  AssetStats& stats;
  kj::Timer& timer;
  const double ttlMs;
  const kj::HttpHeaderTable& headerTable;
};

} // namespace coworkerd
