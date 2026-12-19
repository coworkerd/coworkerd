#include "json.h"
#include "object-store.h"
#include "object-state.h"
#include "state/fresh-bucket.h"
#include "storage-format-probe.h"
#include "support.h"
#include "tenancy.h"

#include <kj/debug.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <set>
#include <unistd.h>

namespace coworkerd {
namespace {
// The storage check runs before init and on existing clusters. Only
// the deploy identity can inspect the entire cluster prefix. A fresh
// probe never adopts a marker that appeared while it ran.
void checkProbeBucket(ObjectStore& store, kj::WaitScope& wait, const std::optional<state::Bucket>& expected) {
  if (expected) {
    state::integration::SetupStore markers(store);
    auto error = state::checkBucket(markers, state::integration::FORMAT, expected, state::Access::READ,
        {"storage-check", expected->clusterId, {}, state::MemberFeatures::TOOL}).wait(wait);
    KJ_REQUIRE(!error, "missing, changed or incompatible storage check bucket");
    return;
  }
  for (auto prefix: {state::clusterPrefix(), std::string("do/")}) {
    ListingProgress progress;
    std::string token;
    do {
      auto page = store.listPage(prefix, 1, std::move(token)).wait(wait);
      progress.advance(page.nextToken);
      KJ_REQUIRE(page.objects.empty() && page.commonPrefixes.empty(), "unmarked storage check bucket is not fresh");
      token = std::move(page.nextToken);
    } while (!token.empty());
  }
}
}  // namespace

// `coworkerd check storage ENDPOINT BUCKET`: the object store's
// self-check -- the bucket and a signed write with the deploy identity, signed reads with the read identity
// (COWORKERD_READ_ACCESS_KEY, COWORKERD_READ_SECRET_KEY), and unsigned requests refused. Then what the membership on
// the object store needs (docs/s3-truth-and-durable-objects.md section 2), with the deploy identity under check/: a
// create-if-absent twice (the second must find the key existing), a listing whose answer carries a Date header and its
// objects' LastModified, and this machine's clock within COWORKERD_CLOCK_SKEW_TOLERANCE_MS (default 2000) of that Date.
// The concurrent round (8 writers on each of 20 keys) must complete without create errors. It also reports whether
// create-if-absent holds under concurrency as `conditionalPutAtomic` (SeaweedFS before 4.29 answers false).
// Other informational checks: a listing of members/ with the read identity (the 0.4 nodes' identity lists and writes
// members/; a 0.3 read-only one does not) and whether the bucket holds the
// cluster's marker cluster/bucket (`clusterFormat`: init writes it after this check). Reported as well, and not
// part of the contract either: when COWORKERD_READ_NODE_ID names the node the read identity belongs to, that identity's
// prefix policy (`policy`) -- its writes below another node's prefixes (members/<id>x/, nodes/<id>x/: a policy without
// the trailing slash would let them through) and below cluster/, and its reads of credentials and revocations, must be
// refused with AccessDenied, while its own prefixes take a write and a removal and cluster/bucket and a listing of
// members/ stay readable. One JSON line per request, then the contract's line.
// SeaweedFS 4.48, compared with 3.97: an object PUT into a bucket that does not exist still answers 200 (so the
// bucket comes first, here and in init), but its gateway no longer keeps answering NoSuchBucket once the bucket exists,
// and a read signed in the Authorization header no longer needs Write; it refuses the presigned read that also signs
// x-amz-content-sha256 and x-amz-date, so the client presigns reads the standard way (host only, UNSIGNED-PAYLOAD), which
// both versions take.
// With COWORKERD_CHECK_DATA_FORMAT ("all", or check names separated by commas) it also checks what the 0.7 data format
// relies on (docs/durable-data-format.md section 12; node/storage-format-probe.c++): a JSON line of facts per check and
// a named result per check in the contract's `dataFormat`. They take minutes and write up to 68 MiB at once, so init's
// check at every start leaves them out.
int runStorageCheck(int argc, char** argv) {
  try {
    KJ_REQUIRE(argc == 3, "usage: coworkerd check storage ENDPOINT BUCKET");
    auto io = kj::setupAsyncIo();
    coworkerd::ObjectStoreConfig config;
    config.endpoint = argv[1];
    config.bucket = argv[2];
    coworkerd::ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
    std::set<std::string> formatChecks;
    if (const char* named = std::getenv("COWORKERD_CHECK_DATA_FORMAT"); named != nullptr && *named) {
      const auto& known = coworkerd::dataFormatCheckNames();
      std::string list = named;
      if (list == "all") formatChecks.insert(known.begin(), known.end());
      else for (size_t start = 0; start <= list.size();) {
        const auto end = std::min(list.find(',', start), list.size());
        const auto name = list.substr(start, end - start);
        KJ_REQUIRE(std::find(known.begin(), known.end(), name) != known.end(),
            "COWORKERD_CHECK_DATA_FORMAT names an unknown check", name.c_str());
        formatChecks.insert(name);
        start = end + 1;
      }
    }
    auto readerConfig = config;
    if (auto key = std::getenv("COWORKERD_READ_ACCESS_KEY")) readerConfig.accessKey = key;
    if (auto key = std::getenv("COWORKERD_READ_SECRET_KEY")) readerConfig.secretKey = key;
    coworkerd::ObjectStore reader(readerConfig, io.provider->getNetwork(), io.provider->getTimer());
    const std::string bytes = "coworkerd-storage-signature-probe\n";
    const auto digest = coworkerd::objectSha256(bytes);
    const auto key = state::key(state::CodeKey{DEFAULT_TENANT, state::CodeKey::MODULE, digest});
    auto execute = [&](kj::HttpMethod method, std::string target, std::string payload, bool signedRequest) {
      const auto started = std::chrono::steady_clock::now();
      auto& client = method == kj::HttpMethod::GET || method == kj::HttpMethod::HEAD ? reader : store;
      auto response = client.request(method, std::move(target), std::move(payload), signedRequest).wait(io.waitScope);
      const auto elapsed = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - started).count();
      std::cout << "{\"method\":\"" << kj::str(method).cStr() << "\",\"signed\":" << (signedRequest ? "true" : "false")
          << ",\"status\":" << response.status << ",\"bodyBytes\":" << response.bytes.size()
          << ",\"bodySha256\":\"" << coworkerd::objectSha256(response.bytes)
          << "\",\"elapsedMs\":" << elapsed << "}" << std::endl;
      return response;
    };
    auto bucket = execute(kj::HttpMethod::PUT, "", "", true);
    KJ_REQUIRE(bucket.status == 200 || bucket.status == 409, "bucket creation failed");
    state::integration::SetupStore markers(store);
    const auto expected = markers.read().wait(io.waitScope);
    checkProbeBucket(store, io.waitScope, expected);
    KJ_REQUIRE(execute(kj::HttpMethod::PUT, key, bytes, true).status == 200, "signed PUT failed");
    auto get = execute(kj::HttpMethod::GET, key, "", true);
    KJ_REQUIRE(get.status == 200 && get.bytes == bytes, "signed GET failed");
    KJ_REQUIRE(execute(kj::HttpMethod::HEAD, key, "", true).status == 200, "signed HEAD failed");
    for (auto method : {kj::HttpMethod::PUT, kj::HttpMethod::GET, kj::HttpMethod::HEAD}) {
      auto rejected = execute(method, key, method == kj::HttpMethod::PUT ? bytes : "", false);
      KJ_REQUIRE(rejected.status == 403, "STOP: unsigned object request was not rejected");
    }

    // The contract of the membership on the object store.
    uint32_t tolerance = 2000;
    if (auto value = std::getenv("COWORKERD_CLOCK_SKEW_TOLERANCE_MS")) tolerance = static_cast<uint32_t>(std::strtoul(value, nullptr, 10));
    const uint64_t started = realClockUnixMs(), pid = getpid();
    const auto prefix = state::storageCheckPrefix(started, pid);
    auto checkKey = [started, pid](std::string stamp) {
      return state::key(state::StorageCheckKey{started, pid, std::move(stamp)});
    };
    auto createKey = checkKey({});
    auto first = store.create(createKey, "first\n").wait(io.waitScope);
    auto second = store.create(createKey, "second\n").wait(io.waitScope);
    auto kept = store.get(createKey).wait(io.waitScope);
    coworkerd::ClockSample sample;
    sample.sentUnixMs = coworkerd::realClockUnixMs();
    auto listing = store.list(prefix).wait(io.waitScope);
    sample.receivedUnixMs = coworkerd::realClockUnixMs();
    sample.dateUnixMs = listing.dateUnixMs;
    const auto clock = coworkerd::checkClock(sample, tolerance);
    bool lastModified = !listing.objects.empty();
    for (const auto& object : listing.objects) lastModified = lastModified && object.lastModifiedUnixMs > 0;
    store.remove(createKey).wait(io.waitScope);
    // Reported, not required: a check run with a 0.3 read-only identity (no List) still passes as it did.
    std::string membersListed = "\"ok\":false";
    try {
      auto members = reader.list(coworkerd::MEMBERS_PREFIX).wait(io.waitScope);
      membersListed = "\"objects\":" + std::to_string(members.objects.size()) + ",\"ok\":true";
    } catch (const kj::Exception& error) {
      auto reason = std::string(error.getDescription().cStr()).substr(0, 200);
      for (auto& c : reason) if (c == '\n') c = ' ';
      membersListed = "\"ok\":false,\"reason\":" + json::quote(reason);
    }
    // The read identity's prefix policy, when it names its node (reported, not required).
    const auto markerKey = state::key(state::Marker::BUCKET);
    std::string policy = "{\"checked\":false,\"reason\":\"COWORKERD_READ_NODE_ID names no node: the read identity's prefix policy "
        "was not checked\"}";
    if (const char* named = std::getenv("COWORKERD_READ_NODE_ID"); named != nullptr && *named) {
      const std::string node = named, stamp = state::checkStamp(realClockUnixMs(), getpid());
      KJ_REQUIRE(coworkerd::safeName(node), "COWORKERD_READ_NODE_ID is not a node id");
      bool all = true;
      auto memberProbe = state::key(state::ProbeKey{node, state::ProbeKey::MEMBER, stamp});
      auto nodeProbe = state::key(state::ProbeKey{node, state::ProbeKey::NODE, state::probeRun() + "-0"});
      std::string items;
      auto item = [&](const char* name, kj::HttpMethod method, const std::string& key, bool allowed, bool empty = false) {
        auto response = reader.request(method, key, method == kj::HttpMethod::PUT && !empty ? std::string("coworkerd check storage\n") : std::string(),
            true).wait(io.waitScope);
        const auto code = coworkerd::objectErrorCode(response.bytes);
        const bool denied = response.status == 403 && code == "AccessDenied";
        const bool ok = allowed ? ((response.status >= 200 && response.status < 300) ||
            (method == kj::HttpMethod::GET && response.status == 404)) : denied;
        all = all && ok;
        // A write the policy should have refused but the store took is removed again, with the deploy identity.
        if (!allowed && method == kj::HttpMethod::PUT && response.status == 200) store.remove(key).wait(io.waitScope);
        items += std::string(items.empty() ? "" : ",") + "{\"item\":\"" + name + "\",\"method\":\"" + kj::str(method).cStr() +
            "\",\"key\":\"" + key + "\",\"status\":" + std::to_string(response.status) + ",\"code\":\"" + code +
            "\",\"expected\":\"" + (allowed ? "allowed" : "denied") + "\",\"ok\":" + (ok ? "true" : "false") + "}";
      };
      auto other = node.size() < 255 ? node + "x" : node.substr(0, 254);
      item("write another node's members/", kj::HttpMethod::PUT,
          state::key(state::ProbeKey{other, state::ProbeKey::MEMBER, stamp}), false);
      item("write another node's nodes/", kj::HttpMethod::PUT,
          state::key(state::ProbeKey{other, state::ProbeKey::NODE, state::probeRun() + "-0"}), false);
      item("write cluster/", kj::HttpMethod::PUT, "cluster/" + stamp, false);
      for (bool revoked: {false, true}) {
        auto key = state::key(state::CredentialKey{DEFAULT_TENANT, "0000000000000000", revoked});
        item(revoked ? "read revocation" : "read credential", kj::HttpMethod::GET, key, false);
      }
      item("write its own members/", kj::HttpMethod::PUT, memberProbe, true);
      item("remove its own members/", kj::HttpMethod::DELETE, memberProbe, true);
      item("write its own nodes/", kj::HttpMethod::PUT, nodeProbe, true);
      item("remove its own nodes/", kj::HttpMethod::DELETE, nodeProbe, true);
      const auto alarmPrefix = "alarm-wake/by-owner/" + node + "/";
      const auto alarmProbe = alarmPrefix + "check-" + std::to_string(realClockUnixMs()) + "-" + std::to_string(getpid());
      item("write its own alarm marker", kj::HttpMethod::PUT, alarmProbe, true, true);
      item("remove its own alarm marker", kj::HttpMethod::DELETE, alarmProbe, true);
      bool markerListed = true;uint32_t markerListStatus = 200;std::string markerListCode;
      try { reader.listPage(alarmPrefix, 1).wait(io.waitScope); }
      catch (const kj::Exception& error) {
        markerListed = false;
        const std::string description(error.getDescription().cStr());
        markerListStatus = description.find("HTTP 403") != std::string::npos ? 403 : 0;
        if (description.find("AccessDenied") != std::string::npos) markerListCode = "AccessDenied";
      }
      all = all && markerListed;
      items += ",{\"item\":\"list its own alarm markers\",\"method\":\"GET\",\"prefix\":\"" + alarmPrefix +
          "\",\"status\":" + std::to_string(markerListStatus) + ",\"code\":\"" + markerListCode +
          "\",\"expectedAllowed\":true,\"ok\":" + (markerListed ? "true" : "false") + "}";
      item("read cluster/bucket", kj::HttpMethod::GET, markerKey, true);
      item("check legacy cluster marker", kj::HttpMethod::GET, state::key(state::Marker::LEGACY_CLUSTER), true);
      item("check legacy root marker", kj::HttpMethod::GET, state::key(state::Marker::LEGACY_ROOT), true);
      bool listed = true;
      try { reader.list(coworkerd::MEMBERS_PREFIX).wait(io.waitScope); } catch (const kj::Exception&) { listed = false; }
      all = all && listed;
      policy = "{\"checked\":true,\"nodeId\":\"" + node + "\",\"items\":[" + items + "],\"listMembers\":" + (listed ? "true" : "false") +
          ",\"ok\":" + (all ? "true" : "false") + "}";
    }
    // Reported, not required (init runs this check before it writes the marker): whether the bucket already holds the
    // cluster's marker, cluster/bucket, without which nodes and the control plane refuse to start.
    const auto marker = reader.get(markerKey).wait(io.waitScope);
    // Put the concurrent round last so an outage during the round still leaves a contract report.
    const auto measurement = coworkerd::measureConditionalPut(store, checkKey, 8, 20).wait(io.waitScope);
    std::string dataFormat = "null";
    bool dataFormatOk = true;
    if (!formatChecks.empty()) {
      dataFormat = coworkerd::runDataFormatChecks(store, io.provider->getNetwork(), io.provider->getTimer(), io.waitScope,
          prefix + "format/", formatChecks);
      dataFormatOk = dataFormat.ends_with(",\"ok\":true}");
    }
    checkProbeBucket(store, io.waitScope, expected);
    const bool sequential = first.created && !second.created && kept.bytes == "first\n";
    const bool clockOk = clock.readable && !clock.exceeds;
    const bool listingOk = listing.dateUnixMs > 0 && lastModified;
    const bool concurrencyOk = measurement.errors.empty();
    std::string failedStages;
    auto recordFailure = [&](bool passed, const char* stage) {
      if (!passed) {
        if (!failedStages.empty()) failedStages += ',';
        failedStages += coworkerd::json::quote(stage);
      }
    };
    recordFailure(sequential, "createIfAbsent");
    recordFailure(listingOk, "listing");
    recordFailure(clockOk, "clock");
    recordFailure(concurrencyOk, "concurrency");
    recordFailure(dataFormatOk, "dataFormat");
    const bool ok = failedStages.empty();
    std::cout << "{\"contract\":{\"createIfAbsent\":{\"firstStatus\":" << first.status << ",\"secondStatus\":" << second.status
        << ",\"secondFoundTheKey\":" << (second.created ? "false" : "true") << ",\"firstBytesKept\":"
        << (kept.bytes == "first\n" ? "true" : "false") << ",\"ok\":" << (sequential ? "true" : "false")
        << "},\"listing\":{\"objects\":" << listing.objects.size() << ",\"dateHeader\":" << (listing.dateUnixMs > 0 ? "true" : "false")
        << ",\"lastModified\":" << (lastModified ? "true" : "false") << "},\"clock\":{\"skewMs\":" << clock.skewMs
        << ",\"minSkewMs\":" << clock.minSkewMs << ",\"maxSkewMs\":" << clock.maxSkewMs << ",\"toleranceMs\":" << tolerance
        << ",\"ok\":" << (clockOk ? "true" : "false") << "},\"readIdentityLists\":{\"prefix\":\"members/\"," << membersListed
        << "},\"clusterFormat\":{\"key\":\"" << markerKey << "\",\"present\":"
        << (marker.status == 200 ? "true" : "false") << ",\"status\":" << marker.status
        << "},\"policy\":" << policy << ",\"conditionalPutAtomic\":" << (measurement.atomic() ? "true" : "false")
        << ",\"concurrency\":" << measurement.json() << ",\"dataFormat\":" << dataFormat << ",\"failedStages\":[" << failedStages
        << "],\"ok\":" << (ok ? "true" : "false") << "}}" << std::endl;
    KJ_REQUIRE(sequential, "the second create-if-absent of a key did not find it existing");
    KJ_REQUIRE(listingOk, "the listing's answer lacks its Date header or LastModified");
    KJ_REQUIRE(clockOk, "this machine's clock differs from the object store's Date by more than the tolerance");
    KJ_REQUIRE(concurrencyOk, "the concurrent create-if-absent check failed");
    KJ_REQUIRE(dataFormatOk, "a storage check of the data format failed");
    return 0;
  } catch (const kj::Exception& error) {
    std::cerr << error.getDescription().cStr() << std::endl;
    return 1;
  }
}
}  // namespace coworkerd
