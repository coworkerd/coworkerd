#include "config.h"
#include <kj/debug.h>

#include <array>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <string>
#include <string_view>
#include <unistd.h>
#include <vector>

namespace {
namespace fs = std::filesystem;

// This is a separate CTest process. Remove inherited limit overrides so that it
// also exercises the node configuration file's own defaults.
struct Fixture {
  Fixture() {
    std::string scratch = (fs::temp_directory_path() / "coworkerd-config-test-XXXXXX").string();
    KJ_REQUIRE(::mkdtemp(scratch.data()) != nullptr, "could not create test directory");
    directory = scratch;
    unsetenv("COWORKERD_CPU_LIMIT_MS");
    unsetenv("COWORKERD_MEMORY_LIMIT_MIB");
  }
  ~Fixture() { std::error_code ignored; fs::remove_all(directory, ignored); }
  coworkerd::ServerConfig load(const std::string& json) {
    const auto path = directory / "server.json";
    std::ofstream out(path);
    out << json;
    out.close();
    KJ_REQUIRE(out.good(), "could not write test configuration");
    return coworkerd::ServerConfig::load(path);
  }
  fs::path directory;
};

struct IdleCase { const char* name; unsigned threshold; const char* diagnostic; };
constexpr std::array idleCases{
  IdleCase{"off", 0, ""},
  IdleCase{"valid", 101, ""},
  IdleCase{"equal", 100, "idleEvictMs"},
  IdleCase{"below", 99, "idleEvictMs"},
};

void idleConfiguration(Fixture& fixture) {
  KJ_REQUIRE(fixture.load("{}").processPool.ordinaryCopyLingerMs == 1000,
      "stateless copy threads should linger for one second by default");
  const auto immediate = fixture.load(
      R"({"processPool":{"ordinaryCopyLingerMs":0},"idleEvictMs":0})");
  KJ_REQUIRE(immediate.processPool.ordinaryCopyLingerMs == 0 &&
      immediate.processPool.idleEvictMs == 0,
      "zero settings for thread linger and isolate idle eviction must be preserved");
  for (const auto& row : idleCases) {
    std::string reason;
    try {
      const auto config = fixture.load("{\"placement\":{\"idleMs\":100},\"idleEvictMs\":" +
          std::to_string(row.threshold) + "}");
      config.processPool.validate();
      KJ_REQUIRE(config.processPool.heatIdleMs == 100 && config.processPool.idleEvictMs == row.threshold, "idle settings not mapped", row.name);
    } catch (const kj::Exception& error) { reason = error.getDescription().cStr(); }
    if (*row.diagnostic) {
      KJ_REQUIRE(reason.find(row.diagnostic) != std::string::npos, "expected a named refusal", row.name, reason.c_str());
    } else {
      KJ_REQUIRE(reason.empty(), "valid configuration refused", row.name, reason.c_str());
    }
  }
}

void admissionConfiguration(Fixture& fixture) {
  const auto config = fixture.load(R"({"processPool":{"inFlightLimit":400}})");
  KJ_REQUIRE(config.processPool.inFlightLimit == 400);
  fixture.load(R"({"processPool":{"inFlightLimit":16384}})").processPool.validate();
  fixture.load(R"({"processPool":{"inFlightLimit":16385}})").processPool.validate();
}

void placementConfiguration(Fixture& fixture) {
  KJ_REQUIRE(coworkerd::ServerConfig{}.initialPlacementHops == 3);
  KJ_REQUIRE(fixture.load("{}").initialPlacementHops == 3);
  KJ_REQUIRE(fixture.load(R"({"initialPlacementHops":4})").initialPlacementHops == 4);
  KJ_REQUIRE(coworkerd::ServerConfig{}.subcalls == "local");
  KJ_REQUIRE(fixture.load("{}").subcalls == "local");
  KJ_REQUIRE(fixture.load(R"({"placement":{"subcalls":"home"}})").subcalls == "home");
}

void memoryConfiguration(Fixture& fixture) {
  for (const auto& [field, json] : std::array{
      std::pair{"memoryWatermarkEnabled", R"({"memoryWatermarkEnabled":false})"},
      std::pair{"placement.loadBandForTest", R"({"placement":{"loadBandForTest":"green"}})"},
  }) {
    std::string refusal;
    try { fixture.load(json); }
    catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
    KJ_REQUIRE(refusal.find(std::string(field) + " was removed") != std::string::npos &&
        refusal.find("Remove it.") != std::string::npos, refusal.c_str());
  }
  for (const auto* value : {"", "0", "1"}) {
    KJ_SYSCALL(setenv("COWORKERD_MEMORY_WATERMARK_ENABLED", value, 1));
    std::string refusal;
    try { coworkerd::ServerConfig::load({}); }
    catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
    KJ_SYSCALL(unsetenv("COWORKERD_MEMORY_WATERMARK_ENABLED"));
    KJ_REQUIRE(refusal.find("COWORKERD_MEMORY_WATERMARK_ENABLED was removed") != std::string::npos &&
        refusal.find("Remove it.") != std::string::npos, value, refusal.c_str());
  }
  const auto config = fixture.load(R"({"memoryBudgetBytes":2147483648,"processPool":{"count":4}})");
  KJ_REQUIRE(config.memoryBudgetBytes == 2147483648ULL && config.processPool.count == 4,
      "explicit memory budget and pool size must be preserved");
  const auto& defaults = config.processPool.memoryPressure;
  KJ_REQUIRE(defaults.stopExpansionPercent == 80 && defaults.stopOrdinaryPercent == 90 &&
      defaults.stopObjectsPercent == 95);
  const auto custom = fixture.load(R"({"processPool":{"memoryPressure":{
      "stopExpansionPercent":91.5,"stopOrdinaryPercent":95,"stopObjectsPercent":99.25}}})");
  KJ_REQUIRE(custom.processPool.memoryPressure.stopExpansionPercent == 91.5 &&
      custom.processPool.memoryPressure.stopOrdinaryPercent == 95 &&
      custom.processPool.memoryPressure.stopObjectsPercent == 99.25);
  for (const char* field : {R"("stopExpansionPercent":0)", R"("stopExpansionPercent":90)",
       R"("stopOrdinaryPercent":96)", R"("stopObjectsPercent":100)"}) {
    std::string error;
    try { fixture.load(std::string(R"({"processPool":{"memoryPressure":{)") + field + "}}}"); }
    catch (const kj::Exception& e) { error = e.getDescription().cStr(); }
    KJ_REQUIRE(error.find("memoryPressure") != std::string::npos, field);
  }
  KJ_REQUIRE(config.processPool.memoryLimitMiB == 128, "default limit must be 128 MiB");
  KJ_REQUIRE(fixture.load(R"({"memoryLimitMiB":64})").processPool.memoryLimitMiB == 64, "explicit limit must be 64 MiB");
  std::string refusal;
  try { fixture.load(R"({"memoryLimitMiB":0})"); }
  catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
  KJ_REQUIRE(refusal.find("memoryLimitMiB") != std::string::npos, "the file cannot turn off the limit");
  setenv("COWORKERD_MEMORY_LIMIT_MIB", "0", 1);
  KJ_REQUIRE(fixture.load(R"({"memoryLimitMiB":0})").processPool.memoryLimitMiB == 0,
      "a deliberate environment override permits zero");
}

void rotationConfiguration(Fixture& fixture) {
  for (const auto* text : {R"({"rotation":{}})", R"({"rotation":null})"}) {
    std::string refusal;
    try { fixture.load(text); }
    catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
    KJ_REQUIRE(refusal.find("rotation was removed") != std::string::npos, refusal.c_str());
  }
  for (const auto& [field, environment] : std::array{
      std::pair{"binaryCheckMs", "COWORKERD_ROTATION_BINARY_CHECK_MS"},
      std::pair{"drainTimeoutMs", "COWORKERD_ROTATION_DRAIN_TIMEOUT_MS"},
      std::pair{"termGraceMs", "COWORKERD_ROTATION_TERM_GRACE_MS"},
      std::pair{"retryMs", "COWORKERD_ROTATION_RETRY_MS"},
      std::pair{"unknown", "COWORKERD_ROTATION_UNKNOWN"},
      std::pair{"residentBytes", "COWORKERD_ROTATION_RESIDENT_BYTES"},
      std::pair{"maxAgeMs", "COWORKERD_ROTATION_MAX_AGE_MS"},
      std::pair{"maxRequests", "COWORKERD_ROTATION_MAX_REQUESTS"},
  }) {
    for (const auto* value : {"0", "1000"}) {
      std::string refusal;
      try { fixture.load(std::string("{\"rotation\":{\"") + field + "\":" + value + "}}"); }
      catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
      KJ_REQUIRE(refusal.find("rotation was removed") != std::string::npos &&
          refusal.find("one node at a time") != std::string::npos, value, refusal.c_str());
    }
    for (const auto* value : {"", "0"}) {
      KJ_SYSCALL(setenv(environment, value, 1));
      std::string refusal;
      try { coworkerd::ServerConfig::load({}); }
      catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
      KJ_SYSCALL(unsetenv(environment));
      KJ_REQUIRE(refusal.find(environment) != std::string::npos && refusal.find("was removed") != std::string::npos &&
          refusal.find("one node at a time") != std::string::npos, value, refusal.c_str());
    }
  }
}

void webSocketConfiguration(Fixture& fixture) {
  const auto defaults = fixture.load("{}");
  KJ_REQUIRE(defaults.residentHttpMaxInFlight == 0);
  KJ_REQUIRE(fixture.load(R"({"ingress":{"residentHttpMaxInFlight":48}})").residentHttpMaxInFlight == 48);
  bool tooMany = false;
  try { fixture.load(R"({"ingress":{"residentHttpMaxInFlight":193}})"); }
  catch (const kj::Exception&) { tooMany = true; }
  KJ_REQUIRE(tooMany);
  KJ_REQUIRE(defaults.webSocketsPerNode == 0 && defaults.durableSocketFrameBytesPerNode == (128ull << 20));
  KJ_REQUIRE(fixture.load(R"({"ingress":{"webSocketsPerNode":2}})").webSocketsPerNode == 2);
  KJ_REQUIRE(fixture.load(R"({"durableObjects":{"socketFrameBytesPerNode":8}})").durableSocketFrameBytesPerNode == 8);
  KJ_REQUIRE(fixture.load("{}").durableLog.partnerGrants);
  KJ_REQUIRE(!fixture.load(R"({"durableObjects":{"partnerGrants":false}})").durableLog.partnerGrants);
  for (const auto* oldLimit : {"0", "1000"}) {
    std::string refusal;
    try { fixture.load(std::string("{\"ingress\":{\"webSocketsPerTenant\":") + oldLimit + "}}"); }
    catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
    KJ_REQUIRE(refusal.find("ingress.webSocketsPerTenant was removed") != std::string::npos &&
        refusal.find("ingress.webSocketsPerNode") != std::string::npos, refusal.c_str());
  }
}

void durableConfiguration(Fixture& fixture) {
  KJ_REQUIRE(fixture.load("{}").ineffectiveDurableSettings.empty());
  KJ_REQUIRE(fixture.load(R"({"durableObjects":{"segmentIntervalMs":100,"checkpointBytes":65536}})")
      .ineffectiveDurableSettings.empty());
  KJ_REQUIRE(fixture.load(R"({"durableObjects":{"snapshotBytes":67108864,"peers":1}})")
      .ineffectiveDurableSettings == "snapshotBytes");
  const auto configured = fixture.load(R"({"durableObjects":{
    "uploadRetryMaxMs":30000,"recoverTimeoutMs":30000,"snapshotPartBytes":16777216,
    "segmentBytes":16777216,"snapshotBytes":67108864,"snapshotIntervalMs":86400000,
    "idleCheckpointMs":0,"uploadRetryMs":500,"segmentIntervalMs":100,"diskBytes":8192}})");
  KJ_REQUIRE(configured.ineffectiveDurableSettings ==
      "recoverTimeoutMs, segmentBytes, snapshotBytes, snapshotIntervalMs, snapshotPartBytes, "
      "diskBytes, idleCheckpointMs, uploadRetryMs, uploadRetryMaxMs");

  KJ_REQUIRE(fixture.load("{}").processPool.durableProcesses == 1);
  KJ_REQUIRE(fixture.load(R"({"durableObjects":{"processes":0}})").processPool.durableProcesses == 0);
  for (const auto& [name, config] : std::array{
      std::pair{"threadedStorage", R"({"durableObjects":{"threadedStorage":true}})"},
      std::pair{"threadedStorage", R"({"durableObjects":{"threadedStorage":false}})"},
      std::pair{"alarmFireConcurrency", R"({"durableObjects":{"alarmFireConcurrency":2}})"},
      std::pair{"runtimePath", R"({"runtimePath":"retired.js"})"},
      std::pair{"workerdPath", R"({"workerdPath":"retired-workerd"})"},
      std::pair{"sqlCpuLimitMs", R"({"processPool":{"sqlCpuLimitMs":200}})"},
      std::pair{"sqlWallLimitMs", R"({"processPool":{"sqlWallLimitMs":800}})"},
      std::pair{"probeOverdueMs", R"({"processPool":{"probeOverdueMs":400}})"},
      std::pair{"pausedAdmissionWaitMs", R"({"processPool":{"pausedAdmissionWaitMs":1000}})"},
      std::pair{"gc", R"({"gc":{"budgetMs":2000}})"},
      std::pair{"idleDestroyIntervalMs", R"({"idleDestroyIntervalMs":10})"}
  }) {
    std::string refusal;
    try { fixture.load(config); }
    catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
    KJ_REQUIRE(refusal.find("Unknown field") != std::string::npos &&
        refusal.find(name) != std::string::npos, name, refusal.c_str());
  }
}

void egressConfiguration(Fixture& fixture) {
  const auto defaults = fixture.load("{}").egress;
  KJ_REQUIRE(defaults.concurrency == 0 && defaults.requestsPerSecond == 0);
  const auto disabled = fixture.load(R"({"egress":{"concurrency":0,"requestsPerSecond":0}})").egress;
  KJ_REQUIRE(disabled.concurrency == 0 && disabled.requestsPerSecond == 0);
  const auto explicitLimits = fixture.load(R"({"egress":{"concurrency":32,"requestsPerSecond":100}})").egress;
  KJ_REQUIRE(explicitLimits.concurrency == 32 && explicitLimits.requestsPerSecond == 100);
  for (const auto* legacy : {"[]", "null", "{}", "false", "0", "\"\"",
      R"([{"tenant":"shop","allow":["api.example.com"]}])",
      R"([{"tenant":"shop","concurrency":64,"requestsPerSecond":200}])"}) {
    std::string reason;
    try { fixture.load(std::string("{\"egress\":{\"tenants\":") + legacy + "}}"); }
    catch (const kj::Exception& error) { reason = error.getDescription().cStr(); }
    KJ_REQUIRE(reason.find("egress.tenants was removed") != std::string::npos &&
        reason.find("outbound Workers") != std::string::npos &&
        reason.find("egress.privateNetwork") != std::string::npos,
        "even an empty legacy key must give the migration diagnostic", legacy, reason.c_str());
  }
  std::string refusal;
  try { fixture.load(R"({"egress":{"timeoutMs":0}})"); }
  catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
  KJ_REQUIRE(refusal.find("egress.timeoutMs") != std::string::npos);

  // Raw TCP: closed unless a list names a port.
  KJ_REQUIRE(defaults.tcpPublicPorts.empty() && defaults.tcpPrivatePorts.empty());
  KJ_REQUIRE(defaults.tcpIdleMs == 900000 && defaults.tcpConcurrency == 256 && defaults.tcpConnectsPerSecond == 100);
  const auto refused = [](const std::function<void()>& attempt) {
    try { attempt(); }
    catch (const kj::Exception& error) { return std::string(error.getDescription().cStr()); }
    return std::string();
  };
  const char* const image = R"({"egress":{"clusterAddresses":["apiserver:8940"],"tcpPublicPorts":["5432","9000-9100"],
      "tcpPrivatePorts":["1-65535"],"tcpIdleMs":1000,"tcpConcurrency":2,"tcpConnectsPerSecond":3}})";
  const auto tcp = fixture.load(image).egress;
  KJ_REQUIRE((tcp.tcpPublicPorts == std::vector<coworkerd::PortRange>{{5432, 5432}, {9000, 9100}}));
  KJ_REQUIRE((tcp.tcpPrivatePorts == std::vector<coworkerd::PortRange>{{1, 65535}}));
  KJ_REQUIRE(tcp.tcpIdleMs == 1000 && tcp.tcpConcurrency == 2 && tcp.tcpConnectsPerSecond == 3);
  KJ_REQUIRE(coworkerd::portListText(tcp.tcpPublicPorts) == "5432,9000-9100" && coworkerd::portListText({}).empty());
  const std::vector<std::string> bad = {"", " ", "0", "65536", "99999", "123456", "-1", "+5", "5432 ", "0x50", "http", "all", "*",
      "80-", "-80", "80-79", "80-90-100", "0-10", "80-65536", "80..90", "5432;6379"};
  for (const auto& text : bad)
    for (const std::string list : {"tcpPublicPorts", "tcpPrivatePorts"})
      KJ_REQUIRE(refused([&] { fixture.load("{\"egress\":{\"" + list + "\":[\"" + text + "\"]}}"); }).find("egress." + list) !=
          std::string::npos, list.c_str(), text.c_str());
  KJ_REQUIRE(!refused([&] { fixture.load(R"({"egress":{"tcpIdleMs":0}})"); }).empty());

  // The environment: the port lists replace the file's, the cluster addresses add to them.
  std::map<std::string, std::string> variables;
  const auto environment = [&](const char* name) -> const char* {
    auto found = variables.find(name);
    return found == variables.end() ? nullptr : found->second.c_str();
  };
  const auto with = [&](std::map<std::string, std::string> values) {
    variables = std::move(values);
    auto config = fixture.load(image).egress;
    coworkerd::applyEgressEnvironment(config, environment);
    return config;
  };
  for (const auto& unchanged : {with({}), with({{"COWORKERD_EGRESS_TCP_PUBLIC_PORTS", ""}, {"COWORKERD_EGRESS_TCP_PRIVATE_PORTS", ""},
           {"COWORKERD_EGRESS_CLUSTER_ADDRESSES", ""}})})
    KJ_REQUIRE(unchanged.tcpPublicPorts == tcp.tcpPublicPorts && unchanged.tcpPrivatePorts == tcp.tcpPrivatePorts &&
        unchanged.clusterAddresses == tcp.clusterAddresses);
  const auto changed = with({{"COWORKERD_EGRESS_TCP_PUBLIC_PORTS", "5432,6379, 9000-9100"}, {"COWORKERD_EGRESS_TCP_PRIVATE_PORTS", "3306"},
      {"COWORKERD_EGRESS_CLUSTER_ADDRESSES", "203.0.113.7, lb.example.com:443,10.9.0.0/16"}});
  KJ_REQUIRE(coworkerd::portListText(changed.tcpPublicPorts) == "5432,6379,9000-9100" && coworkerd::portListText(changed.tcpPrivatePorts) == "3306");
  KJ_REQUIRE((changed.clusterAddresses == std::vector<std::string>{"apiserver:8940", "203.0.113.7", "lb.example.com:443", "10.9.0.0/16"}),
      "the control plane's address that the image writes stays in the list");
  for (const std::string name : {"COWORKERD_EGRESS_TCP_PUBLIC_PORTS", "COWORKERD_EGRESS_TCP_PRIVATE_PORTS"}) {
    for (const auto& text : bad) {
      if (text.empty() || text == "5432 ") continue;  // unset, and a space beside an item
      for (const auto& list : {text, "5432," + text, text + ",5432"})
        KJ_REQUIRE(refused([&] { with({{name, list}}); }).find(name) != std::string::npos, name.c_str(), list.c_str());
    }
    for (const char* list : {",", "5432,", ",5432", "5432,,6379"})
      KJ_REQUIRE(refused([&] { with({{name, list}}); }).find(name) != std::string::npos, name.c_str(), list);
  }
  KJ_REQUIRE(!refused([&] { with({{"COWORKERD_EGRESS_CLUSTER_ADDRESSES", "10.0.0.1,"}}); }).empty());
}

// With the object store's membership the grace must exceed the heartbeat interval by more than 2,150 ms. The
// refusal names every value. The defaults (15 s, 5 s, 10 s) and the small test configuration (5 s, 1 s, 3.5 s) start.
void livenessGraceConfiguration(Fixture& fixture) {
  const auto load = [&](const std::string& membership) {
    return fixture.load(R"({"storage":{"endpoint":"http://127.0.0.1:9","bucket":"b"},"desiredState":{"backend":"file"})" +
        (membership.empty() ? std::string() : ",\"membership\":" + membership) + "}");
  };
  // What a node does at startup: load, then its own lease's margin.
  const auto with = [&](const std::string& membership) {
    auto config = load(membership);
    coworkerd::checkNodeLeaseMargin(config.membership);
    return config;
  };
  const auto defaults = with("");
  KJ_REQUIRE(defaults.membership.backend == "objectStore" && defaults.membership.ttlSeconds == 15 &&
      defaults.membership.heartbeatIntervalMs == 5000 && defaults.membership.livenessGraceMs == 10000);
  KJ_REQUIRE(with(R"({"ttlSeconds":5,"heartbeatIntervalMs":1000,"livenessGraceMs":3500})").membership.livenessGraceMs == 3500);
  KJ_REQUIRE(with(R"({"ttlSeconds":5,"heartbeatIntervalMs":1000,"livenessGraceMs":3151})").membership.livenessGraceMs == 3151);
  struct Refused { const char* membership; std::vector<std::string> named; };
  for (const auto& row : {
           Refused{R"({"ttlSeconds":5,"heartbeatIntervalMs":1000,"livenessGraceMs":3150})",
               {"livenessGraceMs 3150", "heartbeatIntervalMs 1000", "ttlSeconds 5", "+ 2150 ms", "is 3151"}},
           Refused{R"({"ttlSeconds":4,"heartbeatIntervalMs":500,"livenessGraceMs":2500})",
               {"livenessGraceMs 2500", "heartbeatIntervalMs 500", "ttlSeconds 4", "is 2651"}}}) {
    std::string refusal;
    try { with(row.membership); } catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
    KJ_REQUIRE(refusal.rfind("membership.livenessGraceMs must be greater than", 0) == 0, "the refusal is the message itself",
        refusal.c_str());
    for (const auto& value : row.named)
      KJ_REQUIRE(refusal.find(value) != std::string::npos, "the refusal must name the value", value.c_str(), refusal.c_str());
  }
  // The control plane loads the same file without the node's check: the install guide has it set only the TTL and
  // the grace, so the interval stays the default 5000 ms, which a node with that grace would refuse.
  const auto control = load(R"({"ttlSeconds":15,"livenessGraceMs":5000})");
  KJ_REQUIRE(control.membership.heartbeatIntervalMs == 5000 && control.membership.livenessGraceMs == 5000);
  std::string nodeRefusal;
  try { coworkerd::checkNodeLeaseMargin(control.membership); }
  catch (const kj::Exception& error) { nodeRefusal = error.getDescription().cStr(); }
  KJ_REQUIRE(nodeRefusal.find("is 7151") != std::string::npos, nodeRefusal.c_str());
  // The shared configuration check runs first if grace is below the interval.
  std::string earlyRefusal;
  try { with(R"({"ttlSeconds":5,"heartbeatIntervalMs":1000,"livenessGraceMs":999})"); }
  catch (const kj::Exception& e) { earlyRefusal = e.getDescription().cStr(); }
  KJ_REQUIRE(earlyRefusal.find("is 3151") != std::string::npos, earlyRefusal.c_str());
  // The file membership has no lease: its timing is not checked.
  const auto file = fixture.load(R"({"membership":{"backend":"file","heartbeatIntervalMs":500,"livenessGraceMs":750}})");
  coworkerd::checkNodeLeaseMargin(file.membership);
  KJ_REQUIRE(file.membership.backend == "file");
}

void storageRetriesConfiguration(Fixture& fixture) {
  const auto settings = fixture.load("{}").desiredState;
  KJ_REQUIRE(settings.tenantCacheMaxBytes == 134217728 && settings.packageCacheMaxBytes == 33554432 &&
      settings.manifestCacheMaxBytes == 536870912 && settings.changeRetentionHours == 24);
  for (unsigned hours: {0, 1, 168, 169}) {
    bool rejected = false;
    try {
      auto retention = fixture.load(R"({"desiredState":{"changeRetentionHours":)" + std::to_string(hours) + "}}");
      KJ_REQUIRE(retention.desiredState.changeRetentionHours == hours);
    } catch (const kj::Exception&) { rejected = true; }
    KJ_REQUIRE(rejected == (hours == 0 || hours > 168));
  }
  const auto sizes = fixture.load(
      R"({"desiredState":{"tenantCacheMaxBytes":65536,"packageCacheMaxBytes":0,"manifestCacheMaxBytes":0}})").desiredState;
  KJ_REQUIRE(sizes.tenantCacheMaxBytes == 65536 && sizes.packageCacheMaxBytes == 0 && sizes.manifestCacheMaxBytes == 0);
  bool tooSmall = false;
  try { fixture.load(R"({"desiredState":{"tenantCacheMaxBytes":4095}})"); }
  catch (const kj::Exception&) { tooSmall = true; }
  KJ_REQUIRE(tooSmall);
  const auto& defaults = settings.objectStore;
  KJ_REQUIRE(defaults.operationTimeoutMs == 0 && defaults.max503Retries == 3 &&
      defaults.retryInitialBackoffMs == 100 && defaults.retryMaxBackoffMs == 400);
  const std::string options = R"({"endpoint":"http://127.0.0.1:9","operationTimeoutMs":32000,"max503Retries":0,)"
      R"("retryInitialBackoffMs":35,"retryMaxBackoffMs":95})";
  for (const auto& json : {
      R"({"desiredState":{"backend":"file"},"storage":)" + options + "}",
      R"({"desiredState":{"objectStore":)" + options + "}}"}) {
    const auto store = fixture.load(json).desiredState.objectStore;
    KJ_REQUIRE(store.operationTimeoutMs == 32000 && store.max503Retries == 0 &&
        store.retryInitialBackoffMs == 35 && store.retryMaxBackoffMs == 95, json.c_str());
  }
  std::string refusal;
  try {
    fixture.load(R"({"desiredState":{"objectStore":{"retryInitialBackoffMs":401}}})");
  } catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
  KJ_REQUIRE(refusal.find("retryInitialBackoffMs") != std::string::npos, refusal.c_str());
  for (auto ms : {1, 31999, 900001}) {
    refusal.clear();
    try {
      fixture.load(R"({"desiredState":{"objectStore":{"operationTimeoutMs":)" + std::to_string(ms) + "}}}");
    } catch (const kj::Exception& error) { refusal = error.getDescription().cStr(); }
    KJ_REQUIRE(refusal.find("operationTimeoutMs") != std::string::npos, ms, refusal.c_str());
  }
}

}

int main(int argc, char** argv) {
  try {
    KJ_REQUIRE(argc == 2, "select a configuration test case");
    Fixture fixture;
    const std::string_view label = argv[1];
    if (label == "idle") idleConfiguration(fixture);
    else if (label == "admission") admissionConfiguration(fixture);
    else if (label == "placement") placementConfiguration(fixture);
    else if (label == "memory") memoryConfiguration(fixture);
    else if (label == "websocket") webSocketConfiguration(fixture);
    else if (label == "rotation") rotationConfiguration(fixture);
    else if (label == "durable") durableConfiguration(fixture);
    else if (label == "egress") egressConfiguration(fixture);
    else if (label == "liveness-grace") livenessGraceConfiguration(fixture);
    else if (label == "storage-retries") storageRetriesConfiguration(fixture);
    else KJ_FAIL_REQUIRE("unknown configuration test case", argv[1]);
  } catch (const kj::Exception& error) {
    std::cerr << error.getDescription().cStr() << '\n';
    return 1;
  }
}
