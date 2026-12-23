#include "caller-lease.h"
#include "platform-definition.h"
#include "platform-source.h"

#ifdef COWORKERD_PLATFORM_FIXTURE
#include "json.h"
#include "support.h"

#include <capnp/message.h>
#include <kj/debug.h>
#include <cstdlib>
#include <chrono>
#include <fstream>
#include <thread>
#endif

namespace coworkerd {

kj::Own<CallerLeaseServer> newObjectCallerLease(kj::Timer& timer, std::shared_ptr<RequestLease> lease) {
#ifdef COWORKERD_PLATFORM_FIXTURE
  if (const char* gate = std::getenv("COWORKERD_TEST_OBJECT_DRAIN_GATE");
      gate && std::filesystem::exists(gate)) {
    class HeldDrain final: public CallerLeaseServer {
    public:
      HeldDrain(kj::Timer& timer, std::shared_ptr<RequestLease> lease, const char* gate)
          : CallerLeaseServer(std::move(lease)), timer(timer), gate(gate) {}
      kj::Promise<void> waitForDrain(WaitForDrainContext context) override {
        const auto deadline = timer.now() + 5 * kj::SECONDS;
        fprintf(stderr, "[object-drain-test] holding notice\n");
        while (std::filesystem::exists(gate)) {
          KJ_REQUIRE(timer.now() < deadline, "object drain test gate timed out");
          co_await timer.afterDelay(5 * kj::MILLISECONDS);
        }
        co_await CallerLeaseServer::waitForDrain(kj::mv(context));
        fprintf(stderr, "[object-drain-test] released notice\n");
      }
    private:
      kj::Timer& timer;
      std::filesystem::path gate;
    };
    return kj::heap<HeldDrain>(timer, std::move(lease), gate);
  }
#else
  (void)timer;
#endif
  return kj::heap<CallerLeaseServer>(std::move(lease));
}

const std::string& sqlDatabaseSource() {
  static const auto source = []() {
    std::string module = SQL_DATABASE_SOURCE;
#ifdef COWORKERD_PLATFORM_FIXTURE
    // Both database hosts use the same module. Only the fixture executable can append test code.
    if (const auto* path = std::getenv("COWORKERD_TEST_DATABASE_ALARM_FIXTURE")) {
      module += '\n';
      module += readFile(path);
    }
#endif
    return module;
  }();
  return source;
}

std::optional<uint64_t> alarmWallOverrideForTest(uint64_t maximum) {
#ifdef COWORKERD_PLATFORM_FIXTURE
  if (const auto* setting = std::getenv("COWORKERD_TEST_ALARM_WALL_MS")) {
    auto limit = kj::StringPtr(setting).parseAs<uint64_t>();
    KJ_REQUIRE(limit > 0 && limit <= maximum, "invalid test alarm wall time");
    return limit;
  }
#else
  (void)maximum;
#endif
  return std::nullopt;
}

std::optional<uint32_t> alarmRetryStartForTest() {
#ifdef COWORKERD_PLATFORM_FIXTURE
  if (const auto* setting = std::getenv("COWORKERD_TEST_ALARM_RETRY_START_MS")) {
    auto start = kj::StringPtr(setting).parseAs<uint32_t>();
    KJ_REQUIRE(start >= 8 && start <= 2000, "invalid test alarm retry interval");
    return start;
  }
#endif
  return std::nullopt;
}

std::string daemonMemorySamplePathForTest() {
#ifdef COWORKERD_PLATFORM_FIXTURE
  if (const auto* file = std::getenv("COWORKERD_TEST_DAEMON_MEMORY_SAMPLE")) return file;
#endif
  return {};
}

bool pauseControlForTest() {
#ifdef COWORKERD_PLATFORM_FIXTURE
  const auto* directory = std::getenv("COWORKERD_TEST_CONTROL_GATE");
  if (directory == nullptr) return false;
  const std::filesystem::path gate(directory);
  auto mark = [&](const char* state) {
    std::ofstream output(gate / "state", std::ios::trunc);
    output << state << '\n'; output.close();
    KJ_REQUIRE(output.good(), "cannot write control gate state");
  };
  KJ_REQUIRE(!std::filesystem::exists(gate / "release"), "control gate release must be reset");
  mark("paused");
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
  while (!std::filesystem::exists(gate / "release")) {
    if (std::chrono::steady_clock::now() >= deadline) {
      mark("expired");
      KJ_FAIL_REQUIRE("control gate was not released within15seconds");
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  mark("resumed");
  return true;
#else
  return false;
#endif
}

PlatformDefinitions loadPlatformDefinitions() {
  PlatformDefinitions result;
#ifdef COWORKERD_PLATFORM_FIXTURE
  if (const auto* worker = std::getenv("COWORKERD_TEST_FAIL_CHILD_OPEN")) {
    KJ_REQUIRE(workerFullName(worker), "invalid target for the child-open fixture");
    result.failChildOpenForTest = worker;
  }
  if (const auto* worker = std::getenv("COWORKERD_TEST_DISPATCH_GENERATION")) {
    KJ_REQUIRE(workerFullName(worker), "invalid worker for the dispatch-generation fixture");
    result.dispatchGenerationWorkerForTest = worker;
  }
  if (const auto* worker = std::getenv("COWORKERD_TEST_ABANDON_PREPARATION")) {
    KJ_REQUIRE(workerFullName(worker), "invalid worker for the preparation-abandonment fixture");
    result.abandonPreparationWorkerForTest = worker;
  }
  if (const auto* worker = std::getenv("COWORKERD_TEST_ABANDON_TRACKED_PREPARATION")) {
    KJ_REQUIRE(workerFullName(worker), "invalid worker for the tracked-preparation fixture");
    result.abandonTrackedPreparationWorkerForTest = worker;
  }
  if (const auto* worker = std::getenv("COWORKERD_TEST_ABANDON_RELEASED_PREPARATION")) {
    KJ_REQUIRE(workerFullName(worker), "invalid worker for the released-preparation fixture");
    result.abandonReleasedPreparationWorkerForTest = worker;
  }
  const char* fixturePath = std::getenv("COWORKERD_PLATFORM_FIXTURE");
  if (fixturePath == nullptr) return result;
  const std::filesystem::path file(fixturePath);
  const auto fixtureBytes = readFile(file);
  capnp::MallocMessageBuilder message;
  auto config = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(fixtureBytes.data(), fixtureBytes.size()), config);
  const auto release = json::text(config, "release");
  auto classes = json::field(config, "classes");
  KJ_REQUIRE(deploymentSafeName(release) && classes.isArray(), "invalid platform fixture");
  auto source = readFile(file.parent_path() / "platform.js");
  result.fixture.emplace("coworkerd:platform-test", release,
      std::map<std::string, std::string>{{"platform.js", std::move(source)}});
  for (auto entry : classes.getArray()) {
    auto worker = json::text(entry, "worker");
    auto bindingClass = json::text(entry, "bindingClass");
    auto className = json::text(entry, "className");
    KJ_REQUIRE(workerFullName(worker) && environmentName(bindingClass) && environmentName(className),
        "invalid platform fixture class reference");
    KJ_REQUIRE(result.fixtureClasses.emplace(std::pair{std::move(worker), std::move(bindingClass)},
        PlatformClassRef{result.fixture->name, std::move(className)}).second,
        "duplicate platform fixture class reference");
  }
#endif
  return result;
}

}  // namespace coworkerd
