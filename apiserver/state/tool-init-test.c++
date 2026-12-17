#include "tool-init.h"
#include "bucket-test-support.h"

#include <unistd.h>
#include <cstdlib>
#include <fstream>
#include <sstream>

template class coworkerd::control::ToolInit<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using namespace coworkerd::state;
using Path = std::filesystem::path;
const auto marker = key(Marker::BUCKET);
const auto first = key(ManifestKey{DEFAULT_TENANT, 1});
const auto reservation = key(TenantIdKey{DEFAULT_TENANT, false});

std::string contents(const Path& path) {
  std::ifstream file(path);
  return {std::istreambuf_iterator<char>(file), {}};
}

void run(Objects& o, SetupProposal& proposal, kj::WaitScope& wait) {
  ToolInit init(o, proposal);
  init.run(3600000).wait(wait);
}

void interrupted(const Path& path, kj::WaitScope& wait) {
  Objects o(MemberFeatures::TOOL);
  std::ostringstream recovery;
  Bucket original;
  {
    SetupProposal fresh(path, recovery);
    original = fresh.bucket();
    check(!fresh.dispatched() && contents(path) == encodeBucket(original) + "\npending\n", "missing proposal");
    check(kj::runCatchingExceptions([&] { SetupProposal rival(path, recovery); }) != kj::none, "concurrent file use");
    o.listing = [](auto, auto, auto) -> std::optional<ObjectListingPage> { failStorage("before dispatch"); };
    ToolInit init(o, fresh);
    failed(wait, init.run(3600000));
    check(!fresh.dispatched() && o.data.empty(), "failed preflight recorded a dispatch");
  }
  o.listing = {};
  {
    SetupProposal retry(path, recovery);
    check(!retry.dispatched() && retry.bucket() == original, "lost proposal on retry");
    o.beforeCreate = [&](auto name) {
      check(name == marker && contents(path) == encodeBucket(original) + "\n", "dispatch preceded durable intent");
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("delayed create"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    };
    ToolInit init(o, retry);
    auto error = failed(wait, init.run(3600000));
    check(isWriteOutcomeUnknown(error) && retry.dispatched() && o.data.empty(), "lost reservation");
    check(kj::runCatchingExceptions([&] { retry.beforeDispatch(); }) != kj::none, "permitted a second dispatch");
    failed(wait, init.run(3600000));
  }
  o.beforeCreate = {};
  {
    SetupProposal verify(path, recovery);
    ToolInit init(o, verify);
    failed(wait, init.run(3600000));
    check(o.count("write " + marker) == 1 && o.data.empty(), "absence authorized another PUT");
  }
  o.data[marker] = encodeBucket(original);
  {
    SetupProposal verify(path, recovery);
    run(o, verify, wait);
    check(o.data.contains(first) && o.data.contains(reservation) && o.count("write " + marker) == 1,
        "late marker did not unlock the system tenant");
  }
  auto before = o.data;
  {
    SetupProposal restart(path, recovery);
    o.beforeCreate = [](auto) { failStorage("write on restart"); };
    run(o, restart, wait);
    check(o.data == before && recovery.str().empty(), "restart wrote a second setup");
  }
  for (int fault: {0, 1, 2, 3}) {
    o.data = before;
    if (fault == 0) o.data[marker] = encodeBucket(newBucket(integration::FORMAT));
    if (fault == 1) o.data[marker] = encodeBucket({0x70000001, original.clusterId});
    if (fault == 2) o.data[key(Marker::LEGACY_ROOT)] = "obsolete";
    if (fault == 3) o.data[key(FeatureKey{"extra"})] =
        encodeFeature({"extra", Feature::MAY_IGNORE, integration::FORMAT});
    auto previous = o.data;
    SetupProposal retry(path, recovery);
    ToolInit init(o, retry);
    failed(wait, init.run(3600000));
    check(o.data == previous && o.count("write " + marker) == 1, "accepted a different bucket");
  }
}

void firstUse(const Path& path, kj::WaitScope& wait) {
  std::ostringstream recovery;
  Objects o(MemberFeatures::TOOL);
  SetupProposal fresh({}, recovery);
  auto proposed = fresh.bucket();
  o.afterCreate = [&](auto name) {
    if (name != marker) return;
    check(recovery.str() == encodeBucket(proposed) + "\n", "missing recovery line at dispatch");
    auto lost = storageFailure(kj::Exception::Type::FAILED, kj::str("marker reply lost"));
    markWriteOutcomeUnknown(lost);
    kj::throwFatalException(kj::mv(lost));
  };
  run(o, fresh, wait);
  check(o.data.at(marker) == encodeBucket(proposed) && o.data.contains(first) &&
      !o.data.contains(key(Marker::LEGACY_ROOT)) && !o.data.contains(key(Marker::LEGACY_CLUSTER)),
      "unexpected format objects");
  std::ofstream(path) << recovery.str();
  SetupProposal copied(path, recovery);
  check(copied.dispatched() && copied.bucket() == proposed, "printed proposal allowed a new attempt");
  run(o, copied, wait);
  SetupProposal rival({}, recovery);
  ToolInit init(o, rival);
  failed(wait, init.run(3600000));
  check(o.count("write " + marker) == 1, "competing initializer adopted the cluster");
}

void refuse(const Path& path, kj::WaitScope& wait) {
  std::ostringstream recovery;
  for (int fault: {0, 1, 2, 3}) {
    Objects o(MemberFeatures::TOOL);
    if (fault == 0) o.data["cluster/other"] = "foreign";
    if (fault == 1) o.data["do/other"] = "foreign";
    if (fault >= 2) {
      o.listing = [&](auto prefix, auto, auto token) -> std::optional<ObjectListingPage> {
        if (prefix != "do/") return {};
        check(o.count("list do/") <= 3, "continued after repeated token");
        if (token == "B" && fault == 2) return ObjectListingPage{{ListedObject{"do/late"}}};
        return ObjectListingPage{{}, {}, token == "A" ? "B" : "A"};
      };
    }
    SetupProposal pending({}, recovery);
    ToolInit init(o, pending);
    failed(wait, init.run(3600000));
    check(!pending.dispatched() && !o.data.contains(marker), "initialized a nonempty or unverified bucket");
  }
  auto bytes = encodeBucket(newBucket(integration::FORMAT));
  for (auto bad: {std::string(), bytes, bytes + "\npending", bytes + "\nunknown\n",
      encodeBucket(newBucket(0x70000001)) + "\n", encodeBucket(newBucket(integration::FORMAT + 1)) + "\n"}) {
    std::ofstream(path) << bad;
    check(kj::runCatchingExceptions([&] { SetupProposal invalid(path, recovery); }) != kj::none &&
        contents(path) == bad, "replaced a malformed setup file");
  }
  auto link = path.string() + ".link";
  std::ofstream(path) << bytes << '\n';
  std::filesystem::create_symlink(path, link);
  check(kj::runCatchingExceptions([&] { SetupProposal invalid(link, recovery); }) != kj::none,
      "followed a setup symlink");
  std::ostringstream broken;
  broken.setstate(std::ios::badbit);
  check(kj::runCatchingExceptions([&] { SetupProposal invalid({}, broken); }) != kj::none,
      "accepted failed proposal output");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  auto name = (std::filesystem::temp_directory_path() / "tool-init-XXXXXX").string();
  check(::mkdtemp(name.data()) != nullptr, "missing setup test directory");
  KJ_DEFER(std::filesystem::remove_all(name));
  interrupted(Path(name) / "proposal", wait);
  firstUse(Path(name) / "copy", wait);
  refuse(Path(name) / "invalid", wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
