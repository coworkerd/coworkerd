#include "bucket-writer.h"
#include "bucket-test-support.h"
#include "state/activation-trial.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

struct Session {
  Objects o{MemberFeatures::CONTROL_PLANE};
  BucketWriter<Objects> api{o, o.marker, o.local,
      {"*", {}, 60000, ManifestLimits{}.encodedBytes, [this] { return o.writerAllowed; },
          [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  const CodeObject script = module("a", "export default {}");
  const CodeObject contents = package("a", {{{"entry", "esm", script.key.hash, script.bytes.size()}}});
  CodeObject root;
  unsigned plans = 0, trials = 0;

  explicit Session(kj::WaitScope& wait) {
    o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
    api.check().wait(wait);
    TenantRegistrationRequest request;
    request.identity.id = "a";
    std::get<PublishedTenant>(api.create(request).wait(wait));
    VersionDefinition source;
    source.versionId = "v";
    source.compatibilityDate = "2025-01-01";
    source.mainModule = "entry";
    source.contentHash = contents.key.hash;
    root = definition("a", "site", source);
  }

  Revision plan(const Manifest& base) {
    ++plans;
    Revision edit{base};
    auto& w = edit.manifest.workers["site"];
    w.versions["v"] = {root.key.hash, base.revision + 1};
    w.active = ManifestPointer{"v", root.key.hash, WorkerLimits{uint32_t(20 + base.revision)}};
    w.routes = {{"*", "/a/"}};
    edit.content = {script, contents, root};
    return edit;
  }

  void inspect(const Manifest& base, const Manifest& edit) {
    ++trials;
    check(o.revision(base.revision) == base && edit.revision == base.revision &&
        edit.workers.at("site").active->limits.cpuMs == 20 + base.revision, "trial used old base or limits");
    check(o.data.at(key(script.key)) == script.bytes && o.data.at(key(contents.key)) == contents.bytes &&
        o.data.at(key(root.key)) == root.bytes, "trial preceded upload");
    auto pin = VersionPin{"a/site", "v", contents.key.hash, root.key.hash};
    auto encoded = ActivationTrial::encode(pin, 5000, edit, {});
    auto trial = ActivationTrial::decode(encoded, ManifestLimits{}.encodedBytes);
    check(trial.target == pin && trial.edit == edit && trial.routed, "different trial view");
  }
};

void conflict(kj::WaitScope& wait) {
  for (bool afterTrial: {true, false}) {
    Session s(wait);
    auto& o = s.o;
    auto winner = o.revision(1);
    winner.revision = 2;
    winner.note = "winner";
    winner.defaultLimits.cpuMs = 9;
    winner.writer = writer;
    if (!afterTrial) {
      o.beforeCreate = [&](auto name) {
        if (name == key(ManifestKey{"a", 2})) o.seed(winner);
      };
    }
    auto published = s.api.activate("a", "site", true, [&](auto& base) { return s.plan(base); },
        [&](auto& base, auto& edit) {
      s.inspect(base, edit);
      if (afterTrial && s.trials == 1) o.seed(winner);
      return kj::READY_NOW;
    }).wait(wait);
    check(s.plans == 2 && s.trials == 2 && published.change && published.manifest == o.revision(3) &&
        published.manifest.note == "winner" && published.manifest.defaultLimits.cpuMs == 9 &&
        published.manifest.workers.at("site").active->limits.cpuMs == 22, "committed a stale trial");
    auto entry = decodeChange(o.data.at(key(*published.change)));
    check(entry && entry->revisions == Cursor{{"a", 3}} && !o.count("list " + tenantIdsPrefix()),
        "lost scoped activation receipt");
  }
}

void failures(kj::WaitScope& wait) {
  for (std::string fault: {"disabled", "foreign", "corrupt", "missing", "refused", "fence",
      "changed", "withdrawn", "contended", "before-trial"}) {
    Session s(wait);
    auto& o = s.o;
    if (fault == "before-trial") o.afterPut = [&](auto name) {
      if (name == key(s.root.key)) o.writerAllowed = false;
    };
    auto result = s.api.activate("a", "site", fault != "disabled", [&](const Manifest& base) {
      auto edit = s.plan(base);
      if (fault == "foreign") edit.content.push_back(module("b", "elsewhere"));
      if (fault == "corrupt") edit.content.back().bytes += "x";
      if (fault == "missing") edit.manifest.workers.at("site").active.reset();
      return edit;
    }, [&](auto& base, auto& edit) -> kj::Promise<void> {
      s.inspect(base, edit);
      if (fault == "refused") KJ_FAIL_REQUIRE("trial failed");
      if (fault == "fence") o.writerAllowed = false;
      if (fault == "changed") o.data[key(Marker::BUCKET)] = encodeBucket(newBucket(integration::FORMAT));
      if (fault == "withdrawn") o.data.erase(key(s.script.key));
      if (fault == "contended") {
        check(s.trials <= 9, "exceeded deployment retry limit");
        auto newer = base;
        ++newer.revision;
        newer.writer = writer;
        o.seed(newer);
      }
      co_return;
    });
    if (fault == "withdrawn") {
      // A file that is lost during the trial is sent again before the commit.
      result.wait(wait);
      check(o.data.contains(key(s.script.key)) && o.data.contains(key(ManifestKey{"a", 2})), "committed a lost file");
      continue;
    }
    auto error = failed(wait, kj::mv(result));
    if (fault == "contended") {
      check(isWriteConflict(error) && s.trials == 9 && o.revision(10).workers.empty(), "ignored repeated winners");
    } else {
      check(!o.data.contains(key(ManifestKey{"a", 2})), "refused activation flipped a pointer");
      if (fault == "disabled" || fault == "foreign" || fault == "corrupt" || fault == "missing")
        check(!s.trials && !o.data.contains(key(s.script.key)), "uploaded before proposal checks");
      else if (fault == "before-trial") check(!s.trials, "trial after loss of admission");
      else check(s.trials == 1, "expected a trial");
    }
  }
}

void rejectedManifest(kj::WaitScope& wait) {
  Session s(wait);
  auto before = s.o.data;
  s.o.events.clear();
  auto error = failed(wait, s.api.publish("a", [&](const Manifest& base) -> std::optional<Revision> {
    auto draft = s.plan(base);
    KJ_FAIL_REQUIRE("reject candidate manifest", draft.manifest.tenantId.c_str());
  }));
  check(std::string_view(error.getDescription().cStr()).find("reject candidate manifest") != std::string_view::npos,
      "expected rejection by the edit");
  check(s.o.data == before && !s.o.count("write " + key(ManifestKey{"a", 2})),
      "rejected candidate reached storage");
}

void manifestWriteOutcomes(kj::WaitScope& wait) {
  Session s(wait);
  auto& o = s.o;
  const auto proposal = s.plan(o.revision(1));
  auto submit = [&] {
    return s.api.activate("a", "site", true, [&](const Manifest& base) {
      Revision edit{base};
      edit.manifest.workers = proposal.manifest.workers;
      edit.content = proposal.content;
      return edit;
    }, [&](const Manifest& base, const Manifest& edit) {
      ++s.trials;
      check(base == o.revision(base.revision) && edit.workers == proposal.manifest.workers,
          "trial did not see the requested version");
      return kj::READY_NOW;
    });
  };
  o.failPublication = 2;
  auto error = failed(wait, submit());
  auto attempt = tenantWriteAttempt(error);
  check(attempt && attempt->revision == 2 && s.trials == 1 && !o.data.contains(key(ManifestKey{"a", 3})),
      "retried ambiguous publication");
  o.failPublication = 0;
  auto saved = o.revision(2);
  auto retried = submit().wait(wait);
  check(retried.change && retried.manifest == saved && saved.workers == proposal.manifest.workers &&
      o.count("write " + key(ManifestKey{"a", 2})) == 1 && !o.data.contains(key(ManifestKey{"a", 3})),
      "resubmission must announce the saved version without creating another revision");
  auto entry = decodeChange(o.data.at(key(*retried.change)));
  check(entry && entry->revisions == Cursor{{"a", 2}}, "receipt did not identify the saved revision");
}
}  // namespace

int main(int argc, char** argv) try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  if (argc == 1) {
    conflict(wait);
    failures(wait);
  } else if (argc == 2 && std::string_view(argv[1]) == "rejected-manifest") {
    rejectedManifest(wait);
  } else if (argc == 2 && std::string_view(argv[1]) == "manifest-write-outcomes") {
    manifestWriteOutcomes(wait);
  } else {
    return 2;
  }
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
