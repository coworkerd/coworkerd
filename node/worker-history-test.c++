#include "worker-history.h"
#include "async-log.h"
#include "json.h"

#include <capnp/message.h>
#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <vector>
#include <sys/stat.h>
#include <unistd.h>

namespace {
using namespace coworkerd;
namespace fs = std::filesystem;

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

struct Directory {
  std::string root = (fs::temp_directory_path() / "worker-history-XXXXXX").string();
  Directory() { check(mkdtemp(root.data()), "mkdtemp"); }
  ~Directory() { std::error_code ignored; fs::remove_all(root, ignored); }
  std::string path() const { return root + "/output.history"; }
  std::vector<fs::path> segments() const {
    std::vector<fs::path> files;
    for (const auto& entry : fs::directory_iterator(path())) if (entry.path().extension() == ".log") files.push_back(entry);
    std::sort(files.begin(), files.end(), [](const auto& a, const auto& b) {
      return std::stoull(a.stem()) < std::stoull(b.stem());
    });
    return files;
  }
};

struct Reply {
  capnp::MallocMessageBuilder message;
  json::Json::Builder root = message.initRoot<json::Json>();
  explicit Reply(const std::string& text) {
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.data(), text.size()), root);
    check(json::field(root, "error").isNull(), "query error");
  }
  uint64_t number(const char* name) const { return json::field(root, name).getNumber(); }
  std::string epoch() const { return json::text(root, "epoch"); }
  auto lines() const { return json::field(root, "lines").getArray(); }
  std::vector<std::string> messages() const {
    std::vector<std::string> out;
    for (auto line : lines()) if (json::field(line, "message").isString()) out.push_back(json::text(line, "message"));
    return out;
  }
};

void add(TenantLogs& history, std::string_view worker, std::string_view text, uint64_t now = 1000) {
  history.add("p0", {worker, "v1", "log", text}, now);
}

void recovery() {
  Directory dir;
  WorkerLogSettings settings;
  settings.maxLineBytes = 65536;
  const std::string large(64000, 'z');
  std::string epoch, usage;
  {
    WorkerLogCounters counts;
    TenantLogs history(counts, settings, dir.path());
    add(history, "a/x", "first");
    add(history, "a/y", "sibling");
    add(history, "b/x", "different");
    add(history, "a/x", large);
    add(history, "b/x", large);
    add(history, "a/x", "incomplete");
    epoch = Reply(history.query("a/x - 0 3", 1000)).epoch();
    usage = Reply(history.query("!usage", 1000)).epoch();
  }
  const auto files = dir.segments();
  check(files.size() == 2, "expected two segments");
  for (const auto& item : fs::directory_iterator(dir.path()))
    check((fs::status(item).permissions() & fs::perms::all) == (fs::perms::owner_read | fs::perms::owner_write),
        "file mode");
  check((fs::status(dir.path()).permissions() & fs::perms::all) == fs::perms::owner_all, "directory mode");
  fs::resize_file(files.back(), fs::file_size(files.back()) - 1);
  {
    WorkerLogCounters counts;
    TenantLogs history(counts, settings, dir.path());
    Reply rows(history.query("a/x - 0 4", 1000));
    check(rows.epoch() == epoch && rows.messages() == std::vector<std::string>{"first", large}, "recovery and filter");
    check(rows.number("keptLines") == 0 && rows.number("evictedLines") == 0 && rows.number("next") == 4, "recovered counters");
    Reply report(history.query("!usage", 1000));
    auto tenant = json::field(json::field(report.root, "tenants"), "a");
    check(usage != report.epoch() && json::field(tenant, "keptLines").getNumber() == 0, "recovered usage");
    add(history, "a/x", "after");
    check(Reply(history.query("a/x 4 0 2", 1000)).messages() == std::vector<std::string>{"after"}, "follow restart");
  }
  // A damaged second payload retires its whole remaining segment, but
  // the earlier line and the next file must survive.
  std::ifstream stream(files.front(), std::ios::binary);
  std::string bytes{std::istreambuf_iterator<char>(stream), {}};
  const auto at = bytes.find("sibling");
  check(at != std::string::npos, "durable message");
  std::fstream(files.front(), std::ios::in | std::ios::out | std::ios::binary).seekp(at).put('S');
  {
    WorkerLogCounters counts;
    TenantLogs history(counts, settings, dir.path());
    Reply a(history.query("a/x - 0 4", 1000)), b(history.query("b/x - 0 4", 1000));
    check(a.messages() == std::vector<std::string>{"first", "after"} &&
        b.messages() == std::vector<std::string>{large}, "damage boundary");
    check(a.number("evictedLines") == 2 && b.number("evictedLines") == 1 && counts.tenantEvictedLines == 3,
        "damaged segment accounting");
  }
  for (const auto& item : fs::directory_iterator(dir.path()))
    if (item.path().filename().string().starts_with("v1-")) fs::rename(item, dir.path() + "/v2-future");
  WorkerLogCounters counts;
  TenantLogs history(counts, settings, dir.path());
  Reply empty(history.query("a/x - 0 4", 1000));
  check(empty.lines().size() == 0 && empty.epoch() != epoch && dir.segments().empty(), "unknown version");
}

int failure = 0;
bool partial = false;
ssize_t writeRecord(int fd, const void* bytes, size_t size) {
  if (partial) { partial = false; return write(fd, bytes, std::min<size_t>(size, 11)); }
  if (failure) { errno = failure; failure = 0; return -1; }
  return write(fd, bytes, size);
}

void pressure() {
  Directory dir;
  WorkerLogCounters counts;
  {
    TenantLogs history(counts, {}, dir.path(), writeRecord);
    add(history, "a/x", "old");
    add(history, "b/x", "middle");
    partial = true;
    failure = ENOSPC;
    add(history, "a/y", "new");
    Reply a(history.query("a/y - 0 3", 1000)), b(history.query("b/x - 0 3", 1000));
    check(a.number("evictedLines") == 1 && b.number("evictedLines") == 0 &&
        a.messages() == std::vector<std::string>{"new"} && b.messages() == std::vector<std::string>{"middle"},
        "oldest first on full disk");
    partial = true;
    failure = EIO;
    add(history, "b/x", "failed");
    add(history, "b/x", "later");
    check(counts.tenantEvictedLines == 2 && counts.tenantDroppedLines == 0 &&
        Reply(history.query("b/x - 0 4", 1000)).number("evictedLines") == 1, "write failure accounting");
  }
  TenantLogs reopened(counts, {}, dir.path());
  check(Reply(reopened.query("b/x - 0 4", 1000)).messages() == std::vector<std::string>{"middle", "later"},
      "short write rollback");
  check(Reply(reopened.query("a/x - 0 4", 1000)).lines().size() == 0, "no resurrection");
}
}  // namespace

int main() {
  recovery();
  pressure();
}
