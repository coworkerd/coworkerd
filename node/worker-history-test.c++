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
#include <sys/resource.h>
#include <sys/file.h>
#include <csignal>
#include <fcntl.h>
#ifdef __APPLE__
#include <libproc.h>
#endif
#include <kj/io.h>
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
  {
    WorkerLogCounters fresh;
    TenantLogs history(fresh, settings, dir.path());
    check(fresh.tenantEvictedLines == 0 && fresh.tenantEntries == 3, "damage charged twice");
  }
  std::ofstream(dir.path() + "/future-data") << "unknown contents";
  for (const auto& item : fs::directory_iterator(dir.path()))
    if (item.path().filename().string().starts_with("v1-")) fs::rename(item, dir.path() + "/v2-future");
  WorkerLogCounters counts;
  {
    TenantLogs history(counts, settings, dir.path());
    Reply empty(history.query("a/x - 0 4", 1000));
    check(empty.lines().size() == 0 && empty.epoch() != epoch && dir.segments().empty() &&
        !fs::exists(dir.path() + "/v2-future") && !fs::exists(dir.path() + "/future-data"), "unknown version");
    epoch = empty.epoch();
  }
  TenantLogs fresh(counts, settings, dir.path());
  check(Reply(fresh.query("a/x - 0 4", 1000)).epoch() == epoch, "replacement epoch");
}

// An already following API server ignores the first batch of a changed
// epoch. Observe an empty volume, then write before the next poll.
void emptyRestart() {
  Directory dir;
  WorkerLogCounters counts;
  std::string epoch;
  {
    TenantLogs empty(counts, {}, dir.path());
    epoch = Reply(empty.query("a/x - 0 1", 1000)).epoch();
  }
  {
    TenantLogs first(counts, {}, dir.path());
    add(first, "a/x", "present", 2000);
    Reply page(first.query("a/x 0 0 1", 2000));
    check(page.epoch() == epoch && page.messages() == std::vector<std::string>{"present"}, "empty restart");
  }
  TenantLogs later(counts, {}, dir.path());
  add(later, "a/y", "clock correction", 1000);
  for (auto query : {"a/x - 1500 10", "a/x 0 1500 10"})
    check(Reply(later.query(query, 1000)).messages() == std::vector<std::string>{"present"}, "clock correction");
}

void failedScan() {
  Directory dir;
  WorkerLogCounters counts;
  {
    TenantLogs history(counts, {}, dir.path());
    add(history, "a/x", std::string(4096, 'x'));
    add(history, "b/y", "survivor");
  }
  {
    auto failSecond = [](int fd, void* data, size_t bytes, off_t offset) -> ssize_t {
      if (offset > 4096) { errno = EIO; return -1; }
      return pread(fd, data, bytes, offset);
    };
    TenantLogs broken(counts, {}, dir.path(), nullptr, failSecond);
    check(broken.query("b/y - 0 1", 1000).find("history unavailable") != std::string::npos &&
        broken.query("!quota a 100 4096", 1000).find("history unavailable") != std::string::npos &&
        counts.tenantEntries == 0, "partial index published");
  }
  TenantLogs reopened(counts, {}, dir.path());
  check(Reply(reopened.query("b/y - 0 1", 1000)).messages() == std::vector<std::string>{"survivor"} &&
      counts.tenantEntries == 2, "unread suffix lost");
}

void damagedOwner() {
  Directory dir;
  WorkerLogCounters counts;
  WorkerLogSettings settings;
  settings.maxLineBytes = 65536;
  {
    TenantLogs history(counts, settings, dir.path());
    add(history, "a/x", "first");
    add(history, "c/y", "next");
    add(history, "b/x", std::string(65536, 'z'));
  }
  auto file = dir.segments().front();
  std::ifstream in(file, std::ios::binary);
  std::string bytes{std::istreambuf_iterator<char>(in), {}};
  const auto pos = bytes.find("a{\"seq\":");
  check(pos != std::string::npos, "owner label");
  std::fstream(file, std::ios::in | std::ios::out | std::ios::binary).seekp(pos).put('c');
  TenantLogs recovered(counts, settings, dir.path());
  check(Reply(recovered.query("a/x - 0 2", 1000)).number("evictedLines") == 1 &&
      Reply(recovered.query("c/y - 0 2", 1000)).number("evictedLines") == 1 &&
      Reply(recovered.query("b/x - 0 2", 1000)).lines().size() == 1, "damaged owner attribution");
}

int failure = 0;
bool partial = false, unavailable = false;
ssize_t writeRecord(int fd, const void* bytes, size_t size) {
  if (partial) { partial = false; return write(fd, bytes, std::min<size_t>(size, 11)); }
  if (unavailable) { errno = ENOSPC; return -1; }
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

// A reference history has no segments or offsets. Exercise every order
// of two synchronous appends, rollover, a flush observation,
// a query with delayed consumption and process restart. Writes are
// synchronous on the drainer thread, so every returned append is flushed.
void orders() {
  std::array<int, 6> steps{0, 1, 2, 3, 4, 5};
  size_t tried = 0;
  const std::string large(65536, 'z');
  do {
    Directory dir;
    WorkerLogCounters counts;
    WorkerLogSettings settings;
    settings.maxLineBytes = 65536;
    auto open = [&] { return std::make_unique<TenantLogs>(counts, settings, dir.path()); };
    auto history = open();
    const auto epoch = Reply(history->query("a/x - 0 1", 1000)).epoch();
    struct Row { std::string worker, message; uint64_t seq, time; };
    std::vector<Row> model;
    uint64_t seq = 0, now = 1000;
    auto append = [&](std::string worker, std::string message) {
      add(*history, worker, message, ++now);
      model.push_back({worker, message, ++seq, now});
    };
    auto compare = [&](const std::vector<Row>& rows, const std::string& worker, uint64_t after,
                       uint64_t since, size_t limit, const std::string& response) {
      Reply reply(response);
      std::vector<Row> selected;
      uint64_t oldest = 0, last = 0;
      for (const auto& row : rows) {
        if (row.worker[0] != worker[0]) continue;
        if (!oldest) oldest = row.seq;
        last = row.seq;
        if (row.worker == worker && row.time >= since && (after == UINT64_MAX || row.seq > after))
          selected.push_back(row);
      }
      const bool more = after != UINT64_MAX && selected.size() > limit;
      if (selected.size() > limit) {
        if (after == UINT64_MAX) selected.erase(selected.begin(), selected.end() - limit);
        else selected.resize(limit);
      }
      const auto next = after == UINT64_MAX ? last : selected.empty() ? after : selected.back().seq;
      check(reply.epoch() == epoch && reply.number("next") == next &&
          reply.number("oldestSeq") == oldest && json::boolean(reply.root, "more") == more, "cursor reference");
      check(reply.lines().size() == selected.size(), "reference length");
      size_t i = 0;
      for (auto line : reply.lines()) {
        const auto& want = selected[i++];
        check(json::text(line, "message") == want.message && json::text(line, "workerId") == worker &&
            json::field(line, "seq").getNumber() == want.seq &&
            json::field(line, "atUnixMs").getNumber() == want.time, "reference line");
      }
    };
    append("a/x", "original");
    append("a/y", "second");
    append("b/x", "neighbor");
    std::vector<Row> snapshot;
    std::string pending;
    for (auto step : steps) {
      switch (step) {
        case 0: append("a/x", "another"); break;
        case 1: append("a/y", "sibling"); break;
        case 2:
          append("b/x", large);
          check(dir.segments().size() >= 2, "rollover");
          break;
        case 3: {
          // Observe the most recent write from a distinct descriptor.
          std::ifstream in(dir.segments().back(), std::ios::binary);
          std::string file{std::istreambuf_iterator<char>(in), {}};
          check(file.find(model.back().message) != std::string::npos, "flush before reply");
          break;
        }
        case 4:
          snapshot = model;
          pending = history->query("a/x - 0 2", now);
          break;
        case 5:
          history.reset();
          history = open();
          seq = 4096;  // First reservation consumed by the previous drainer.
          break;
      }
    }
    compare(snapshot, "a/x", UINT64_MAX, 0, 2, pending);
    for (const std::string worker : {"a/x", "a/y", "b/x", "z/x"}) {
      compare(model, worker, UINT64_MAX, 1002, 10, history->query(worker + " - 1002 10", now));
      compare(model, worker, UINT64_MAX, 1002, 1, history->query(worker + " - 1002 1", now));
      compare(model, worker, 0, 0, 1, history->query(worker + " 0 0 1", now));
      compare(model, worker, 1, 1002, 3, history->query(worker + " 1 1002 3", now));
    }
    ++tried;
  } while (std::next_permutation(steps.begin(), steps.end()));
  check(tried == 720, "permutation count");
}

void exhausted() {
  Directory dir;
  WorkerLogCounters counts;
  std::string epoch;
  {
    TenantLogs history(counts, {}, dir.path(), writeRecord);
    add(history, "a/x", "before");
    add(history, "b/y", "other");
    epoch = Reply(history.query("a/x - 0 1", 1000)).epoch();
    unavailable = true;
    add(history, "a/x", "unwritten");
    unavailable = false;
    Reply a(history.query("a/x - 0 1", 1000)), b(history.query("b/y - 0 1", 1000));
    check(a.number("evictedLines") == 2 && b.number("evictedLines") == 1 &&
        a.lines().size() == 0 && b.lines().size() == 0 && counts.tenantEvictedLines == 3, "exhausted store");
  }
  TenantLogs again(counts, {}, dir.path(), writeRecord);
  partial = true;
  add(again, "a/x", "space returned");
  Reply page(again.query("a/x 1 0 1", 1000));
  check(page.epoch() == epoch && page.messages() == std::vector<std::string>{"space returned"} &&
      page.number("next") > 2, "empty store rewound cursor");
}

void quotas() {
  Directory dir;
  WorkerLogSettings settings;
  settings.tenantBufferBytes = 4096;
  settings.totalBufferBytes = 8192;
  const std::string payload(3000, 't');
  {
    WorkerLogCounters counts;
    TenantLogs history(counts, settings, dir.path());
    history.query("!quota a 100 8192", 1000);
    add(history, "b/x", "earliest" + payload);
    add(history, "a/x", "prefix" + payload);
    add(history, "a/y", "latest" + payload);
    check(Reply(history.query("b/x - 0 1", 1000)).number("evictedLines") == 1 && counts.tenantEntries == 2,
        "global eviction");
  }
  WorkerLogCounters counts;
  TenantLogs history(counts, settings, dir.path());
  check(counts.tenantEntries == 2, "defer default until quota");
  history.query("!quota a 0 0", 1000);
  check(Reply(history.query("a/x - 0 1", 1000)).messages().empty() &&
      Reply(history.query("a/y - 0 1", 1000)).messages() == std::vector<std::string>{"latest" + payload},
      "tenant shrink");
  for (int i = 0; i < 40; ++i) {
    add(history, i % 2 ? "a/x" : "b/x", payload, 2000 + i);
    uint64_t size = 0;
    for (const auto& file : dir.segments()) size += fs::file_size(file);
    check(size <= settings.totalBufferBytes && counts.tenantEntries == 2, "bounded files and live entries");
  }
  check(counts.tenantEvictedLines == 40, "one count per retirement");
}

void lateConsole() {
  Directory dir;
  WorkerLogCounters counts;
  WorkerLogSettings settings;
  settings.tenantBufferBytes = 4096;
  settings.totalBufferBytes = 16384;
  settings.maxLineBytes = 4096;
  TenantLogs history(counts, settings, dir.path());

  // The tail channel already owns each post when a request is
  // cancelled. Deliver it afterwards, into the same tenant window.
  auto delayed = [&](std::string text) {
    return [&, text = std::move(text)] {
      history.add("p1", {"a/x", "old", "log", text}, 1000);
    };
  };
  const std::string payload(2800, 'x');
  Reply initial(history.query("!quota a 2 8192", 1000));
  auto third = delayed("third" + payload);
  add(history, "a/y", "first");
  add(history, "a/x", "second" + payload);
  Reply raised(history.query("!quota a 5 8192", 1000));
  third();
  auto fourth = delayed("fourth");
  check(Reply(history.query("a/x - 0 10", 1000)).messages() ==
      std::vector<std::string>{"second" + payload, "third" + payload}, "increase missed late line");
  Reply reduced(history.query("!quota a 2 4096", 1000));
  check(history.query("!quota a 7 16385", 1000).contains("invalid quota"), "oversized quota accepted");
  fourth();
  Reply retained(history.query("a/x - 0 10", 1000));
  auto limits = json::field(retained.root, "limits");
  check(json::field(limits, "linesPerSecond").getNumber() == 2 &&
      json::field(limits, "tenantBufferBytes").getNumber() == 4096 &&
      retained.messages() == std::vector<std::string>{"third" + payload} &&
      retained.number("evictedLines") == 2, "decrease or oldest-first eviction lost");
  add(history, "aa/x", "other");
  Reply usage(history.query("!usage", 1000));
  auto tenants = json::field(usage.root, "tenants");
  auto a = json::field(tenants, "a");
  check(json::field(a, "keptLines").getNumber() == 3 && json::field(a, "droppedLines").getNumber() == 1 &&
      json::field(json::field(tenants, "aa"), "keptLines").getNumber() == 1,
      "late quota changed usage attribution");
}

void rate() {
  Directory dir;
  WorkerLogCounters counts;
  WorkerLogSettings settings;
  settings.maxLineBytes = 64;
  const std::string prefix(63, 'a');
  {
    TenantLogs history(counts, settings, dir.path());
    history.query("!quota a 2 0", 1000);
    add(history, "a/x", prefix + "界");
    add(history, "a/y", prefix + "\\n");
    add(history, "a/x", "over");
    add(history, "a/y", "also over");
    add(history, "b/x", "neighbor");
    Reply x(history.query("a/x - 0 10", 2000));
    check(x.number("truncatedLines") == 2 && x.number("droppedLines") == 2 && x.number("keptLines") == 2 &&
        x.number("evictedLines") == 0, "rate counters");
  }
  WorkerLogCounters fresh;
  TenantLogs again(fresh, settings, dir.path());
  for (auto worker : {"a/x", "a/y"}) {
    Reply reply(again.query(std::string(worker) + " - 0 10", 2000));
    check(reply.messages() == std::vector<std::string>{prefix} && reply.lines().size() == 2 &&
        json::boolean(reply.lines()[0], "truncated") &&
        json::field(reply.lines()[1], "dropped").getNumber() == 2, "safe cut and tenant notice");
  }
  check(Reply(again.query("b/x - 0 10", 2000)).lines().size() == 1, "foreign notice");
}

uint64_t rss(pid_t pid) {
#ifdef __APPLE__
  proc_taskinfo info{};
  check(proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &info, sizeof info) == sizeof info, "drainer memory");
  return info.pti_resident_size;
#else
  std::ifstream input("/proc/" + std::to_string(pid) + "/statm");
  uint64_t total, resident;
  check(bool(input >> total >> resident), "drainer memory");
  return resident * sysconf(_SC_PAGESIZE);
#endif
}

#ifdef __APPLE__
size_t openSockets() {
  const int bytes = proc_pidinfo(getpid(), PROC_PIDLISTFDS, 0, nullptr, 0);
  check(bytes > 0, "size descriptor list");
  std::vector<proc_fdinfo> fds(bytes / sizeof(proc_fdinfo) + 1);
  const int used = proc_pidinfo(getpid(), PROC_PIDLISTFDS, 0, fds.data(), fds.size() * sizeof(proc_fdinfo));
  check(used > 0, "read descriptor list");
  fds.resize(used / sizeof(proc_fdinfo));
  return std::count_if(fds.begin(), fds.end(), [](const auto& fd) { return fd.proc_fdtype == PROX_FDTYPE_SOCKET; });
}

void socketHandoff() {
  Directory dir;
  fs::create_directory(dir.path());
  kj::OwnFd lock(open(dir.path().c_str(), O_RDONLY | O_DIRECTORY));
  check(lock.get() >= 0 && flock(lock, LOCK_EX) == 0, "block query startup");
  WorkerdOutput output(dir.root + "/output");
  auto io = kj::setupAsyncIo();
  auto& provider = *io.lowLevelProvider;
  const auto before = openSockets();
  auto query = WorkerdOutput::workerLogs(provider, "a/x", 0, 0, 1).eagerlyEvaluate(nullptr);
  auto& timer = provider.getTimer();
  timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
  check(openSockets() == before + 2, "query endpoint released during handoff");
  auto pid = static_cast<pid_t>(Reply(WorkerdOutput::stateJson()).number("drainerPid"));
  check(pid > 1 && pid != getpid() && kill(pid, SIGKILL) == 0, "interrupt socket handoff");
  // The sender's copy of the endpoint must not keep a dead peer alive.
  bool finished = false;
  try {
    finished = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(query)).wait(io.waitScope).empty();
  } catch (const kj::Exception& e) { finished = e.getType() == kj::Exception::Type::DISCONNECTED; }
  check(finished, "orphaned query socket");
}
#endif

void process() {
  Directory dir;
  WorkerLogSettings settings;
  settings.linesPerSecond = 100000;
  settings.tenantBufferBytes = settings.totalBufferBytes;
  const std::string text(4096, 't');
  std::string batch;
  for (int i = 0; i < 64; ++i) batch += tenantLineText("a/x", "v1", "log", text);
  uint64_t next;
  std::string epoch;
  {
    WorkerdOutput output(dir.root + "/output", settings);
    auto io = kj::setupAsyncIo();
    auto& provider = *io.lowLevelProvider;
    const auto pid = static_cast<pid_t>(Reply(WorkerdOutput::stateJson()).number("drainerPid"));
    check(pid > 1 && pid != getpid(), "separate drainer");
    uint64_t start = 0;
    for (int i = 1; i <= 128; ++i) {
      Reply reply(WorkerdOutput::appendTenantLines(provider, "p0", batch).wait(io.waitScope));
      check(reply.number("accepted") == 64, "batch accepted");
      if (i != 4 && i != 64 && i != 128) continue;
      Reply page(WorkerdOutput::workerLogs(provider, "a/x", UINT64_MAX, 0, 1).wait(io.waitScope));
      const auto resident = rss(pid);
      if (!start) start = resident;
      std::cout << "retained=" << page.number("bufferBytes") << " rss=" << resident << std::endl;
      check(page.number("bufferBytes") >= i * 64 * text.size() && page.number("evictedLines") == 0, "retention");
      check(resident < start + (16 << 20), "drainer retained line bodies");
      next = page.number("next");
      epoch = page.epoch();
      check(page.messages() == std::vector<std::string>{text}, "read selected line");
    }
#ifdef __APPLE__
    // Small requests can finish writing before the drainer receives
    // the descriptor. Exercise that handoff as well as the large batches.
    for (int i = 0; i < 2048; ++i) {
      auto reply = WorkerdOutput::workerLogs(provider, "a/x", next, 0, 1).wait(io.waitScope);
      check(!reply.empty() && Reply(reply).number("next") == next, "short query handoff");
    }
#endif
    check(kill(pid, SIGKILL) == 0, "crash drainer");
  }
  WorkerdOutput output(dir.root + "/output", settings);
  auto io = kj::setupAsyncIo();
  auto& provider = *io.lowLevelProvider;
  Reply page(WorkerdOutput::workerLogs(provider, "a/x", 0, 0, 1).wait(io.waitScope));
  check(page.epoch() == epoch && page.number("oldestSeq") == 1 && page.number("keptLines") == 0 &&
      page.messages() == std::vector<std::string>{text}, "first record after crash");
  Reply last(WorkerdOutput::workerLogs(provider, "a/x", next - 1, 0, 2).wait(io.waitScope));
  check(last.number("next") == next && last.messages() == std::vector<std::string>{text}, "last record after crash");
  WorkerdOutput::appendTenantLines(provider, "p1", tenantLineText("a/x", "v2", "log", "later")).wait(io.waitScope);
  Reply live(WorkerdOutput::workerLogs(provider, "a/x", next, 0, 2).wait(io.waitScope));
  check(live.messages() == std::vector<std::string>{"later"}, "process follow");
  Reply usage(WorkerdOutput::tenantLines(provider).wait(io.waitScope));
  check(json::field(json::field(json::field(usage.root, "tenants"), "a"), "keptLines").getNumber() == 1, "usage delta");
}

// The quota sender has no descriptors. The next append gets them
// back before the retry timer. A later update must follow that append.
void quotaHandoff() {
  Directory dir;
  WorkerLogSettings settings;
  settings.tenantBufferBytes = 8192;
  settings.totalBufferBytes = 16384;
  WorkerdOutput output(dir.root + "/output", settings);
  auto io = kj::setupAsyncIo();
  auto& provider = *io.lowLevelProvider;
  auto& wait = io.waitScope;
  auto update = [&](const char* id, uint64_t lines, uint64_t bytes) {
    return WorkerdOutput::tenantQuota(provider, id, lines, bytes).eagerlyEvaluate(nullptr);
  };
  check(Reply(update("b", 1, 4096).wait(wait)).number("linesPerSecond") == 1, "initial rate");

  rlimit previous;
  check(getrlimit(RLIMIT_NOFILE, &previous) == 0, "read descriptor limit");
  auto limit = previous;
  limit.rlim_cur = std::min<rlim_t>(limit.rlim_cur, 256);
  check(setrlimit(RLIMIT_NOFILE, &limit) == 0, "lower descriptor limit");
  std::vector<kj::OwnFd> occupied;
  for (;;) {
    int extra = open("/dev/null", O_RDONLY);
    if (extra < 0) break;
    occupied.emplace_back(extra);
  }
  check(errno == EMFILE, "sender still has headroom");
  auto old = update("a", 25, 0);
  auto lower = update("a", 1, 4096);
  auto higher = update("b", 12, 8192);
  {
    auto canceled = update("aa", 1, 4096);
    check(!canceled.poll(wait), "unexpected handoff before cancellation");
  }
  auto undersized = update("b", 9, 4095);
  check(undersized.poll(wait) && undersized.wait(wait).contains("invalid quota"), "small quota displaced pending update");
  auto invalid = update("a", 9, 16385);
  check(invalid.poll(wait) && invalid.wait(wait).contains("invalid quota"), "invalid update superseded quota");
  check(!lower.poll(wait) && !higher.poll(wait), "quota bypassed descriptor pressure");
  const auto a = tenantLineText("a/x", "old", "log", "after reduction");
  const auto b = tenantLineText("b/x", "old", "log", "after increase");
  const auto aa = tenantLineText("aa/x", "v1", "log", "unrelated");
  auto pending = WorkerdOutput::appendTenantLines(provider, "p0", a);
  check(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none, "admitted under stale limits");

  occupied.clear();
  check(setrlimit(RLIMIT_NOFILE, &previous) == 0, "restore descriptor limit");
  // No event-loop turn between the release and these handoffs.
  auto send = [&](const std::string& line) {
    return WorkerdOutput::appendTenantLines(provider, "p1", line + line + line + line).eagerlyEvaluate(nullptr);
  };
  auto neighbor = send(aa);
  auto first = send(a);
  auto second = send(b);
  auto nextA = update("a", 9, 16384);
  auto nextB = update("b", 1, 4096);
  for (auto* request: {&neighbor, &first, &second}) {
    check(Reply(request->wait(wait)).number("accepted") == 4, "lost complete post");
  }
  check(Reply(lower.wait(wait)).number("linesPerSecond") == 1 &&
      Reply(higher.wait(wait)).number("linesPerSecond") == 12, "wrong reply to earlier sender");
  check(!json::boolean(Reply(old.wait(wait)).root, "ok"), "superseded quota was sent");
  Reply raised(nextA.wait(wait));
  check(raised.number("linesPerSecond") == 9 && raised.number("bufferBytes") == 16384 &&
      Reply(nextB.wait(wait)).number("linesPerSecond") == 1, "wrong reply to later sender");
  Reply usage(WorkerdOutput::tenantLines(provider).wait(wait));
  auto tenants = json::field(usage.root, "tenants");
  auto reduced = json::field(tenants, "a");
  // A short batch can span a second boundary.
  auto kept = json::field(reduced, "keptLines").getNumber();
  check(kept >= 1 && kept <= 2 && json::field(reduced, "droppedLines").getNumber() == 4 - kept &&
      json::field(json::field(tenants, "b"), "keptLines").getNumber() == 4 &&
      json::field(json::field(tenants, "aa"), "keptLines").getNumber() == 4,
      "append overtook a quota or crossed tenants");
  Reply latest(WorkerdOutput::workerLogs(provider, "b/x", 0, 0, 10).wait(wait));
  check(json::field(json::field(latest.root, "limits"), "linesPerSecond").getNumber() == 1,
      "earlier quota overtook its replacement");
}

// Hold the history lock as a previous drainer finishing its last write.
// Wait for actual descriptor refusals before releasing it. The process
// output sink must make progress while history has made none.
std::string stalledRequests(const Directory& dir) {
  fs::create_directory(dir.path());
  int fd = open(dir.path().c_str(), O_RDONLY | O_DIRECTORY);
  check(fd >= 0 && flock(fd, LOCK_EX) == 0, "hold history");
  WorkerdOutput output(dir.root + "/output");
  auto io = kj::setupAsyncIo();
  auto& provider = *io.lowLevelProvider;
  const auto line = tenantLineText("a/x", "v1", "log", "queued");
  std::vector<kj::Promise<std::string>> pending;
  // The lock prevents dequeue until both senders time out. One complete
  // request fits in the socket. The other has an unseen second line.
  auto& timer = provider.getTimer();
  auto complete = timer.timeoutAfter(2 * kj::SECONDS, WorkerdOutput::appendTenantLines(
      provider, "p0", tenantLineText("a/y", "v1", "log", "before timeout"))).eagerlyEvaluate(nullptr);
  auto large = tenantLineText("b/x", "v1", "log", std::string(1800000, 'z')) +
      tenantLineText("b/x", "v1", "log", "tail");
  auto partial = timer.timeoutAfter(2 * kj::SECONDS,
      WorkerdOutput::appendTenantLines(provider, "p0", large)).eagerlyEvaluate(nullptr);
  auto timedOut = [&](kj::Promise<std::string>& request) {
    try { request.wait(io.waitScope); }
    catch (const kj::Exception& e) { return e.getType() == kj::Exception::Type::OVERLOADED; }
    return false;
  };
  check(timedOut(complete) && timedOut(partial), "both senders timed out before dequeue");
  for (int i = 0; i < 66; ++i) {
    pending.push_back(WorkerdOutput::appendTenantLines(provider, "p0", line).eagerlyEvaluate(nullptr));
    io.provider->getTimer().afterDelay(kj::MILLISECONDS).wait(io.waitScope);
  }
  // The ordinary read must fail promptly. Quota updates still queue.
  auto quota = WorkerdOutput::tenantQuota(provider, "a", 80, 0).eagerlyEvaluate(nullptr);
  bool refused = false;
  try {
    refused = io.provider->getTimer().timeoutAfter(kj::SECONDS,
        WorkerdOutput::workerLogs(provider, "a/x", 0, 0, 1)).wait(io.waitScope).empty();
  } catch (const kj::Exception& e) { refused = e.getType() == kj::Exception::Type::DISCONNECTED; }
  check(refused, "read headroom");
  WorkerdOutput::Pipes pipes;
  check(WorkerdOutput::open(pipes), "open pipes");
  const auto writer = dup(pipes.stdoutWrite);
  WorkerdOutput::attach(pipes, 0, "p0", 0, 1, getpid());
  check(write(writer, "sink\n", 5) == 5, "pipe output");
  close(writer);
  bool drained = false;
  for (int i = 0; i < 200; ++i) {
    Reply state(WorkerdOutput::stateJson());
    if (state.number("writtenLines") == 1 &&
        json::field(json::field(state.root, "workerLogs"), "droppedLines").getNumber() == 4) {
      drained = true;
      break;
    }
    io.provider->getTimer().afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
  }
  // This process is the sender. The drainer already has its own
  // descriptor table and the pending requests above hold their sockets.
  rlimit limit;
  check(getrlimit(RLIMIT_NOFILE, &limit) == 0, "sender descriptor limit");
  limit.rlim_cur = std::min<rlim_t>(limit.rlim_cur, 256);
  check(setrlimit(RLIMIT_NOFILE, &limit) == 0, "limit sender descriptors");
  std::vector<kj::OwnFd> occupied;
  for (;;) {
    int extra = open("/dev/null", O_RDONLY);
    if (extra < 0) break;
    occupied.emplace_back(extra);
  }
  check(errno == EMFILE, "sender still has headroom");
  auto reduction = WorkerdOutput::tenantQuota(provider, "c", 1, 0).eagerlyEvaluate(nullptr);
  auto obsolete = WorkerdOutput::tenantQuota(provider, "d", 1, 0).eagerlyEvaluate(nullptr);
  provider.getTimer().afterDelay(25 * kj::MILLISECONDS).wait(io.waitScope);
  occupied.clear();
  auto replacement = WorkerdOutput::tenantQuota(provider, "d", 7, 0).eagerlyEvaluate(nullptr);
  flock(fd, LOCK_UN);
  close(fd);
  check(drained, "bounded backlog or stalled output sink");
  for (auto& promise : pending) {
    try { promise.wait(io.waitScope); } catch (const kj::Exception&) {}
  }
  check(Reply(quota.wait(io.waitScope)).number("linesPerSecond") == 80, "queued quota");
  check(Reply(reduction.wait(io.waitScope)).number("linesPerSecond") == 1, "pressure lost quota");
  check(Reply(replacement.wait(io.waitScope)).number("linesPerSecond") == 7, "replacement quota");
  obsolete.wait(io.waitScope);
  Reply latest(WorkerdOutput::workerLogs(provider, "d/x", 0, 0, 1).wait(io.waitScope));
  check(json::field(json::field(latest.root, "limits"), "linesPerSecond").getNumber() == 7, "stale quota retry");
  Reply lost(WorkerdOutput::workerLogs(provider, "b/x", 0, 0, 10).wait(io.waitScope));
  Reply state(WorkerdOutput::stateJson());
  check(lost.number("droppedLines") == 2 && lost.number("keptLines") == 0 && lost.number("evictedLines") == 0 &&
      json::field(json::field(state.root, "workerLogs"), "droppedLines").getNumber() == 6, "short append accounting");
  Reply late(WorkerdOutput::workerLogs(provider, "a/y", 0, 0, 100).wait(io.waitScope));
  check(late.messages() == std::vector<std::string>{"before timeout"} &&
      late.number("next") == late.number("oldestSeq") &&
      json::field(json::field(late.root, "limits"), "linesPerSecond").getNumber() == 80,
      "complete append after sender timeout");
  Reply rows(WorkerdOutput::workerLogs(provider, "a/x", 0, 0, 100).wait(io.waitScope));
  check(rows.number("droppedLines") == 4 && rows.number("keptLines") == 63 &&
      rows.lines().size() == 62 && rows.number("evictedLines") == 0, "backlog attribution");
  const auto c = tenantLineText("c/x", "v1", "log", "rate");
  WorkerdOutput::appendTenantLines(provider, "p0", c + c + c).wait(io.waitScope);
  Reply limited(WorkerdOutput::workerLogs(provider, "c/x", 0, 0, 10).wait(io.waitScope));
  // A short batch may straddle a second boundary.
  check(limited.number("droppedLines") >= 1 && limited.number("keptLines") >= 1 &&
      limited.number("keptLines") + limited.number("droppedLines") == 3, "pressure quota not enforced");
  return late.epoch();
}

void slowDisk() {
  Directory dir;
  const auto epoch = stalledRequests(dir);
  // Restart on the same directory. The two timed-out requests occupied
  // two of 64 slots, leaving 62 ordinary appends and four refusals.
  WorkerLogCounters counts;
  TenantLogs restarted(counts, {}, dir.path());
  Reply late(restarted.query("a/y 0 0 100", 1000)), ordinary(restarted.query("a/x 0 0 100", 1000));
  check(late.epoch() == epoch && late.messages() == std::vector<std::string>{"before timeout"} &&
      ordinary.messages() == std::vector<std::string>(62, "queued") &&
      late.number("keptLines") == 0 && late.number("droppedLines") == 0 && late.number("evictedLines") == 0,
      "timed-out history after restart");
  check(Reply(restarted.query("b/x 0 0 100", 1000)).lines().size() == 0, "partial request on restart");
}
}  // namespace

int main(int argc, char** argv) {
  signal(SIGPIPE, SIG_IGN);
  if (argc == 2 && std::string_view(argv[1]) == "slow") {
    quotaHandoff();
    slowDisk();
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "process") {
#ifdef __APPLE__
    socketHandoff();
#endif
    process();
    return 0;
  }
  recovery();
  emptyRestart();
  failedScan();
  damagedOwner();
  pressure();
  exhausted();
  quotas();
  lateConsole();
  rate();
  orders();
}
