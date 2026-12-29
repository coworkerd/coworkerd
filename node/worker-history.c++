#include "worker-history.h"
#include "disk-full.h"

#include <openssl/rand.h>
#include <openssl/sha.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <deque>
#include <filesystem>
#include <map>
#include <sstream>
#include <system_error>
#include <vector>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace coworkerd {
namespace {
namespace fs = std::filesystem;

// All names reaching this point (including process ids) have been checked
// against nameCharacter. Messages stay in their original escaped form.
std::string jsonQuoted(const std::string& name) { return "\"" + name + "\""; }

struct File {
  int fd;
  explicit File(const fs::path& path, int flags): fd(::open(path.c_str(), flags | O_NOFOLLOW | O_CLOEXEC, 0600)) {}
  File(const File&) = delete;
  ~File() {
    const int saved = errno;
    if (fd >= 0) ::close(fd);
    errno = saved;
  }
};

bool readAt(int fd, void* data, size_t size, uint64_t offset, TenantLogs::Read get = ::pread) {
  auto* p = static_cast<char*>(data);
  while (size) {
    const auto n = get(fd, p, size, offset);
    if (n < 0 && errno == EINTR) continue;
    if (n == 0) errno = EIO;
    if (n <= 0) return false;
    size -= n;
    offset += n;
    p += n;
  }
  return true;
}

bool writeAll(int fd, std::string_view bytes, TenantLogs::Write send = ::write) {
  while (!bytes.empty()) {
    const auto n = send(fd, bytes.data(), bytes.size());
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) {
      if (!n) errno = EIO;
      return false;
    }
    bytes.remove_prefix(n);
  }
  return true;
}

bool full() { return diskFull(errno); }

std::string newEpoch() {
  uint64_t epoch;
  if (RAND_bytes(reinterpret_cast<unsigned char*>(&epoch), sizeof epoch) != 1)
    throw std::runtime_error("cannot generate Worker log epoch");
  return std::to_string(epoch);
}

// Local v1. A segment is a sequence of [header][tenant][exact JSON].
// The separate tenant label lets recovery charge a damaged payload even
// when its Worker name was in the damaged part. The state byte is changed
// in place only from live to retired. Three copies keep the next boundary
// available for accounting after a damaged length.
struct Header {
  uint32_t length, inverse, copy;
  uint16_t workerSize;
  uint8_t tenantSize, state;
  std::array<unsigned char, 16> digest;

  auto hash(std::string_view body) const {
    unsigned char value[SHA256_DIGEST_LENGTH];
    SHA256(reinterpret_cast<const unsigned char*>(body.data()), body.size(), value);
    std::array<unsigned char, 16> result;
    std::copy_n(value, result.size(), result.begin());
    return result;
  }
};
static_assert(sizeof(Header) == 32);
constexpr uint32_t OUTPUT_QUERY_MAX_LINES = 10000;
constexpr uint32_t SEGMENT_BYTES = 64 * 1024;
constexpr uint32_t MAX_RECORD = (2u << 20) + 1024;  // Maximum append body plus framing and attribution.
constexpr uint64_t RESERVATION = 4096;

bool consumeNumber(std::string_view& text, std::string_view prefix, uint64_t& value) {
  if (!text.starts_with(prefix)) return false;
  text.remove_prefix(prefix.size());
  auto result = std::from_chars(text.data(), text.data() + text.size(), value);
  if (result.ec != std::errc{}) return false;
  text.remove_prefix(result.ptr - text.data());
  return true;
}
}  // namespace

class TenantLogs::Impl {
public:
  Impl(WorkerLogCounters& shared, const WorkerLogSettings& settings, std::string directory, Write writeRecord, Read scanRead)
      : shared(shared), settings(settings), directory(std::move(directory)),
        writeRecord(writeRecord ? writeRecord : ::write), scanRead(scanRead ? scanRead : ::pread),
        usageEpoch(newEpoch()), epoch(usageEpoch) {
    recover();
    gauges();
  }

  void backlogDrop(const std::string& tenant, uint64_t count) {
    tenants[tenant].droppedLines += count;
    gauges();
  }

  void add(const std::string& processId, const TenantLine& line, uint64_t now) {
    // The volume may have been full even before the first mkdir.
    if (!lock) recover();
    const auto worker = std::string(line.workerId);
    const auto tenant = worker.substr(0, worker.find('/'));
    auto [found, created] = tenants.try_emplace(tenant);
    if (created) shared.tenantWorkers.store(tenants.size(), std::memory_order_relaxed);
    auto& log = found->second;
    closeWindow(found->first, log, now);
    const auto rate = linesPerSecond(tenant);
    if (log.windowLines >= rate) {
      if (!log.windowDropped) log.windowFirstDropUnixMs = now;
      ++log.windowDropped;
      ++log.droppedLines;
      shared.tenantDroppedLines.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    ++log.windowLines;
    const auto keep = tenantLineKeep(line, settings.maxLineBytes);
    const auto cut = keep.bytes;
    std::string json;
    json.reserve(sizeof(Header) + tenant.size() + 256 + line.workerId.size() + line.versionId.size() + cut);
    json += "{\"seq\":" + std::to_string(++sequence) + ",\"atUnixMs\":" + std::to_string(now) + ",\"processId\":" +
        jsonQuoted(processId) + ",\"workerId\":\"";
    json += line.workerId;
    json += "\",\"versionId\":\"";
    json += line.versionId;
    json += "\",\"level\":\"";
    json += line.level;
    json += "\",\"message\":\"";
    json.append(line.message.data(), cut);
    json += '"';
    if (keep.truncated) {
      json += ",\"truncated\":true,\"messageBytes\":" + std::to_string(keep.messageBytes);
      ++log.truncatedLines;
      shared.tenantTruncatedLines.fetch_add(1, std::memory_order_relaxed);
    }
    json += '}';
    ++log.keptLines;
    shared.tenantKeptLines.fetch_add(1, std::memory_order_relaxed);
    push(tenant, log, sequence, now, worker, std::move(json));
  }

  // "<workerId> <after or -> <sinceUnixMs> <limit>": the answer, one JSON object. Two requests of the node itself:
  // "!quota <tenant> <linesPerSecond> <bufferBytes>" (0 0: the defaults again) and "!usage" (each tenant's
  // kept and dropped lines since the drainer started).
  std::string query(std::string_view request, uint64_t now) {
    if (!loaded && !request.starts_with("!quota ")) return "{\"error\":\"history unavailable\"}";
    if (request.starts_with("!")) return command(request);
    std::string worker, cursor, since, limit;
    {
      std::istringstream in{std::string(request)};
      in >> worker >> cursor >> since >> limit;
    }
    uint64_t after = 0, sinceUnixMs = 0, count = 0;
    const bool byCursor = cursor != "-";
    const auto slash = worker.find('/');
    if (worker.empty() || worker.size() > 320 || slash == std::string::npos || slash == 0 || slash + 1 == worker.size() ||
        worker.find('/', slash + 1) != std::string::npos ||
        !std::all_of(worker.begin(), worker.end(), [](char c) { return nameCharacter(c) || c == '/'; }) ||
        (byCursor && !number(cursor, after)) || !number(since, sinceUnixMs) || !number(limit, count) || count == 0) {
      return "{\"error\":\"invalid query\"}";
    }
    const auto tenant = worker.substr(0, slash);
    count = std::min<uint64_t>(count, OUTPUT_QUERY_MAX_LINES);
    std::string out = "{\"epoch\":\"" + epoch + "\",\"workerId\":" + jsonQuoted(worker) + ",\"lines\":[";
    auto found = tenants.find(tenant);
    uint64_t next = byCursor ? after : 0, oldest = 0;
    bool more = false;
    if (found != tenants.end()) {
      auto& log = found->second;
      closeWindow(found->first, log, now);
      const auto& entries = log.entries;
      // This Worker's lines and its tenant's drop entries (they belong to no Worker).
      auto mine = [&](const Entry& e) { return e.worker.empty() || e.worker == worker; };
      std::vector<const Entry*> chosen;
      if (byCursor) {
        auto first = std::upper_bound(entries.begin(), entries.end(), after, [](uint64_t value, const Entry& e) { return value < e.seq; });
        for (auto it = first; it != entries.end(); ++it) {
          if (it->atUnixMs < sinceUnixMs || !mine(*it)) continue;
          if (chosen.size() == count) { more = true; break; }
          chosen.push_back(&*it);
        }
      } else {
        for (auto it = entries.rbegin(); it != entries.rend() && chosen.size() < count; ++it)
          if (it->atUnixMs >= sinceUnixMs && mine(*it)) chosen.push_back(&*it);
        std::reverse(chosen.begin(), chosen.end());
      }
      for (const auto* entry : chosen) {
        if (entry != chosen.front()) out += ',';
        if (!read(*entry, out)) return "{\"error\":\"history unavailable\"}";
      }
      if (!chosen.empty()) next = chosen.back()->seq;
      if (!byCursor && !entries.empty()) next = std::max(next, entries.back().seq);
      if (!entries.empty()) oldest = entries.front().seq;
      out += "],\"tenant\":" + jsonQuoted(tenant) + ",\"keptLines\":" + std::to_string(log.keptLines) + ",\"droppedLines\":" +
          std::to_string(log.droppedLines) + ",\"truncatedLines\":" + std::to_string(log.truncatedLines) + ",\"evictedLines\":" +
          std::to_string(log.evictedLines) + ",\"bufferBytes\":" + std::to_string(log.bytes);
    } else {
      out += "],\"tenant\":" + jsonQuoted(tenant) + ",\"keptLines\":0,\"droppedLines\":0,\"truncatedLines\":0,\"evictedLines\":0,\"bufferBytes\":0";
    }
    out += ",\"next\":" + std::to_string(next) + ",\"oldestSeq\":" + std::to_string(oldest) + ",\"more\":" +
        (more ? "true" : "false") + ",\"limits\":{\"tenantBufferBytes\":" + std::to_string(bufferBytes(tenant)) +
        ",\"totalBufferBytes\":" + std::to_string(settings.totalBufferBytes) + ",\"linesPerSecond\":" +
        std::to_string(linesPerSecond(tenant)) + ",\"maxLineBytes\":" + std::to_string(settings.maxLineBytes) + "}}";
    return out;
  }

private:
  struct Segment { uint64_t size = 0, live = 0; };
  struct Entry {
    uint64_t seq, atUnixMs, segment, offset;
    uint32_t length, charge;
    std::string worker;
  };
  struct Log {
    std::deque<Entry> entries;
    uint64_t bytes = 0;
    uint64_t windowSecond = 0, windowLines = 0, windowDropped = 0, windowFirstDropUnixMs = 0;
    uint64_t keptLines = 0, droppedLines = 0, truncatedLines = 0, evictedLines = 0;
  };
  struct Quota { uint64_t linesPerSecond = 0, bufferBytes = 0; };
  static constexpr uint64_t ENTRY_OVERHEAD = 64;

  static bool number(const std::string& text, uint64_t& out) {
    if (text.empty() || text.size() > 19 || !std::all_of(text.begin(), text.end(), [](char c) { return c >= '0' && c <= '9'; }))
      return false;
    out = std::stoull(text);
    return true;
  }
  uint64_t linesPerSecond(const std::string& tenant) const {
    auto found = quotas.find(tenant);
    return found != quotas.end() && found->second.linesPerSecond ? found->second.linesPerSecond : settings.linesPerSecond;
  }
  uint64_t bufferBytes(const std::string& tenant) const {
    auto found = quotas.find(tenant);
    return found != quotas.end() && found->second.bufferBytes ? found->second.bufferBytes : settings.tenantBufferBytes;
  }
  std::string command(std::string_view request) {
    std::istringstream in{std::string(request.substr(1))};
    std::string verb;
    in >> verb;
    if (verb == "quota") {
      std::string tenant, lines, bytes;
      in >> tenant >> lines >> bytes;
      Quota quota;
      if (tenant.empty() || tenant.size() > 63 || !std::all_of(tenant.begin(), tenant.end(), nameCharacter) ||
          !number(lines, quota.linesPerSecond) || !number(bytes, quota.bufferBytes) ||
          (quota.bufferBytes && (quota.bufferBytes < 4096 || quota.bufferBytes > settings.totalBufferBytes)))
        return "{\"error\":\"invalid quota\"}";
      if (!quota.linesPerSecond && !quota.bufferBytes) quotas.erase(tenant); else quotas[tenant] = quota;
      if (!loaded) return "{\"error\":\"history unavailable\"}";
      if (auto it = tenants.find(tenant); it != tenants.end()) {
        const bool trimmed = trim(it->second, bufferBytes(tenant));
        gauges();
        if (!trimmed) return "{\"error\":\"history unavailable\"}";
      }
      return "{\"ok\":true,\"tenant\":" + jsonQuoted(tenant) + ",\"linesPerSecond\":" + std::to_string(linesPerSecond(tenant)) +
          ",\"bufferBytes\":" + std::to_string(bufferBytes(tenant)) + "}";
    }
    if (verb == "usage") {
      std::string out = "{\"epoch\":\"" + usageEpoch + "\",\"tenants\":{";
      size_t index = 0;
      for (const auto& [tenant, log] : tenants)
        out += std::string(index++ ? "," : "") + jsonQuoted(tenant) + ":{\"keptLines\":" + std::to_string(log.keptLines) +
            ",\"droppedLines\":" + std::to_string(log.droppedLines) + ",\"bufferBytes\":" + std::to_string(log.bytes) + "}";
      return out + "}}";
    }
    return "{\"error\":\"invalid query\"}";
  }

  // A second that is over and dropped lines: their one entry.
  void closeWindow(const std::string& tenant, Log& log, uint64_t now) {
    if (log.windowSecond == now / 1000) return;
    if (log.windowDropped) {
      const auto at = std::min(now, log.windowSecond * 1000 + 999);
      std::string json = "{\"seq\":" + std::to_string(++sequence) + ",\"atUnixMs\":" + std::to_string(at) + ",\"tenant\":\"";
      json += tenant + "\",\"dropped\":" + std::to_string(log.windowDropped) + ",\"reason\":\"rate\",\"linesPerSecond\":" +
          std::to_string(linesPerSecond(tenant)) + ",\"firstDroppedAtUnixMs\":" + std::to_string(log.windowFirstDropUnixMs) +
          ",\"windowStartUnixMs\":" + std::to_string(log.windowSecond * 1000) + '}';
      push(tenant, log, sequence, at, {}, std::move(json));
    }
    log.windowSecond = now / 1000;
    log.windowLines = log.windowDropped = log.windowFirstDropUnixMs = 0;
  }

  fs::path path(uint64_t id) const { return directory / (std::to_string(id) + ".log"); }

  void gauges() {
    shared.tenantWorkers.store(tenants.size(), std::memory_order_relaxed);
    shared.tenantBufferBytes.store(total, std::memory_order_relaxed);
    shared.tenantEntries.store(order.size(), std::memory_order_relaxed);
    shared.tenantOrder.store(order.size(), std::memory_order_relaxed);
  }

  void lost(Log& log) {
    ++log.evictedLines;
    shared.tenantEvictedLines.fetch_add(1, std::memory_order_relaxed);
  }

  void index(Log& log, Entry entry) {
    log.bytes += entry.charge;
    total += entry.charge;
    segments.at(entry.segment).live += entry.length;
    auto& stored = log.entries.emplace_back(std::move(entry));
    order.emplace(stored.seq, Location{&log, &stored});
  }

  // The head of a tenant's deque, whether selected by tenant or global age.
  void forget(Log& log) {
    const auto& entry = log.entries.front();
    log.bytes -= entry.charge;
    total -= entry.charge;
    order.erase(entry.seq);
    log.entries.pop_front();
    lost(log);
  }

  bool remove(uint64_t id) {
    if (::unlink(path(id).c_str()) != 0) return false;
    disk -= segments.at(id).size;
    segments.erase(id);
    return true;
  }

  bool evict(Log& log) {
    const auto& entry = log.entries.front();
    auto& segment = segments.at(entry.segment);
    if (segment.live == entry.length) {
      if (!remove(entry.segment)) return false;
    } else {
      File file(path(entry.segment), O_WRONLY);
      if (file.fd < 0) return false;
      ssize_t n;
      do n = pwrite(file.fd, "-", 1, entry.offset + offsetof(Header, state)); while (n < 0 && errno == EINTR);
      if (n == 0) errno = EIO;
      if (n != 1) return false;
      segment.live -= entry.length;
    }
    forget(log);
    return true;
  }

  // If even updating a marker or copying survivors needs space, unlink
  // only the oldest segment. Its live records are a global prefix.
  bool releaseOldest() {
    if (segments.empty()) return false;
    const auto id = segments.begin()->first;
    if (!remove(id)) return false;
    while (!order.empty() && order.begin()->second.entry->segment == id) forget(*order.begin()->second.log);
    return true;
  }

  bool trim(Log& log, uint64_t limit) {
    while (log.bytes > limit) if (!evict(log) && !(full() && releaseOldest())) return false;
    return true;
  }

  // Never move an offset before publication. A crash on either side of
  // rename leaves a complete segment, with all prior retirements intact.
  bool compact(uint64_t id, Segment& segment) {
    const auto name = path(id);
    const auto temp = directory / "repack";
    File source(name, O_RDONLY);
    if (source.fd < 0) return false;
    File target(temp, O_CREAT | O_TRUNC | O_WRONLY);
    if (target.fd < 0) return false;
    auto first = order.lower_bound(id);
    auto end = first;
    std::array<char, 8192> chunk;
    while (end != order.end() && end->second.entry->segment == id) {
      const auto& entry = *end->second.entry;
      for (size_t at = 0; at < entry.length;) {
        const auto n = std::min<size_t>(chunk.size(), entry.length - at);
        if (!readAt(source.fd, chunk.data(), n, entry.offset + at) ||
            !writeAll(target.fd, {chunk.data(), n})) return false;
        at += n;
      }
      ++end;
    }
    if (::rename(temp.c_str(), name.c_str()) != 0) return false;
    uint64_t offset = 0;
    for (auto it = first; it != end; ++it) {
      auto& entry = *it->second.entry;
      entry.offset = offset;
      offset += entry.length;
    }
    disk -= segment.size - segment.live;
    segment.size = segment.live;
    return true;
  }

  enum class Reclaim { NONE, FREED, ERROR };
  Reclaim reclaim() {
    for (auto& [id, segment] : segments) {
      if (segment.size == segment.live) continue;
      if (compact(id, segment)) return Reclaim::FREED;
      const bool noSpace = full();
      ::unlink((directory / "repack").c_str());
      return noSpace && releaseOldest() ? Reclaim::FREED : Reclaim::ERROR;
    }
    return Reclaim::NONE;
  }

  bool room(uint64_t charge, uint64_t length) {
    const auto budget = settings.totalBufferBytes;
    if (charge > budget || length > budget) return false;
    while (total > budget - charge || disk > budget - length) {
      if (total <= budget - charge && disk > budget - length) {
        const auto result = reclaim();
        if (result == Reclaim::ERROR) return false;
        if (result == Reclaim::FREED) continue;
      }
      if (order.empty()) return false;
      if (!evict(*order.begin()->second.log) && !(full() && releaseOldest())) return false;
    }
    return true;
  }

  // Reserve positions before appending. The empty file's name is the
  // complete cursor metadata. Rename is atomic even if the process exits
  // just after removing its last segment. Unused positions are harmless.
  bool reserve(uint64_t seq) {
    if (seq <= ceiling) return true;
    const auto next = seq + RESERVATION - 1;
    const auto name = directory / ("v1-" + epoch + "-" + std::to_string(next));
    if (marker.empty()) {
      File file(name, O_WRONLY | O_CREAT | O_EXCL);
      if (file.fd < 0) return false;
    } else if (::rename(marker.c_str(), name.c_str()) != 0) return false;
    marker = name;
    ceiling = next;
    return true;
  }

  bool append(uint64_t seq, const std::string& frame, Entry& entry) {
    if (!reserve(seq)) return false;
    const bool rotate = segments.empty() || segments.rbegin()->second.size + frame.size() > SEGMENT_BYTES;
    const auto id = rotate ? seq : segments.rbegin()->first;
    const auto name = path(id);
    File file(name, O_WRONLY | O_APPEND | (rotate ? O_CREAT | O_EXCL : 0));
    if (file.fd < 0) return false;
    auto& segment = segments[id];
    if (!writeAll(file.fd, frame, writeRecord)) {
      const int failure = errno;
      if (rotate) {
        segments.erase(id);
        if (::unlink(name.c_str()) != 0) writable = false;
      } else if (::ftruncate(file.fd, segment.size) != 0) {
        // Never append behind an incomplete frame.
        writable = false;
      }
      errno = failure;
      return false;
    }
    entry.segment = id;
    entry.offset = segment.size;
    segment.size += frame.size();
    disk += frame.size();
    return true;
  }

  void push(const std::string& tenant, Log& log, uint64_t seq, uint64_t at,
      std::string worker, std::string json) {
    const auto charge = static_cast<uint32_t>(json.size() + ENTRY_OVERHEAD);
    json.insert(0, tenant);
    Header header{};
    header.length = json.size();
    header.inverse = ~header.length;
    header.copy = header.length;
    header.workerSize = worker.size();
    header.tenantSize = tenant.size();
    header.state = '+';
    header.digest = header.hash(json);
    json.insert(0, reinterpret_cast<const char*>(&header), sizeof header);
    Entry entry{seq, at, 0, 0, static_cast<uint32_t>(json.size()), charge, std::move(worker)};
    const auto limit = bufferBytes(tenant);
    if (writable && charge <= limit && charge <= settings.totalBufferBytes && json.size() <= settings.totalBufferBytes &&
        trim(log, limit - charge) && room(charge, json.size())) {
      for (;;) {
        if (append(seq, json, entry)) {
          index(log, std::move(entry));
          gauges();
          return;
        }
        if (!writable || !full() || order.empty()) break;
        const auto result = reclaim();
        if (result == Reclaim::ERROR) break;
        if (result == Reclaim::FREED) continue;
        if (!evict(*order.begin()->second.log) && !(full() && releaseOldest())) break;
      }
    }
    lost(log);
    gauges();
  }

  // Attribution is part of the checked JSON. Never let a damaged header
  // turn a Worker record into a tenant-wide notice.
  bool decode(const Header& h, std::string_view body, Entry& entry) const {
    if (h.state != '+' || h.inverse != ~h.length || h.tenantSize == 0 || h.tenantSize > 63 ||
        body.size() <= h.tenantSize || h.digest != h.hash(body)) return false;
    const auto tenant = body.substr(0, h.tenantSize);
    const auto json = body.substr(h.tenantSize);
    auto tail = json;
    if (!consumeNumber(tail, "{\"seq\":", entry.seq) || !consumeNumber(tail, ",\"atUnixMs\":", entry.atUnixMs))
      return false;
    if (h.workerSize) {
      if (!tail.starts_with(",\"processId\":\"")) return false;
      const auto end = tail.find("\",\"workerId\":\"");
      if (end == tail.npos) return false;
      tail.remove_prefix(end + std::string_view("\",\"workerId\":\"").size());
      if (tail.size() <= h.workerSize || tail[h.workerSize] != '"' || h.workerSize <= tenant.size() + 1 ||
          !tail.starts_with(tenant) || tail[tenant.size()] != '/') return false;
      entry.worker = tail.substr(0, h.workerSize);
    } else {
      if (!tail.starts_with(",\"tenant\":\"")) return false;
      tail.remove_prefix(std::string_view(",\"tenant\":\"").size());
      if (!tail.starts_with(tenant) || tail.size() <= tenant.size() || tail[tenant.size()] != '"') return false;
    }
    if (h.copy != h.length) return false;
    entry.length = sizeof h + h.length;
    entry.charge = json.size() + ENTRY_OVERHEAD;
    return true;
  }

  bool read(const Entry& entry, std::string& out) const {
    File file(path(entry.segment), O_RDONLY);
    Header h;
    if (file.fd < 0 || !readAt(file.fd, &h, sizeof h, entry.offset) || h.length + sizeof h != entry.length)
      return false;
    std::string body(h.length, '\0');
    Entry checked{};
    if (!readAt(file.fd, body.data(), body.size(), entry.offset + sizeof h) ||
        !decode(h, body, checked) || checked.seq != entry.seq || checked.worker != entry.worker) return false;
    out.append(body, h.tenantSize);
    return true;
  }

  // Either copy of the tenant can be damaged. Prefer the JSON owner
  // only when restoring the label from it reproduces the original hash.
  static std::string damagedOwner(const Header& h, std::string& body) {
    if (h.hash(body) == h.digest) return body.substr(0, body.find('{'));
    const size_t start = h.tenantSize;
    const auto label = body.substr(0, start);
    if (start > 63 || start >= body.size()) return label;
    for (std::string_view key : {",\"workerId\":\"", ",\"tenant\":\""}) {
      const auto pos = body.find(key, start);
      if (pos == std::string::npos || body.size() - pos - key.size() < start) continue;
      body.replace(0, start, body, pos + key.size(), start);
      if (h.hash(body) == h.digest) return body.substr(0, start);
    }
    return label;
  }

  bool scan(uint64_t id) {
    File file(path(id), O_RDWR);
    struct stat info;
    if (file.fd < 0 || fstat(file.fd, &info) != 0 || !S_ISREG(info.st_mode)) return false;
    const auto size = static_cast<uint64_t>(info.st_size);
    auto& segment = segments[id];
    bool damaged = false;
    uint64_t offset = 0;
    while (size - offset >= sizeof(Header)) {
      Header h;
      if (!readAt(file.fd, &h, sizeof h, offset, scanRead)) return false;
      if (h.inverse != ~h.length || h.copy != h.length) {
        damaged = true;
        if (h.copy == ~h.inverse) h.length = h.copy;
      }
      if (h.length > MAX_RECORD || h.length > size - offset - sizeof h) break;
      std::string body(h.length, '\0');
      if (!readAt(file.fd, body.data(), body.size(), offset + sizeof h, scanRead)) return false;
      Entry entry{};
      entry.segment = id;
      entry.offset = offset;
      offset += sizeof h + h.length;
      if (h.state != '-') {
        if (damaged || !decode(h, body, entry) || entry.seq < id || entry.seq > ceiling ||
            (!order.empty() && entry.seq <= order.rbegin()->first)) {
          damaged = true;
          auto owner = damagedOwner(h, body);
          if (!owner.empty() && owner.size() <= 63 && std::all_of(owner.begin(), owner.end(), nameCharacter))
            lost(tenants[owner]);
          else shared.tenantEvictedLines.fetch_add(1, std::memory_order_relaxed);
        } else {
          index(tenants[body.substr(0, h.tenantSize)], std::move(entry));
        }
      }
      if (!damaged) segment.size = offset;
    }
    if (size != segment.size && ftruncate(file.fd, segment.size) != 0) return false;
    disk += segment.size;
    return segment.live || remove(id);
  }

  void recover() {
    openHistory();
    // A failed scan may have indexed only a prefix. Never publish that
    // prefix or let a quota change unlink its unread suffix.
    if (!loaded && lock) {
      order.clear();
      for (auto& [tenant, log] : tenants) {
        log.entries.clear();
        log.bytes = 0;
      }
      segments.clear();
      total = disk = 0;
    }
  }

  void openHistory() {
    if (::mkdir(directory.c_str(), 0700) != 0 && errno != EEXIST) return;
    lock.emplace(directory, O_RDONLY | O_DIRECTORY);
    if (lock->fd < 0 || fchmod(lock->fd, 0700) != 0) {
      lock.reset();
      return;
    }
    // A previous drainer can still be finishing requests after its node
    // exited. This wait is private to the new query thread.
    while (flock(lock->fd, LOCK_EX) != 0) if (errno != EINTR) return;
    std::vector<uint64_t> ids;
    std::error_code error;
    for (fs::directory_iterator it(directory, error), end; !error && it != end; it.increment(error)) {
      const auto name = it->path().filename().string();
      std::string_view text(name);
      uint64_t id;
      if (consumeNumber(text, "v1-", id) && consumeNumber(text, "-", ceiling) && text.empty()) {
        marker = it->path();
        epoch = std::to_string(id);
        sequence = ceiling;
      } else if (number(name.substr(0, name.find('.')), id) && name == std::to_string(id) + ".log") {
        ids.push_back(id);
      }
    }
    if (error) return;
    if (marker.empty()) {
      // Only this private directory is replaceable. Keep its lock across
      // the reset so an overlapping restart cannot see two writers.
      for (fs::directory_iterator it(directory, error), end; !error && it != end; it.increment(error)) {
        fs::remove_all(it->path(), error);
        if (error) return;
      }
      if (error) return;
      // A follow poll can already see the epoch before the first write.
      if (!reserve(1)) { lock.reset(); return; }
    } else {
      ::unlink((directory / "repack").c_str());
      std::sort(ids.begin(), ids.end());
      for (auto id : ids) if (!scan(id)) return;
      // A tenant's override arrives asynchronously. Applying the default
      // here would destroy a valid larger history before the first quota.
      if (!room(0, 0)) return;
    }
    loaded = writable = true;
  }

  WorkerLogCounters& shared;
  const WorkerLogSettings settings;
  const fs::path directory;
  const Write writeRecord;
  const Read scanRead;
  const std::string usageEpoch;
  std::string epoch;
  std::optional<File> lock;
  fs::path marker;
  bool loaded = false, writable = false;
  std::map<std::string, Log> tenants;
  std::map<std::string, Quota> quotas;
  std::map<uint64_t, Segment> segments;
  // Map and deque references survive insertions at the end. Both orders
  // forget an entry together when its tenant drops the front.
  struct Location { Log* log; Entry* entry; };
  std::map<uint64_t, Location> order;
  uint64_t sequence = 0, ceiling = 0, total = 0, disk = 0;
};

TenantLogs::TenantLogs(WorkerLogCounters& shared, const WorkerLogSettings& settings, std::string directory,
    Write writeRecord, Read scanRead)
    : impl(std::make_unique<Impl>(shared, settings, std::move(directory), writeRecord, scanRead)) {}
TenantLogs::~TenantLogs() = default;
void TenantLogs::backlogDrop(const std::string& tenant, uint64_t count) { impl->backlogDrop(tenant, count); }
void TenantLogs::add(const std::string& processId, const TenantLine& line, uint64_t now) {
  impl->add(processId, line, now);
}
std::string TenantLogs::query(std::string_view request, uint64_t now) { return impl->query(request, now); }
}  // namespace coworkerd
