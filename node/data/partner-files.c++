#include "partner-disk.h"
#include "settlement-links.h"

#include <algorithm>
#include <bit>
#include <charconv>

namespace coworkerd::data {
namespace {

constexpr uint64_t CHECKSUM_BIT = uint64_t{1} << 63;

std::string scope(const Shard& shard, Term term) {
  (void)key(TermKey{shard, term, TermKey::TERM});
  return shard.namespaceId + "-" + std::to_string(shard.number) + "-" +
      termDigits(term) + "-";
}

std::string fenceFile(const Shard& shard, Term term) {
  auto name = scope(shard, term);
  name.pop_back();
  return name + ".fence";
}

bool refused(const PartnerFences& fences, const Shard& shard, Term term) {
  auto it = fences.find({shard.namespaceId, shard.number});
  return it != fences.end() && term <= it->second;
}

std::string stream(const PartnerPosition& pos) {
  const auto& db = pos.database;
  (void)databasePrefix(db);
  return scope({db.object.namespaceId, pos.shard}, pos.term) + db.object.objectId + "-" +
      std::to_string(db.number);
}

std::string_view take(std::string_view& rest, char delimiter) {
  auto end = rest.find(delimiter);
  KJ_REQUIRE(end != rest.npos && end, "missing partner field");
  auto result = rest.substr(0, end);
  rest.remove_prefix(end + 1);
  return result;
}

template <typename T = uint64_t>
T number(std::string_view text) {
  T result;
  auto end = text.data() + text.size();
  auto parsed = std::from_chars(text.data(), end, result);
  KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == end &&
      (text.size() == 1 || text.front() != '0'), "invalid partner number");
  return result;
}

PartnerScope parseScope(std::string_view& rest) {
  auto ns = take(rest, '-');
  auto shard = number<uint32_t>(take(rest, '-'));
  auto term = parseTermDigits(take(rest, '-'));
  KJ_REQUIRE(term.has_value(), "invalid partner term");
  return {{std::string(ns), shard}, *term};
}

PartnerPosition position(std::string_view id) {
  auto rest = id;
  auto [shard, term] = parseScope(rest);
  auto object = take(rest, '-');
  PartnerPosition result{{{shard.namespaceId, std::string(object)}, number<uint32_t>(rest)},
      shard.number, term, 0};
  KJ_REQUIRE(stream(result) == id, "noncanonical partner stream");
  return result;
}

kj::Path path(const std::string& id, uint64_t n) {
  KJ_REQUIRE(n, "zero partner position");
  return kj::Path::parse(kj::str(id.c_str(), ".", n, ".record"));
}

std::string encode(const std::string& name, const PartnerRecovery* row, bool deleted) {
  std::string text = "COWPAR01\n" + name + "\n";
  if (row) {
    for (uint64_t field: {row->durable.through, row->uploadedThrough, row->notifiedThrough,
        row->uploadedChecksum.value_or(0), uint64_t(row->uploadedPageSize.value_or(0)), uint64_t(deleted)}) {
      text += std::to_string(field) + "\n";
    }
    // A closed facet keeps its original publication evidence. Append
    // the independent closure and optional settlement to this same
    // atomic index. A zero position is different from no decision.
    if (row->closedThrough) {
      for (uint64_t field: {*row->closedThrough, uint64_t(row->settledThrough.has_value()),
          row->settledThrough.value_or(0)}) text += std::to_string(field) + "\n";
    }
  }
  auto hash = journal::digest(text);
  text.append(reinterpret_cast<const char*>(hash.data()), hash.size());
  return text;
}

void save(const kj::Directory& directory, const std::string& name) {
  auto file = directory.replaceFile(kj::Path::parse(name.c_str()), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  auto body = encode(name, nullptr, false);
  file->get().writeAll(kj::arrayPtr(body.data(), body.size()).asBytes());
  file->get().sync();
  file->commit();
  directory.sync();
}

// The index stores no timestamps from a previous process's monotonic
// clock. A recovered outstanding suffix is due immediately.
bool load(const kj::Directory& directory, const std::string& name, PartnerRecovery* row = nullptr) {
  auto file = directory.openFile(kj::Path::parse(name.c_str()));
  auto prefix = "COWPAR01\n" + name + "\n";
  // At most nine unsigned decimal integers, each with a newline.
  KJ_REQUIRE(file->stat().size <= prefix.size() + 9 * 21 + OWNER_DIGEST, "oversized partner index");
  auto bytes = file->readAllBytes();
  std::string_view rest(reinterpret_cast<const char*>(bytes.begin()), bytes.size());
  auto entire = rest;
  KJ_REQUIRE(rest.starts_with(prefix), "different partner index");
  rest.remove_prefix(prefix.size());
  bool deleted = false;
  if (row) {
    KJ_REQUIRE(rest.size() >= OWNER_DIGEST);
    rest.remove_suffix(OWNER_DIGEST);
    auto field = [&] { return number(take(rest, '\n')); };
    auto through = row->durable.through = field();
    auto covered = row->uploadedThrough = field();
    auto notice = row->notifiedThrough = field();
    auto checksum = field(), page = field();
    deleted = bool(field());
    KJ_REQUIRE(notice <= covered && covered <= through && (!deleted || !through) &&
        (!checksum || (covered && (checksum & CHECKSUM_BIT))) &&
        (!page || (checksum && page >= 512 && page <= 65536 && std::has_single_bit(page))),
        "inconsistent partner progress");
    if (checksum) row->uploadedChecksum = checksum;
    if (page) row->uploadedPageSize = uint32_t(page);
    if (!rest.empty()) {
      KJ_REQUIRE(!deleted && row->durable.database.number, "invalid facet closure");
      row->closedThrough = field();
      auto settled = field(), upper = field();
      if (settled) {
        KJ_REQUIRE(upper >= through, "settlement behind the journal");
        row->settledThrough = upper;
      }
    }
  }
  KJ_REQUIRE(encode(name, row, deleted) == entire, "corrupt partner index");
  return deleted;
}

Commit record(const kj::Directory& directory, const std::string& id, const PartnerPosition& pos,
    uint64_t n, bool& prefix) {
  auto item = journal::read(directory, path(id, n), pos.database, pos.shard, pos.term, n, &prefix);
  KJ_REQUIRE(item.has_value(), "missing retained partner record");
  return std::move(*item);
}

bool settled(const PartnerRecovery& row) {
  return row.closedThrough && row.settledThrough &&
      *row.settledThrough >= std::max(*row.closedThrough, row.durable.through);
}

void retained(PartnerRecovery& row) {
  if (!row.settledThrough && row.durable.through > row.uploadedThrough) {
    row.firstRetained = row.uploadedThrough + 1;
    row.lastRetained = row.durable.through;
  } else {
    row.firstRetained = row.lastRetained = 0;
    row.firstReceiptMs.reset();
  }
}

// Remove only files actually known to this stream. A remote notice
// can jump arbitrarily far beyond the last record held on this node.
void remove(const kj::Directory& directory, const std::string& id, const PartnerRecovery& prior,
    uint64_t covered) {
  auto last = std::min(covered, prior.durable.through);
  if (last <= prior.uploadedThrough) return;
  for (auto n = prior.uploadedThrough; n < last;) directory.tryRemove(path(id, ++n));
  directory.sync();
}

}  // namespace

void PartnerFiles::index(const std::string& id, Stream next) {
  auto& row = next.row;
  retained(row);
  if (row.lastRetained || (row.closedThrough && !settled(row))) pending.insert(id);
  else pending.erase(id);
  if (row.closedThrough || row.durable.through > row.notifiedThrough) roster.insert(id);
  else roster.erase(id);
  streams.insert_or_assign(id, std::move(next));
}

// The records themselves tell how far a stream goes. Its position is only
// written when the bucket has more of it.
void PartnerFiles::advanceBucket(const std::string& id, const PartnerRecovery& row, const PartnerRecovery& prior) {
  replaceHead(id, row);
  removeLater(id, prior, row.uploadedThrough);
}

void PartnerFiles::replaceHead(const std::string& id, const PartnerRecovery& row, bool discarded) {
  auto head = id + ".head";
  late.replace(directory, kj::Path::parse(head.c_str()), encode(head, &row, discarded));
}

// After the head that was replaced last.
void PartnerFiles::removeLater(const std::string& id, const PartnerRecovery& prior, uint64_t covered) {
  for (auto n = prior.uploadedThrough; n < std::min(covered, prior.durable.through);)
    late.remove(directory, path(id, ++n));
  late.written();
}

void PartnerFiles::advance(Stream& next, const Commit& entry, bool prefix, std::optional<uint64_t> nowMs) {
  auto& row = next.row;
  auto through = row.durable.through;
  auto n = entry.number;
  KJ_REQUIRE(n > through && (n - 1 == through || prefix) &&
      (entry.postChecksum & CHECKSUM_BIT) && (n == 1 ? !entry.preChecksum : (entry.preChecksum & CHECKSUM_BIT)),
      "unproven partner suffix");
  auto before = row.uploadedChecksum;
  auto size = row.uploadedPageSize;
  if (through > row.uploadedThrough) {
    before = next.post;
    size = next.pageSize;
  }
  if (n - 1 == through) {
    KJ_REQUIRE(!before || *before == entry.preChecksum, "broken partner checksum chain");
  } else {
    size.reset();
  }
  if (prefix && n > 1) {
    row.uploadedThrough = n - 1;
    row.uploadedChecksum = entry.preChecksum;
    row.uploadedPageSize = size;
  }
  if (row.uploadedThrough >= through) row.firstReceiptMs = nowMs;
  else if (nowMs && row.firstReceiptMs) row.firstReceiptMs = std::min(*nowMs, *row.firstReceiptMs);
  row.durable.through = n;
  next.post = entry.postChecksum;
  next.pageSize = entry.payload.pageSize;
}

void PartnerFiles::reload() {
  ready = false;
  late.finish();
  streams.clear();
  roster.clear();
  pending.clear();
  deleted.clear();
  fences.clear();
  superseded.clear();
  closed = false;
  directory.sync();
  struct Group {
    bool head = false;
    uint64_t supersededThrough = 0;
    std::vector<uint64_t> entries;
  };
  std::map<std::string, Group> groups;
  std::vector<std::string> replaced;
  for (auto& item: directory.listNames()) {
    std::string name(item.begin(), item.size());
    if (name.ends_with(".head~")) {
      replaced.push_back(std::move(name));  // a run that ended in the middle of it
    } else if (name == "closed") {
      load(directory, name);
      closed = true;
    } else if (name.ends_with(".fence")) {
      load(directory, name);
      auto id = name.substr(0, name.size() - 6) + "-";
      std::string_view rest(id);
      auto [shard, term] = parseScope(rest);
      KJ_REQUIRE(rest.empty() && scope(shard, term) == id);
      auto [it, added] = fences.try_emplace({shard.namespaceId, shard.number}, term);
      if (!added) {
        replaced.push_back(fenceFile(shard, std::min(it->second, term)));
        it->second = std::max(it->second, term);
      }
    } else if (name.ends_with(".head")) {
      groups[name.substr(0, name.size() - 5)].head = true;
    } else if (name.ends_with(".superseded")) {
      load(directory, name);
      name.resize(name.size() - std::string_view(".superseded").size());
      auto at = name.rfind('.');
      KJ_REQUIRE(at != name.npos, "malformed partner settlement");
      auto n = number(std::string_view(name).substr(at + 1));
      auto& group = groups[name.substr(0, at)];
      KJ_REQUIRE(n && !group.supersededThrough, "duplicate partner settlement");
      group.supersededThrough = n;
    } else if (name.ends_with(".record")) {
      name.resize(name.size() - 7);
      auto at = name.rfind('.');
      KJ_REQUIRE(at != name.npos, "malformed partner record name");
      auto n = number(std::string_view(name).substr(at + 1));
      KJ_REQUIRE(n);
      groups[name.substr(0, at)].entries.push_back(n);
    }
  }
  for (auto& [id, group]: groups) {
    if (auto bound = group.supersededThrough) {
      auto pos = position(id);
      const Shard shard{pos.database.object.namespaceId, pos.shard};
      auto prefix = scope(shard, pos.term);
      KJ_REQUIRE(refused(fences, shard, pos.term), "partner settlement without a refusal");
      if (group.head) {
        PartnerRecovery row{pos, 0, 0};
        KJ_REQUIRE(!load(directory, id + ".head", &row) && !row.closedThrough &&
            row.durable.through == bound, "different partner settlement bound");
      }
      for (auto n: group.entries) KJ_REQUIRE(n <= bound, "record beyond partner settlement");
      // The receipt alone says that the stream is done. A record that the
      // bucket has can be left without the head, if its removal failed.
      if (group.head || !group.entries.empty()) {
        for (auto n: group.entries) directory.tryRemove(path(id, n));
        directory.sync();
        directory.tryRemove(kj::Path::parse((id + ".head").c_str()));
        directory.sync();
      }
      if (fences.at({shard.namespaceId, shard.number}) > pos.term) {
        // As below. Without its receipt nothing is left of this stream.
        replaced.push_back(id + "." + std::to_string(bound) + ".superseded");
        continue;
      }
      superseded.insert(prefix);
      deleted.insert(id);
      continue;
    }
    Stream next{{position(id), 0, 0}, {}, {}};
    auto& row = next.row;
    const bool discarded = group.head && load(directory, id + ".head", &row);
    // Count on from what the bucket has. This machine can have lost its
    // power, and then the last records before it are missing or unusable.
    // Nothing after the first of those is worth anything.
    const auto covered = row.uploadedThrough, admitted = row.closedThrough ? row.durable.through : UINT64_MAX;
    if (!row.settledThrough) row.durable.through = covered;
    bool ends = false;
    std::sort(group.entries.begin(), group.entries.end());
    for (auto n: group.entries) {
      if (!discarded && !ends && n > row.durable.through) {
        KJ_REQUIRE(n <= admitted, "partner write after its facet closed");
        bool prefix = false, unusable = false;
        auto entry = journal::read(directory, path(id, n), row.durable.database, row.durable.shard,
            row.durable.term, n, &prefix, &unusable);
        if (entry && (n - 1 == row.durable.through || prefix)) {
          advance(next, *entry, prefix, {});
          continue;
        }
        KJ_LOG(WARNING, "partner records end before the last file", id.c_str(), row.durable.through, n);
        ends = true;
      }
      directory.tryRemove(path(id, n));
    }
    if (discarded) {
      deleted.insert(id);
      continue;
    }
    auto kept = std::ranges::find_if(group.entries, [&](uint64_t n) { return n > covered; });
    if (kept != group.entries.end() && *kept <= row.uploadedThrough) {
      // A later record proves that the bucket has the ones before it.
      saveHead(id, row);
      for (; kept != group.entries.end() && *kept <= row.uploadedThrough; ++kept) directory.tryRemove(path(id, *kept));
    }
    index(id, std::move(next));
  }
  directory.sync();
  // The fence of a later term is on the disk and says the same.
  for (auto& name: replaced) directory.tryRemove(kj::Path::parse(name.c_str()));
  // Any stream of a later term says that an earlier one is over, as a fence does.
  auto latest = fences;
  for (auto& [_, item]: streams) {
    auto& pos = item.row.durable;
    auto& term = latest[{pos.database.object.namespaceId, pos.shard}];
    term = std::max(term, pos.term);
  }
  for (auto& [shard, term]: latest) dropFinished({shard.first, shard.second}, term);
  ready = true;
}

PartnerFiles::Stream PartnerFiles::previous(const PartnerPosition& pos) const {
  auto id = stream(pos);
  KJ_REQUIRE(ready && !deleted.contains(id), "partner stream unavailable");
  if (auto found = streams.find(id); found != streams.end()) return found->second;
  return {{{pos.database, pos.shard, pos.term, 0}, 0, 0}, {}, {}};
}

std::vector<std::string> PartnerFiles::append(const Commit& entry, bool prefix, uint64_t nowMs) {
  PartnerPosition pos{entry.database, entry.shard, entry.term, entry.number};
  KJ_REQUIRE(pos.through && !admissionClosed() && !fenced({pos.database.object.namespaceId, pos.shard}, pos.term),
      "partner admission closed");
  auto id = stream(pos);
  const bool first = !streams.contains(id);
  auto next = previous(pos);
  auto& row = next.row;
  KJ_REQUIRE(!row.closedThrough, "partner facet closed to append");
  auto prior = row;
  auto n = pos.through;
  if (n <= row.uploadedThrough) {
    if (n < row.uploadedThrough) return {};
    // A notice won the race with an admitted flush. Retain what that
    // record proves about the covered boundary without reviving a vote.
    auto size = entry.payload.pageSize;
    KJ_REQUIRE((entry.postChecksum & CHECKSUM_BIT) && size >= 512 && size <= 65536 && std::has_single_bit(size) &&
        (!row.uploadedChecksum || *row.uploadedChecksum == entry.postChecksum) &&
        (!row.uploadedPageSize || *row.uploadedPageSize == size), "different covered partner record");
    row.uploadedChecksum = entry.postChecksum;
    row.uploadedPageSize = size;
  } else if (n <= row.durable.through) {
    auto priorEntry = read(pos);
    KJ_REQUIRE(priorEntry.payload.unixMs == entry.payload.unixMs && !entry.payload.alarmDueUnixMs &&
        priorEntry.payload.pageSize == entry.payload.pageSize && priorEntry.payload.frames == entry.payload.frames &&
        priorEntry.preChecksum == entry.preChecksum && priorEntry.postChecksum == entry.postChecksum,
        "different partner record at the same position");
    if (prefix && n - 1 > row.uploadedThrough) {
      --pos.through;
      trim(pos, false, nowMs);
    }
    return {};
  } else {
    advance(next, entry, prefix, nowMs);
    ready = false;
    journal::install(directory, path(id, n), entry, prefix, true, false);
    late.written();
  }
  ready = false;
  if (row.uploadedThrough != prior.uploadedThrough || row.uploadedChecksum != prior.uploadedChecksum ||
      row.uploadedPageSize != prior.uploadedPageSize) advanceBucket(id, row, prior);
  index(id, std::move(next));
  std::vector<std::string> finished;
  if (first) finished = dropFinished({pos.database.object.namespaceId, pos.shard}, pos.term);
  ready = true;
  return finished;
}

PartnerRecovery PartnerFiles::trim(PartnerPosition pos, bool notice, uint64_t nowMs,
    std::vector<std::string>* finished) {
  auto id = stream(pos);
  if (gone(pos)) {
    // It comes late, and leaves no file again.
    PartnerRecovery row{pos, pos.through, 0};
    if (notice) row.notifiedThrough = pos.through;
    return row;
  }
  const bool first = !streams.contains(id);
  auto next = previous(pos);
  auto& row = next.row;
  KJ_REQUIRE(!row.closedThrough, "partner facet closed to publication");
  auto prior = row;
  auto n = pos.through;
  KJ_REQUIRE(n && (notice || n <= row.durable.through), "unproven partner trim");
  if (n > row.uploadedThrough) {
    if (n <= row.durable.through) {
      auto entry = read(pos);
      row.uploadedChecksum = entry.postChecksum;
      row.uploadedPageSize = entry.payload.pageSize;
    } else {
      row.uploadedChecksum.reset();
      row.uploadedPageSize.reset();
    }
    row.uploadedThrough = n;
    if (n >= row.durable.through) {
      row.durable.through = n;
      next.post.reset();
      next.pageSize.reset();
    }
  }
  if (notice && n > row.notifiedThrough) {
    row.notifiedThrough = n;
    row.lastNoticeMs = std::max(nowMs, row.lastNoticeMs.value_or(0));
  }
  ready = false;
  advanceBucket(id, row, prior);
  index(id, std::move(next));
  if (first) {
    auto earlier = dropFinished({pos.database.object.namespaceId, pos.shard}, pos.term);
    if (finished) *finished = std::move(earlier);
  }
  ready = true;
  return streams.at(id).row;
}

Commit PartnerFiles::read(const PartnerPosition& pos) const {
  auto previousRow = previous(pos).row;
  KJ_REQUIRE(!previousRow.settledThrough && pos.through > previousRow.uploadedThrough &&
      pos.through <= previousRow.durable.through, "partner record not retained");
  bool prefix;
  return record(directory, stream(pos), pos, pos.through, prefix);
}

std::optional<PartnerRecovery> PartnerFiles::lookup(const PartnerPosition& pos) const {
  KJ_REQUIRE(ready, "partner index requires recovery");
  auto found = streams.find(stream(pos));
  if (found == streams.end()) return {};
  return found->second.row;
}

template <typename Streams, typename Row>
static RecoveryPage recoveryPage(const Streams& streams, const std::optional<PartnerScope>& filter,
    std::string cursor, uint32_t limit, Row row) {
  auto prefix = filter ? scope(filter->first, filter->second) : std::string();
  if (!cursor.empty()) {
    (void)position(cursor);
    KJ_REQUIRE(cursor.starts_with(prefix), "different partner recovery scope");
  }
  RecoveryPage page;
  auto it = cursor.empty() ? streams.lower_bound(prefix) : streams.upper_bound(cursor);
  // Include trim-only state so a namespace deletion finds it too.
  while (it != streams.end() && it->first.starts_with(prefix)) {
    if (page.positions.size() == limit) {
      page.next = cursor;
      break;
    }
    cursor = it->first;
    page.positions.push_back(row(it->second));
    ++it;
  }
  return page;
}

RecoveryPage PartnerFiles::recover(const std::optional<PartnerScope>& filter,
    std::string cursor, uint32_t limit) const {
  KJ_REQUIRE(ready && limit);
  return recoveryPage(streams, filter, std::move(cursor), limit,
      [](const Stream& item) -> const PartnerRecovery& { return item.row; });
}

PartnerPage PartnerFiles::uploadedFor(Shard shard, Term term, std::string cursor, uint32_t limit) const {
  KJ_REQUIRE(limit && fenced(shard, term), "missing durable partner fence");
  auto prefix = scope(shard, term);
  if (!cursor.empty()) {
    (void)position(cursor);
    KJ_REQUIRE(cursor.starts_with(prefix), "different partner finish scope");
  }
  KJ_REQUIRE(!superseded.contains(prefix), "local settlement cannot vote");
  auto outstanding = pending.lower_bound(prefix);
  KJ_REQUIRE(outstanding == pending.end() || !outstanding->starts_with(prefix), "unfinished partner scope");
  PartnerPage page{"", shard, term, {}, {}};
  auto it = cursor.empty() ? roster.lower_bound(prefix) : roster.upper_bound(cursor);
  while (it != roster.end() && it->starts_with(prefix)) {
    if (page.databases.size() == limit) {
      page.next = cursor;
      break;
    }
    auto& row = streams.at(*it).row;
    KJ_REQUIRE((row.closedThrough ? settled(row) : row.uploadedThrough == row.durable.through),
        "partner upload or settlement still outstanding");
    cursor = *it++;
    page.databases.push_back(row.durable.database);
  }
  return page;
}

// The record of a term is created only when the one before it has been handed
// over: its owner had all of it in the bucket, or enough of its partners have
// answered. So once `latest` has begun, or is refused because it is over,
// nobody needs this node's answer for an earlier term. What it still owes stays.
std::vector<std::string> PartnerFiles::dropFinished(const Shard& shard, Term latest) {
  std::vector<std::string> gone;
  auto first = streams.lower_bound(scope(shard, Term{1})), last = streams.lower_bound(scope(shard, latest));
  while (first != last) {
    if (pending.contains(first->first)) {
      ++first;
      continue;
    }
    // Behind the records that it covers.
    late.remove(directory, kj::Path::parse((first->first + ".head").c_str()));
    roster.erase(first->first);
    gone.push_back(first->first);
    first = streams.erase(first);
  }
  if (!gone.empty()) late.written();
  return gone;
}

bool PartnerFiles::gone(const PartnerPosition& pos) const {
  KJ_REQUIRE(ready, "partner index requires recovery");
  auto id = stream(pos);
  if (streams.contains(id) || deleted.contains(id)) return false;
  const Shard shard{pos.database.object.namespaceId, pos.shard};
  if (auto it = fences.find({shard.namespaceId, shard.number}); it != fences.end() && it->second > pos.term) return true;
  auto prefix = scope(shard, pos.term);
  auto later = streams.upper_bound(prefix + "~");
  prefix.resize(prefix.size() - termDigits(pos.term).size() - 1);
  return later != streams.end() && later->first.starts_with(prefix);
}

std::vector<std::string> PartnerFiles::fence(const Shard& shard, Term term) {
  if (fenced(shard, term)) return {};
  ready = false;
  save(directory, fenceFile(shard, term));
  auto [it, added] = fences.try_emplace({shard.namespaceId, shard.number}, term);
  // Without a sync. If the file comes back after a loss of power, the next
  // start removes it.
  if (!added) directory.tryRemove(kj::Path::parse(fenceFile(shard, std::exchange(it->second, term)).c_str()));
  auto gone = dropFinished(shard, term);
  ready = true;
  return gone;
}

bool PartnerFiles::fenced(const Shard& shard, Term term) const {
  KJ_REQUIRE(ready, "partner fence requires recovery");
  return refused(fences, shard, term);
}

void PartnerFiles::closeAdmission() {
  if (admissionClosed()) return;
  ready = false;
  save(directory, "closed");
  closed = true;
  ready = true;
}

bool PartnerFiles::admissionClosed() const {
  KJ_REQUIRE(ready, "partner gate requires recovery");
  return closed;
}

void PartnerFiles::closeDeleted(const PartnerPosition& pos) {
  KJ_REQUIRE(pos.database.number, "cannot close a root as a facet");
  auto id = stream(pos);
  auto next = previous(pos);
  auto& bound = next.row.closedThrough;
  if (bound && *bound >= pos.through) return;
  bound = pos.through;
  ready = false;
  saveHead(id, next.row);
  index(id, std::move(next));
  ready = true;
}

void PartnerFiles::settleDeleted(const PartnerPosition& pos) {
  auto id = stream(pos);
  auto next = previous(pos);
  auto& row = next.row;
  KJ_REQUIRE(pos.database.number && row.closedThrough && pos.through >= *row.closedThrough,
      "missing or newer facet closure");
  if (settled(row) && *row.settledThrough >= pos.through) return;
  // All earlier worker writes have finished. A stale worker copy arriving
  // later encounters the durable closure before any append or trim.
  auto prior = row;
  row.settledThrough = std::max(pos.through, row.durable.through);
  next.post.reset();
  next.pageSize.reset();
  ready = false;
  saveHead(id, row);
  if (!prior.settledThrough) remove(directory, id, prior, row.durable.through);
  index(id, std::move(next));
  ready = true;
}

std::string PartnerFiles::supersede(const PartnerPosition& pos, const kj::Directory& stack) {
  Shard shard{pos.database.object.namespaceId, pos.shard};
  KJ_REQUIRE(fenced(shard, pos.term), "missing partner refusal");
  auto id = stream(pos);
  auto row = previous(pos).row;
  KJ_REQUIRE(!row.closedThrough && row.durable.through == pos.through &&
      row.lastRetained && row.lastRetained == pos.through, "different partner settlement bound");
  // A partial set of links grants no authority. Retrying the same
  // record after an interruption must find the very same inode.
  std::string archive;
  try {
    SettlementLinks links(stack, SUPERSEDED);
    for (auto n = row.uploadedThrough; n < pos.through;) links.add(directory, path(id, ++n));
    archive = links.sync();
  } catch (...) {
    KJ_LOG(WARNING, "partner settlement refused after archive link or sync failure",
        SUPERSEDED, pos.shard, pos.term, row.firstRetained, pos.through);
    throw;
  }
  // The receipt names the whole remaining suffix. Persist it before
  // reclaiming any frames and retire the head only after their sync.
  ready = false;
  saveHead(id, row);
  save(directory, id + "." + std::to_string(pos.through) + ".superseded");
  remove(directory, id, row, pos.through);
  directory.tryRemove(kj::Path::parse((id + ".head").c_str()));
  directory.sync();
  superseded.insert(scope(shard, pos.term));
  deleted.insert(id);
  roster.erase(id);
  pending.erase(id);
  streams.erase(id);
  ready = true;
  return archive;
}

void PartnerFiles::discard(const PartnerPosition& pos, PartnerNamespace::Status status) {
  KJ_REQUIRE(ready && (status == PartnerNamespace::MARKED_DELETED || status == PartnerNamespace::REMOVED),
      "unverified namespace deletion");
  auto id = stream(pos);
  if (deleted.contains(id)) return;
  auto prior = previous(pos).row;
  PartnerRecovery tombstone{{pos.database, pos.shard, pos.term, 0}, 0, 0};
  ready = false;
  replaceHead(id, tombstone, true);
  removeLater(id, prior, prior.durable.through);
  deleted.insert(id);
  roster.erase(id);
  pending.erase(id);
  streams.erase(id);
  ready = true;
}

void PartnerFiles::saveHead(const std::string& id, const PartnerRecovery& row) {
  replaceHead(id, row);
  late.finish();
}

void PartnerFileIndex::install(const PartnerFiles& files) {
  KJ_REQUIRE(files.ready);
  std::map<std::string, PartnerRecovery> replacement;
  for (auto& [id, item]: files.streams) replacement.emplace(id, item.row);
  auto fenced = files.fences;
  // The directory never changes during recovery. A read can finish
  // outside the lock even if the index is invalidated meanwhile.
  if (!directory) directory = files.directory.clone();
  std::lock_guard lock(mutex);
  rows.swap(replacement);
  fences.swap(fenced);
  closed = files.closed;
  ready = true;
}

bool PartnerFileIndex::usable() const {
  std::lock_guard lock(mutex);
  return ready;
}

void PartnerFileIndex::invalidate() {
  std::lock_guard lock(mutex);
  ready = false;
}

void PartnerFileIndex::publish(const PartnerFiles& files, const PartnerPosition& pos,
    const std::vector<std::string>& gone) {
  auto id = stream(pos);
  auto row = files.lookup(pos);
  std::lock_guard lock(mutex);
  for (auto& earlier: gone) rows.erase(earlier);
  if (row) rows.insert_or_assign(id, std::move(*row));
  else rows.erase(id);
}

void PartnerFileIndex::publish(const PartnerScope& refusal, const std::vector<std::string>& gone) {
  auto& [shard, term] = refusal;
  std::lock_guard lock(mutex);
  for (auto& id: gone) rows.erase(id);
  auto& last = fences[{shard.namespaceId, shard.number}];
  last = std::max(last, term);
}

void PartnerFileIndex::close() {
  std::lock_guard lock(mutex);
  closed = true;
}

std::optional<PartnerRecovery> PartnerFileIndex::lookup(const PartnerPosition& pos) const {
  auto id = stream(pos);
  std::lock_guard lock(mutex);
  KJ_REQUIRE(ready, "partner worker needs recovery");
  auto it = rows.find(id);
  if (it == rows.end()) return {};
  return it->second;
}

RecoveryPage PartnerFileIndex::recover(const std::optional<PartnerScope>& filter,
    std::string cursor, uint32_t limit) const {
  std::lock_guard lock(mutex);
  KJ_REQUIRE(ready && limit, "partner inventory unavailable");
  return recoveryPage(rows, filter, std::move(cursor), limit,
      [](const PartnerRecovery& row) -> const PartnerRecovery& { return row; });
}

bool PartnerFileIndex::fenced(const Shard& shard, Term term) const {
  std::lock_guard lock(mutex);
  KJ_REQUIRE(ready, "partner fence unavailable");
  return refused(fences, shard, term);
}

bool PartnerFileIndex::admissionClosed() const {
  std::lock_guard lock(mutex);
  KJ_REQUIRE(ready, "partner gate unavailable");
  return closed;
}

Commit PartnerFileIndex::read(const PartnerPosition& pos) const {
  auto check = [&] {
    auto row = lookup(pos);
    KJ_REQUIRE(row.has_value() && row->firstRetained && row->firstRetained <= pos.through &&
        pos.through <= row->lastRetained, "partner record no longer retained");
  };
  // O6 requests the exact immutable file synchronously. Only that file
  // is opened. Never wait for a flush or walk the journal here.
  check();
  bool prefix;
  auto result = record(*directory, stream(pos), pos, pos.through, prefix);
  check();
  return result;
}

}  // namespace coworkerd::data
