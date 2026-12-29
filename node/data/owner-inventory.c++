#include "owner-files.h"
#include "settlement-links.h"
#include "owner-handover.h"

#include <kj/io.h>

#include <algorithm>
#include <charconv>
#include <fcntl.h>
#include <functional>
#include <map>

namespace coworkerd::data {
namespace {

template <typename T>
T parseNumber(std::string_view field, int radix = 10) {
  T result;
  auto end = field.data() + field.size();
  auto parsed = std::from_chars(field.data(), end, result, radix);
  KJ_REQUIRE(parsed.ec == std::errc{} && parsed.ptr == end &&
      (radix != 10 || field.size() == 1 || field.front() != '0'), "invalid local owner position");
  return result;
}

std::pair<Database, Term> parseStem(std::string_view stem) {
  auto rest = stem;
  auto take = [&] {
    auto end = rest.find('-');
    KJ_REQUIRE(end != rest.npos && end, "incomplete local owner name");
    auto field = rest.substr(0, end);
    rest.remove_prefix(end + 1);
    return field;
  };
  auto area = take();
  auto ns = take();
  auto objects = take();
  auto object = take();
  auto number = parseNumber<uint32_t>(take(), 16);
  auto term = parseTermDigits(rest);
  Database db{{std::string(ns), std::string(object)}, number};
  KJ_REQUIRE(area == "do" && objects == "objects" && term && stem == ownerStem(db, *term),
      "noncanonical local owner name");
  return {std::move(db), *term};
}

OwnerEvidence identify(const kj::Directory& directory, std::string_view stem) {
  auto [db, term] = parseStem(stem);
  return RecoveryJournal(directory, std::move(db), term).read();
}

// Recover the shard from the first surviving record. The reader checks
// the full canonical header and digest, including the shard, on every
// record. This value is not a substitute for a namespace registration.
// Nothing if the file is too short to have one.
std::optional<uint32_t> readShard(const kj::Directory& dir, const std::string& stem, uint64_t number) {
  auto file = dir.openFile(kj::Path::parse(kj::str(stem.c_str(), "-", number, ".commit")));
  kj::byte bytes[4];
  if (file->read(140, kj::arrayPtr(bytes, 4)) != 4) return {};
  return uint32_t(bytes[0]) | (uint32_t(bytes[1]) << 8) | (uint32_t(bytes[2]) << 16) |
      (uint32_t(bytes[3]) << 24);
}

// Only a matching, unconsumed receipt proves an empty roster on
// return. An absent receipt is also safe in the fenced live process
// (E1). A consumed receipt always requires a journal.
bool roster(const std::filesystem::path& stack, const OwnerIndexJob& job, OwnerReceiptNames& names) {
  auto& term = job.previous;
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
  auto directory = root->openSubdir(kj::Path({"owner-records"}), job.action == OwnerIndexJob::PROPOSE
      ? kj::WriteMode::CREATE | kj::WriteMode::MODIFY : kj::WriteMode::MODIFY);
  auto name = OwnerFiles::roster(term.shard, term.number);
  KJ_IF_SOME(file, directory->tryOpenFile(name)) {
    auto body = file->readAllText();
    auto bytes = std::string_view(body.begin(), body.size());
    KJ_REQUIRE(job.format && bytes.size() > 1 && (bytes.front() == '0' || bytes.front() == '1') &&
        bytes.substr(1) == encodeTerm(term, job.format), "different owner roster");
    if (job.action == OwnerIndexJob::DISCARD) {
      KJ_REQUIRE(bytes.front() == '0', "cannot discard a served term");
      directory->remove(name);
      names.remove(receiptName(term.shard, term.number));
      directory->sync();
    } else if (job.action == OwnerIndexJob::PROPOSE) {
      KJ_REQUIRE(bytes.front() == '0', "cannot propose a served term");
      directory->sync();
      root->sync();
    }
    return bytes.front() == '0';
  }
  if (job.action == OwnerIndexJob::DISCARD) directory->sync();
  if (job.action != OwnerIndexJob::PROPOSE) return job.frozenHere;
  auto body = "0" + encodeTerm(term, job.format);
  names.add(receiptName(term.shard, term.number));
  auto file = directory->replaceFile(name, kj::WriteMode::CREATE);
  file->get().writeAll(kj::arrayPtr(reinterpret_cast<const kj::byte*>(body.data()), body.size()));
  file->get().sync();
  file->commit();
  directory->sync();
  root->sync();
  return true;
}

// Startup imports just the debt and terminal fences. A frozen handover
// also needs journals for fully published streams, including evicted
// databases. Walk the same files and validate the same suffix in both.
// `named` picks by the name alone, before anything of a stream is read: the
// directory holds a journal for each database and term.
enum class Scan { STARTUP, HANDOVER, DEPARTURE, RECLAIM };

template <typename Select, typename Visit>
void scan(const std::filesystem::path& stack, Scan mode, Select select, Visit visit,
    std::string_view prefix = {}, const std::function<bool(const Database&, Term)>& named = {}) {
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
  auto path = kj::Path({"owner-records"});
  if (!root->exists(path)) {
    KJ_REQUIRE(mode == Scan::STARTUP || mode == Scan::RECLAIM, "missing owner index");
    return;
  }
  auto directory = root->openSubdir(path, kj::WriteMode::MODIFY);
  // Startup keeps what it cannot use for some days. In a term without
  // partners it would be the only copy.
  auto setAside = [&](const std::string& stem, std::span<const uint64_t> numbers) {
    SettlementLinks links(*root, OwnerFiles::SUPERSEDED);
    std::vector<kj::Path> names;
    for (auto n: numbers) names.push_back(kj::Path::parse(kj::str(stem.c_str(), "-", n, ".commit")));
    for (auto& name: names) links.add(*directory, name);
    auto day = links.sync();
    for (auto& name: names) directory->remove(name);
    directory->sync();
    return day;
  };
  struct Group {
    bool journal = false;
    bool removeRanges = false;
    uint64_t trimThrough = 0;
    std::vector<uint64_t> numbers;
  };
  std::map<std::string, Group> groups;
  for (auto& item: directory->listNames()) {
    std::string_view name(item.begin(), item.size());
    if (!name.starts_with(prefix)) continue;
    if (name.ends_with(".recovery")) {
      name.remove_suffix(9);
      groups[std::string(name)].journal = true;
    } else if (name.ends_with(".commit")) {
      name.remove_suffix(7);
      auto at = name.rfind('-');
      KJ_REQUIRE(at != name.npos, "invalid local owner name");
      auto number = parseNumber<uint64_t>(name.substr(at + 1));
      KJ_REQUIRE(number, "missing local owner position");
      groups[std::string(name.substr(0, at))].numbers.push_back(number);
    }
  }

  if (named) std::erase_if(groups, [&](const auto& group) {
    auto [db, term] = parseStem(group.first);
    return !named(db, term);
  });

  // A stop may leave a journal rename visible before the directory
  // sync. Finish it before either range pruning or physical trim.
  if (mode == Scan::STARTUP || mode == Scan::RECLAIM) directory->sync();
  for (auto& [stem, group]: groups) {
    KJ_REQUIRE(group.journal, "owner record without its recovery journal");
    auto position = kj::Path::parse(kj::str(stem.c_str(), ".recovery"));
    auto info = directory->lstat(position);
    if (mode == Scan::STARTUP && info.type == kj::FsNode::Type::FILE && !info.size) {
      // Only in a term with partners is this file replaced without a flush.
      // They have the records.
      auto day = setAside(stem, group.numbers);
      KJ_LOG(WARNING, "a loss of power has emptied the position of local owner records", stem.c_str(), day.c_str());
      directory->remove(position);
      directory->sync();
      group.numbers.clear();
      continue;
    }
    auto saved = identify(*directory, stem);
    if (!select(saved)) continue;
    group.trimThrough = saved.published;
    // A selected cut closes the exact suffix, including a possible
    // final install before exposure. Never turn it into an exposure.
    if (saved.deletion == DeletionBasis::SUPERSEDED) {
      for (auto n: group.numbers) KJ_REQUIRE(n <= saved.settled, "record beyond selected settlement");
      group.trimThrough = saved.settled;
      group.removeRanges = true;
      visit(*directory, OwnerInventory::Retained{saved, {}, {}}, saved.settled);
      continue;
    }
    // Returning from a durable deletion restores the fence even if
    // cleanup already removed all local records.
    if (saved.settled) {
      // A stop between installing the last record and recording
      // possible exposure leaves one independent admission on disk.
      auto through = std::max(saved.exposed, saved.published);
      std::optional<uint32_t> shard;
      for (auto n: group.numbers) {
        KJ_REQUIRE(n <= saved.settled, "record beyond the deletion boundary");
        if (n <= through) continue;
        KJ_REQUIRE(n == saved.settled && n - 1 == through, "incomplete terminal admission");
        shard = readShard(*directory, stem, n);
        KJ_REQUIRE(shard.has_value(), "short owner header");
        auto entry = OwnerFiles(*directory, saved.database, saved.term, *shard).read(n);
        KJ_REQUIRE(entry.has_value(), "missing terminal admission");
        through = entry->number;
        if (mode == Scan::STARTUP || mode == Scan::RECLAIM) {
          RecoveryJournal journal(*directory, saved.database, saved.term);
          journal.preserveAdmission(through);
          saved = journal.read();
        }
      }
      if (saved.settled == through) group.trimThrough = through;
      visit(*directory, OwnerInventory::Retained{std::move(saved), shard, {}}, through);
      continue;
    }
    std::sort(group.numbers.begin(), group.numbers.end());
    auto through = saved.published;
    OwnerInventory::Retained retained{saved, {}, {}};
    std::optional<uint64_t> prior;
    // This machine can have lost its power before the last records of a
    // term with partners reached the disk. Those have them. Nothing after
    // the first that is missing or unusable is worth anything.
    std::vector<uint64_t> lost;
    for (auto n: group.numbers) {
      if (n <= saved.published) continue;
      KJ_REQUIRE(saved.registered, "owner record of an unregistered stream");
      auto name = kj::Path::parse(kj::str(stem.c_str(), "-", n, ".commit"));
      std::optional<Commit> entry;
      if (lost.empty() && n == through + 1) {
        bool unusable = false;
        auto shard = retained.shard ? retained.shard : readShard(*directory, stem, n);
        if (shard) entry = journal::read(*directory, name, saved.database, *shard, saved.term, n, nullptr, &unusable);
        if (entry) retained.shard = shard;
      }
      if (!entry) {
        KJ_REQUIRE(mode == Scan::STARTUP, "gap in local owner history", stem.c_str(), n);
        lost.push_back(n);
        continue;
      }
      KJ_REQUIRE(!prior || *prior == entry->preChecksum, "broken local owner chain");
      if (!prior) retained.firstPreChecksum = entry->preChecksum;
      retained.bytes.push_back(ownerRecordBytes(entry->payload.frames.size()));
      if (mode != Scan::HANDOVER) retained.images.push_back(OwnerInventory::Retained::Image::from(*entry));
      prior = entry->postChecksum;
      through = n;
    }
    if (mode == Scan::STARTUP && (!lost.empty() || through < saved.exposed)) {
      auto day = lost.empty() ? std::string() : setAside(stem, lost);
      KJ_LOG(WARNING, "local owner records end before the last write", stem.c_str(), through, saved.exposed, day.c_str());
      RecoveryJournal journal(*directory, saved.database, saved.term);
      journal.endsAt(through);
      retained.evidence = saved = journal.read();
    }
    KJ_REQUIRE(through >= saved.exposed, "missing exposed owner tail");
    visit(*directory, std::move(retained), through);
    if (mode == Scan::RECLAIM) group.trimThrough = through;
  }

  // Startup trims covered records. Departure can also trim the selected
  // namespace after persisting its terminal settlements.
  if (mode == Scan::STARTUP || mode == Scan::RECLAIM) {
    bool removed = false;
    for (auto& [stem, group]: groups) {
      for (auto n: group.numbers) {
        if (n <= group.trimThrough) {
          directory->tryRemove(kj::Path::parse(kj::str(stem.c_str(), "-", n, ".commit")));
          removed = true;
        }
      }
      // The index may be the only removal left after a restart.
      if (group.removeRanges && directory->tryRemove(kj::Path::parse(kj::str(stem.c_str(), ".ranges")))) {
        removed = true;
      }
    }
    if (removed) directory->sync();
  }
}

}  // namespace

void ReplacedRecords::observe(std::string_view name) {
  auto dot = name.rfind('.');
  if (dot == name.npos) return;
  auto stem = name.substr(0, dot), suffix = name.substr(dot);
  auto hash = [](std::string_view text) { return std::hash<std::string_view>()(text); };
  if (suffix == ".commit") {
    if (auto at = stem.rfind('-'); at != stem.npos) records.insert(hash(stem.substr(0, at)));
    return;
  }
  auto at = stem.rfind('-');
  if ((suffix != ".recovery" && suffix != ".holder") || at == stem.npos) return;
  auto stream = stem.substr(0, at + 1);
  auto term = parseTermDigits(stem.substr(at + 1));
  if (!term) return;
  auto [it, first] = latest.try_emplace(hash(stream) ^ (suffix == ".holder"), *term);
  if (first || it->second == *term) return;
  auto [earlier, later] = std::minmax(it->second, *term);
  older.push_back({std::string(stream), std::string(suffix), earlier, later});
  it->second = later;
}

std::vector<ReplacedRecords::Older> ReplacedRecords::take() {
  std::erase_if(older, [&](const Older& file) {
    return file.suffix == ".recovery" &&
        records.contains(std::hash<std::string>()(file.stream + termDigits(file.term)));
  });
  records.clear();
  for (auto& file: older) file.later = latest.at(std::hash<std::string>()(file.stream) ^ (file.suffix == ".holder"));
  std::ranges::sort(older, {}, &Older::term);
  return std::exchange(older, {});
}

bool ReplacedRecords::removable(const kj::Directory& directory, const Older& file) {
  auto stem = [&](Term term) { return file.stream + termDigits(term); };
  auto path = [&](Term term, std::string_view suffix) {
    return kj::Path::parse((stem(term) + std::string(suffix)).c_str());
  };
  auto name = path(file.term, file.suffix);
  if (file.later <= file.term || !directory.exists(name) || !directory.exists(path(file.later, file.suffix)))
    return false;
  if (file.suffix == ".holder") {
    // One that is not used yet belongs to a proposal. R1 settles it. A later
    // one of that kind says nothing about the earlier term either: the proposal
    // can be lost, and then the shard has no receipt of a term that served.
    auto used = [&](Term term) {
      kj::byte state = 0;
      return directory.openFile(path(term, file.suffix))->read(0, kj::arrayPtr(&state, 1)) == 1 && state == '1';
    };
    if (!used(file.term) || !used(file.later)) return false;
  } else {
    auto saved = identify(directory, stem(file.term));
    if (!saved.registered || saved.settled || saved.exposed > saved.published ||
        !identify(directory, stem(file.later)).registered ||
        directory.exists(path(file.term, ".ranges"))) return false;
  }
  return true;
}

OwnerInventory::Retained::Image OwnerInventory::Retained::Image::from(const Commit& entry) {
  // The journal checks framing and the record digest. The database
  // page count is the big-endian commit marker of the last WAL frame.
  const auto& payload = entry.payload;
  auto stride = size_t{24} + payload.pageSize;
  auto& frames = payload.frames;
  KJ_REQUIRE(!frames.empty() && frames.size() % stride == 0);
  auto marker = reinterpret_cast<const unsigned char*>(frames.data() + frames.size() - stride + 4);
  auto count = uint32_t(marker[0]) << 24 | uint32_t(marker[1]) << 16 | uint32_t(marker[2]) << 8 | marker[3];
  KJ_REQUIRE(count, "missing retained commit marker");
  return {payload.pageSize, count, entry.postChecksum};
}

OwnerInventory OwnerInventory::load(const std::filesystem::path& stack, const LoadRanges& ranges) {
  OwnerInventory result;
  auto import = [&](const kj::Directory& directory, Retained stream, uint64_t through) {
    // An unreadable index means charging the full suffix again. Reject
    // the entire set before importing even one crossed or invalid key.
    auto& saved = stream.evidence;
    if (ranges) {
      std::vector<FileKey> keys;
      auto error = kj::runCatchingExceptions([&] {
        keys = ranges(directory, saved);
        for (auto& file: keys) {
          (void)key(file);
          KJ_REQUIRE(!saved.settled && file.database == saved.database && file.file.term == saved.term &&
              file.file.kind != File::CUT && file.file.end > saved.published &&
              file.file.end <= through && file.file.end <= saved.exposed, "invalid owner range credit");
        }
      });
      if (error == kj::none) {
        for (auto& file: keys) result.credits.push_back(std::move(file));
      }
    }
    if (stream.evidence.settled || !stream.bytes.empty()) result.streams.push_back(std::move(stream));
  };
  scan(stack, Scan::STARTUP, [](const OwnerEvidence&) { return true; }, import);
  return result;
}

OwnerInventory OwnerInventory::departing(const std::filesystem::path& stack) {
  OwnerInventory result;
  scan(stack, Scan::DEPARTURE, [](const OwnerEvidence&) { return true; },
      [&](const kj::Directory&, Retained stream, uint64_t) {
    if (!stream.bytes.empty() || stream.evidence.settled) result.streams.push_back(std::move(stream));
  });
  return result;
}

void OwnerInventory::reclaimNamespace(const std::filesystem::path& stack, const std::string& id,
    DeletionBasis basis, std::vector<OwnerEvidence>* receipts) {
  KJ_REQUIRE(basis == DeletionBasis::NAMESPACE || basis == DeletionBasis::REGISTRATION_GONE);
  auto objects = objectsPrefix(id);
  std::replace(objects.begin(), objects.end(), '/', '-');
  scan(stack, Scan::RECLAIM, [&](const OwnerEvidence& saved) {
    return saved.database.object.namespaceId == id;
  }, [&](const kj::Directory& directory, Retained stream, uint64_t through) {
    auto& saved = stream.evidence;
    // Departure skips an already settled stream. A live refund also
    // requires independent evidence of the last admitted position.
    if (saved.settled) {
      if (!receipts) return;
      KJ_REQUIRE(saved.settled == through, "missing terminal admission");
    }
    if (!through) return;
    if (!saved.settled) {
      KJ_REQUIRE(saved.registered, "missing original namespace registration");
      RecoveryJournal journal(directory, saved.database, saved.term);
      journal.settle(through, basis);
      if (through > std::max(saved.exposed, saved.published)) journal.preserveAdmission(through);
      saved = journal.read();
    }
    // Include earlier decisions on retry, even after the records were trimmed.
    if (receipts && (saved.deletion == DeletionBasis::NAMESPACE || saved.deletion == DeletionBasis::REGISTRATION_GONE))
      receipts->push_back(std::move(saved));
  }, objects);
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
  auto path = kj::Path({"owner-records"});
  if (!root->exists(path)) return;
  auto directory = root->openSubdir(path, kj::WriteMode::MODIFY);
  auto prefix = shardsPrefix(id);
  std::replace(prefix.begin(), prefix.end(), '/', '-');
  for (const auto& entry: directory->listNames()) {
    std::string_view name(entry.begin(), entry.size());
    if (!name.starts_with(prefix) || !name.ends_with(".holder")) continue;
    auto object = std::string(name.substr(0, name.size() - 7));
    std::replace(object.begin(), object.end(), '-', '/');
    auto key = parseKey(object);
    auto term = key ? std::get_if<TermKey>(&*key) : nullptr;
    if (term && term->kind == TermKey::TERM && term->shard.namespaceId == id &&
        receiptName(term->shard, term->number) == name) directory->remove(kj::Path({entry}));
  }
  directory->sync();
}

FrozenOwnerIndex::FrozenOwnerIndex(const std::filesystem::path& stack, const OwnerIndexJob& job,
    OwnerReceiptNames& names)
    : owner(job.owner), registration(job.registration), space(job.space), holder(job.previous) {
  auto& shard = holder.shard;
  KJ_REQUIRE(space.namespaceId == shard.namespaceId && shard.number < space.shards &&
      holder.number && holder.owner.nodeEpoch && !holder.owner.nodeId.empty() &&
      !holder.instance.empty() && !holder.nonce.empty(), "incomplete owner identity");
  if (job.frozenHere) {
    KJ_REQUIRE(holder.owner == owner, "different registration for frozen owner");
    // No earlier registration may infer an empty roster. In this live
    // process the serialized scan follows the last writer and file job.
    auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
    if (!root->exists(kj::Path({"owner-records"}))) return;
  }
  auto named = [&](const Database& db, Term term) {
    return db.object.namespaceId == shard.namespaceId && term == Term{holder.number} &&
        shardOf(db.object.objectId, space.shards) == shard.number;
  };
  auto selected = [&](const OwnerEvidence& saved) { return named(saved.database, saved.term); };
  auto objects = objectsPrefix(shard.namespaceId);
  std::replace(objects.begin(), objects.end(), '/', '-');
  bool found = false;
  scan(stack, Scan::HANDOVER, selected, [&](const kj::Directory&,
      const OwnerInventory::Retained& stream, uint64_t through) {
    auto& saved = stream.evidence;
    KJ_REQUIRE(!stream.shard || *stream.shard == shard.number, "misplaced owner suffix");
    KJ_REQUIRE(saved.registered && (!saved.settled || saved.settled == through),
        "missing independent owner position");
    found = true;
    // Preparing a new database before its first commit leaves a
    // registration journal with no admitted position.
    if (through) rows.push_back({saved.database, saved.term, through});
  }, objects, named);
  // A returning registration needs positive local evidence. Always
  // validate an existing receipt, even on a same-process handover.
  bool empty = roster(stack, job, names);
  KJ_REQUIRE(found || empty, "no owner journal for this term");
  // The index is keyed by canonical database prefix. Reverse that
  // ordering so every object's root follows its numbered facets.
  std::reverse(rows.begin(), rows.end());
}

Handover::Page FrozenOwnerIndex::page(const TermRecord& previous, size_t offset) const {
  KJ_REQUIRE(previous == holder && (offset < rows.size() || (!offset && rows.empty())),
      "unrelated owner handover page");
  // One root with a few facets fits on one page. Share the existing
  // 32-row scan size for a shard with many objects.
  auto count = std::min<size_t>(32, rows.size() - offset);
  auto start = rows.begin() + offset;
  return {rows.size(), {start, start + count}};
}

bool FrozenOwnerIndex::contains(const OwnerIndexJob& job) const {
  if (!job.read || job.previous != holder || space != job.space || job.owner != owner ||
      registration.owner_before(job.registration) || job.registration.owner_before(registration)) return false;
  const auto& db = job.read->database;
  auto row = std::lower_bound(rows.begin(), rows.end(), db, [](const Handover::Stream& item, const Database& db) {
    return std::tie(item.database.object.objectId, item.database.number) > std::tie(db.object.objectId, db.number);
  });
  return row != rows.end() && row->database == db && row->term == job.read->term;
}

OwnerIndexReply OwnerIndexReply::run(const std::filesystem::path& stack, const OwnerIndexJob& job,
    OwnerReceiptNames& names) {
  if (job.action == OwnerIndexJob::RECEIPTS) {
    KJ_REQUIRE(!job.registration.expired() && !job.read && job.format && job.scope &&
        job.scope->namespaceId == job.space.namespaceId && job.scope->number < job.space.shards,
        "unrelated receipt scan");
    auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
    auto path = kj::Path({"owner-records"});
    if (!root->exists(path)) return {};
    auto directory = root->openSubdir(path, kj::WriteMode::MODIFY);
    auto receipts = readOwnerReceipts(*directory, job.format, job.scope, names);
    for (const auto& receipt: receipts) {
      KJ_REQUIRE(receipt.term.owner.nodeId == job.owner.nodeId &&
          receipt.term.owner.nodeEpoch <= job.owner.nodeEpoch, "foreign proposal receipt");
    }
    return {{}, {}, std::move(receipts)};
  }
  auto& old = job.previous;
  // CONTROL must keep the only strong reference to the registration.
  KJ_REQUIRE(!job.registration.expired() &&
      old.owner.nodeId == job.owner.nodeId &&
      old.owner.nodeEpoch && old.owner.nodeEpoch <= job.owner.nodeEpoch &&
      old.shard.namespaceId == job.space.namespaceId && old.shard.number < job.space.shards,
      "unrelated previous owner");
  if (job.action == OwnerIndexJob::PROPOSE || job.action == OwnerIndexJob::DISCARD) {
    KJ_REQUIRE(!job.read && job.format && (job.action == OwnerIndexJob::DISCARD || job.owner == old.owner) &&
        old.partners.empty() && !old.confirmations, "invalid solo owner roster");
    (void)roster(stack, job, names);
    return {};
  }
  if (!job.read) {
    return {std::make_shared<const FrozenOwnerIndex>(stack, job, names), {}};
  }
  auto& read = *job.read;
  KJ_REQUIRE(bool(read.index) && read.index->contains(job),
      "outside frozen owner index");
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
  auto directory = root->openSubdir(kj::Path({"owner-records"}), kj::WriteMode::MODIFY);
  auto evidence = RecoveryJournal(*directory, read.database, read.term).read();
  KJ_REQUIRE(evidence.registered, "missing frozen owner journal");
  return {read.index, std::move(evidence)};
}

void OwnerInventory::restore(NodeUploadBudget& budget) const {
  for (auto& stream: streams) {
    auto& saved = stream.evidence;
    if (saved.deletion == DeletionBasis::SUPERSEDED) {
      budget.recoverSuperseded(saved);
      continue;
    }
    if (saved.settled) {
      budget.recoverDeletion({saved.database, saved.term, saved.settled});
      continue;
    }
    auto n = saved.published;
    for (auto bytes: stream.bytes) {
      budget.recover(saved.database, saved.term, ++n, bytes, false, RecoveryExposure::UNKNOWN);
    }
  }
  for (auto& file: credits) budget.covered(file);
}

}  // namespace coworkerd::data
