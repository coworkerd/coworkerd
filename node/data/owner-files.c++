#include "owner-files.h"
#include "replay-job.h"

#include <openssl/evp.h>

#include <algorithm>
#include <bit>
#include <fcntl.h>

namespace coworkerd::data {
namespace {
using Digest = std::array<kj::byte, OWNER_DIGEST>;
constexpr std::string_view MAGIC = "COWOWN01";

Digest digest(std::string_view header, std::string_view frames) {
  Digest result;
  unsigned int size = 0;
  auto hash = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>(EVP_MD_CTX_new(), EVP_MD_CTX_free);
  KJ_REQUIRE(hash.get() && EVP_DigestInit_ex(hash.get(), EVP_sha256(), nullptr) == 1 &&
      EVP_DigestUpdate(hash.get(), header.data(), header.size()) == 1 &&
      EVP_DigestUpdate(hash.get(), frames.data(), frames.size()) == 1 &&
      EVP_DigestFinal_ex(hash.get(), result.data(), &size) == 1 && size == result.size(),
      "cannot hash owner record");
  return result;
}

std::string header(const Commit& entry) {
  auto& data = entry.payload;
  auto size = data.pageSize;
  KJ_REQUIRE(size >= 512 && size <= 65536 && std::has_single_bit(size) &&
      !data.frames.empty() && data.frames.size() % (size + 24) == 0 &&
      (!entry.database.number || !data.alarmDueUnixMs) &&
      (entry.number != 1 || !entry.preChecksum), "invalid owner record");
  auto& object = entry.database.object;
  std::string bytes = std::string(MAGIC) + object.namespaceId + object.objectId;
  auto put = [&](auto number) {
    for (size_t i = 0; i < sizeof(number); ++i) bytes.push_back(char(number >> (8 * i)));
  };
  put(entry.database.number);
  put(entry.shard);
  put(entry.term.generation);
  put(entry.term.number);
  put(entry.number);
  put(entry.preChecksum);
  put(entry.postChecksum);
  put(std::bit_cast<uint64_t>(data.unixMs));
  put(size);
  put(uint8_t(data.alarmDueUnixMs.has_value()));
  put(data.alarmDueUnixMs.value_or(0));
  put(uint64_t(data.frames.size()));
  KJ_REQUIRE(bytes.size() == OWNER_HEADER, "owner header size");
  return bytes;
}

}  // namespace

OwnerFiles::OwnerFiles(const kj::Directory& parent, Database db, Term epoch, uint32_t shard)
    : directory(parent), db(std::move(db)), epoch(epoch), shard(shard), journal(directory, this->db, epoch) {
  KJ_REQUIRE(epoch.generation == WRITE_GENERATION && epoch.number);
}

kj::Path OwnerFiles::path(uint64_t number) const {
  KJ_REQUIRE(number, "missing owner position");
  auto name = databasePrefix(db);
  std::replace(name.begin(), name.end(), '/', '-');
  name += std::to_string(epoch.generation) + "-" + std::to_string(epoch.number) +
      "-" + std::to_string(number) + ".commit";
  return kj::Path::parse(name.c_str());
}

void OwnerFiles::prepare(const state::NamespaceRegistration& space, const File& cut,
    const VerifiedHistory& verified) {
  KJ_REQUIRE(space.namespaceId == db.object.namespaceId &&
      shardOf(db.object.objectId, space.shards) == shard, "wrong owner registration");
  auto through = verified.plan().through;
  if (through != UINT64_MAX) {
    KJ_REQUIRE(!directory.exists(path(through + 1)), "recover the surviving owner tail first");
  }
  journal.reopen({db, cut}, verified);
  journal.registered(space);
}

void OwnerFiles::append(const Commit& entry) {
  KJ_REQUIRE(entry.database == db && entry.term == epoch && entry.shard == shard && entry.number,
      "wrong owner append");
  auto saved = journal.read();
  KJ_REQUIRE(saved.registered && !saved.settled && entry.number > saved.published &&
      entry.number - 1 <= std::max(saved.exposed, saved.published), "unprepared or discontinuous owner log");
  auto bytes = header(entry);
  auto& frames = entry.payload.frames;
  auto hash = digest(bytes, frames);
  auto name = path(entry.number);
  if (auto prior = read(entry.number)) {
    KJ_REQUIRE(header(*prior) == bytes && prior->payload.frames == frames,
        "different owner record at the same position");
  } else {
    KJ_REQUIRE(entry.number > saved.exposed, "missing exposed owner record");
    auto temp = directory.replaceFile(name, kj::WriteMode::CREATE);
    auto& file = temp->get();
    file.write(0, kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
    file.write(OWNER_HEADER, kj::arrayPtr(frames.data(), frames.size()).asBytes());
    file.write(OWNER_HEADER + frames.size(), kj::arrayPtr(hash.data(), hash.size()));
    file.sync();
    temp->commit();
  }
  directory.sync();
  // No caller may acknowledge or lend the new record until the
  // conservative exposure watermark is durable, even after a retry.
  journal.expose(entry.number);
}

std::optional<Commit> OwnerFiles::read(uint64_t number) const {
  KJ_IF_SOME(file, directory.tryOpenFile(path(number))) {
    std::string bytes(OWNER_HEADER, 0);
    KJ_REQUIRE(file->read(0, kj::arrayPtr(bytes.data(), bytes.size()).asBytes()) == bytes.size(),
        "short owner header");
    size_t at = MAGIC.size() + 2 * 64 + 3 * 4 + 2 * 8;
    auto get = [&](size_t n) {
      KJ_REQUIRE(n <= 8 && at + n <= bytes.size());
      uint64_t value = 0;
      for (size_t i = 0; i < n; ++i) value |= uint64_t(uint8_t(bytes[at++])) << (i * 8);
      return value;
    };
    Commit entry{db, shard, epoch, number, get(8), get(8),
        {std::bit_cast<int64_t>(get(8)), uint32_t(get(4)), {}}};
    auto alarm = get(1), due = get(8), size = get(8);
    if (alarm) entry.payload.alarmDueUnixMs = due;
    KJ_REQUIRE(at == bytes.size() && file->stat().size == ownerRecordBytes(size),
        "wrong owner record length");
    auto& frames = entry.payload.frames;
    frames.resize(size);
    Digest hash;
    KJ_REQUIRE(file->read(OWNER_HEADER, kj::arrayPtr(frames.data(), frames.size()).asBytes()) == size &&
        file->read(OWNER_HEADER + size, kj::arrayPtr(hash.data(), hash.size())) == hash.size() &&
        header(entry) == bytes && digest(bytes, frames) == hash, "invalid owner journal entry");
    return entry;
  }
  return {};
}

void OwnerFiles::published(const FileKey& accepted, uint64_t previous) {
  // A snapshot or a merge may start long before this stream. Retain
  // the previous endpoint through a partial trim or a lost reply.
  auto& f = accepted.file;
  auto saved = journal.read();
  KJ_REQUIRE(saved.registered && !saved.settled && f.start && f.start - 1 <= previous &&
      previous < f.end && f.end <= saved.exposed &&
      (previous == saved.published || f.end <= saved.published), "outside local owner records");
  journal.published(accepted);
  for (auto n = previous + 1;; ++n) {
    directory.tryRemove(path(n));
    if (n == f.end) break;
  }
  directory.sync();
}

OwnerEvidence OwnerFileJob::run(const std::filesystem::path& stack) const {
  KJ_REQUIRE(!registration.expired() && space.namespaceId == db.object.namespaceId &&
      shardOf(db.object.objectId, space.shards) == shard, "obsolete owner file job");
  auto root = kj::newDiskDirectory(KJ_SYSCALL_FD(open(stack.c_str(), O_DIRECTORY | O_CLOEXEC | O_RDONLY)));
  auto directory = root->openSubdir(kj::Path({"owner-records"}), kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  root->sync();
  OwnerFiles records(*directory, db, term, shard);
  if (auto base = std::get_if<OwnerBase>(&action)) {
    KJ_REQUIRE(bool(base->result));
    records.prepare(space, base->cut, base->result->history);
  } else if (auto record = std::get_if<Commit>(&action)) {
    records.append(*record);
  } else {
    auto& proof = std::get<OwnerCoverage>(action);
    records.published(proof.accepted, proof.previous);
  }
  return records.evidence();
}

}  // namespace coworkerd::data
