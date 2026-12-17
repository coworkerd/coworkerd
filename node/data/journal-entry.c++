#include "journal-entry.h"

#include <openssl/evp.h>

#include <bit>

namespace coworkerd::data::journal {

Digest digest(std::string_view header, std::string_view frames) {
  Digest result;
  unsigned int size = 0;
  auto hash = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>(EVP_MD_CTX_new(), EVP_MD_CTX_free);
  KJ_REQUIRE(hash.get() && EVP_DigestInit_ex(hash.get(), EVP_sha256(), nullptr) == 1 &&
      EVP_DigestUpdate(hash.get(), header.data(), header.size()) == 1 &&
      EVP_DigestUpdate(hash.get(), frames.data(), frames.size()) == 1 &&
      EVP_DigestFinal_ex(hash.get(), result.data(), &size) == 1 && size == result.size(),
      "cannot hash journal record");
  return result;
}

namespace {

std::string header(const Commit& entry, std::optional<bool> prefix) {
  auto& data = entry.payload;
  auto size = data.pageSize;
  KJ_REQUIRE(size >= 512 && size <= 65536 && std::has_single_bit(size) &&
      !data.frames.empty() && data.frames.size() % (size + 24) == 0 &&
      (!entry.database.number || !data.alarmDueUnixMs) &&
      (entry.number != 1 || !entry.preChecksum), "invalid journal record");
  auto& object = entry.database.object;
  std::string bytes = std::string(prefix ? "COWPRT01" : "COWOWN01") + object.namespaceId + object.objectId;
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
  KJ_REQUIRE(!prefix || !data.alarmDueUnixMs, "partner record with alarm metadata");
  put(uint8_t(prefix.value_or(data.alarmDueUnixMs.has_value())));
  put(data.alarmDueUnixMs.value_or(0));
  put(uint64_t(data.frames.size()));
  KJ_REQUIRE(bytes.size() == OWNER_HEADER, "journal header size");
  return bytes;
}

}  // namespace

void install(const kj::Directory& directory, const kj::Path& name, const Commit& entry,
    std::optional<bool> prefix, bool create) {
  auto bytes = header(entry, prefix);
  auto& frames = entry.payload.frames;
  auto hash = digest(bytes, frames);
  bool saved = false;
  if (auto prior = read(directory, name, entry.database, entry.shard, entry.term, entry.number,
                        prefix ? &saved : nullptr)) {
    KJ_REQUIRE(header(*prior, prefix ? std::optional(saved) : std::nullopt) == bytes && prior->payload.frames == frames,
        "different record at the same position");
  } else {
    KJ_REQUIRE(create, "missing exposed record");
    auto temp = directory.replaceFile(name, kj::WriteMode::CREATE);
    auto& file = temp->get();
    file.write(0, kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
    file.write(OWNER_HEADER, kj::arrayPtr(frames.data(), frames.size()).asBytes());
    file.write(OWNER_HEADER + frames.size(), kj::arrayPtr(hash.data(), hash.size()));
    file.sync();
    temp->commit();
  }
  directory.sync();
}

std::optional<Commit> read(const kj::Directory& directory, const kj::Path& name, const Database& db,
    uint32_t shard, Term epoch, uint64_t number, bool* prefix) {
  KJ_IF_SOME(file, directory.tryOpenFile(name)) {
    std::string bytes(OWNER_HEADER, 0);
    KJ_REQUIRE(file->read(0, kj::arrayPtr(bytes.data(), bytes.size()).asBytes()) == bytes.size(),
        "short journal header");
    size_t at = 8 + 2 * 64 + 3 * 4 + 2 * 8;
    auto get = [&](size_t n) {
      KJ_REQUIRE(n <= 8 && at + n <= bytes.size());
      uint64_t value = 0;
      for (size_t i = 0; i < n; ++i) value |= uint64_t(uint8_t(bytes[at++])) << (i * 8);
      return value;
    };
    Commit entry{db, shard, epoch, number, get(8), get(8),
        {std::bit_cast<int64_t>(get(8)), uint32_t(get(4)), {}}};
    auto alarm = get(1), due = get(8), size = get(8);
    std::optional<bool> proof;
    if (prefix) proof = bool(alarm);
    else if (alarm) entry.payload.alarmDueUnixMs = due;
    KJ_REQUIRE(at == bytes.size() && file->stat().size == ownerRecordBytes(size),
        "wrong journal record length");
    auto& frames = entry.payload.frames;
    frames.resize(size);
    Digest hash;
    KJ_REQUIRE(file->read(OWNER_HEADER, kj::arrayPtr(frames.data(), frames.size()).asBytes()) == size &&
        file->read(OWNER_HEADER + size, kj::arrayPtr(hash.data(), hash.size())) == hash.size() &&
        header(entry, proof) == bytes && digest(bytes, frames) == hash, "invalid journal entry");
    if (prefix) *prefix = *proof;
    return entry;
  }
  return {};
}

}  // namespace coworkerd::data::journal
