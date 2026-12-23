// Standalone U4 measurement. Start with an empty SQLite database and write
// one row per transaction. No fixture data comes from an existing bucket.
#include "ltx.h"
#include <sqlite3.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>

namespace ltx = coworkerd::data::ltx;
using namespace std::string_literals;

int main(int argc, char** argv) try {
  if (argc != 2 || std::filesystem::exists(argv[1])) throw std::runtime_error("need an unused SQLite path");
  sqlite3* db = nullptr;
  if (sqlite3_open(argv[1], &db) != SQLITE_OK) throw std::runtime_error("open SQLite");
  auto exec = [&](const std::string& sql) {
    if (sqlite3_exec(db, sql.c_str(), nullptr, nullptr, nullptr) != SQLITE_OK)
      throw std::runtime_error(sqlite3_errmsg(db));
  };
  exec("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL");
  const auto format = ltx::codec().outputFormat();
  constexpr uint32_t size = 4096;
  uint64_t before = 0;
  std::string replay;
  std::vector<ltx::Metadata> chain;
  for (uint64_t n = 1; n <= 1000; ++n) {
    exec("BEGIN");
    if (n == 1) exec("CREATE TABLE history(seq INTEGER PRIMARY KEY, value TEXT NOT NULL)");
    exec("INSERT INTO history VALUES("s + std::to_string(n) + ",'item-" + std::to_string(n * n + 17) + "')");
    exec("COMMIT; PRAGMA wal_checkpoint(TRUNCATE)");
    std::ifstream input(argv[1], std::ios::binary);
    std::string image(std::istreambuf_iterator<char>(input), {});
    if (image.empty() || image.size() % size || image.size() < replay.size())
      throw std::runtime_error("invalid SQLite image");
    const uint32_t count = image.size() / size;
    auto page = [&](uint32_t i) { return std::string_view(image).substr((i - 1) * size, size); };
    std::vector<uint64_t> sums;
    for (uint32_t i = 1; i <= count; ++i) sums.push_back(ltx::pageChecksum(i, page(i)));
    const auto after = ltx::databaseChecksum(size, sums);
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    std::string encoded;
    ltx::codec().write({format.version, format.flags, size, count, n, n, before, now}, after,
        [&](const ltx::Page& emit) {
          for (uint32_t i = 1; i <= count; ++i) {
            if (i * size > replay.size() || std::string_view(replay).substr((i - 1) * size, size) != page(i))
              emit(i, page(i));
          }
        }, [&](auto bytes) { encoded.append(bytes); });
    replay.resize(image.size());
    chain.push_back(ltx::codec().read(encoded.size(),
        [&](auto at, auto length) { return encoded.substr(at, length); },
        [&](uint32_t i, std::string_view bytes) { replay.replace((i - 1) * size, size, bytes); }));
    if (replay != image || chain.back().header.first != n || chain.back().header.last != n ||
        chain.back().trailer.postChecksum != after) throw std::runtime_error("LTX replay differs from SQLite");
    before = after;
    for (unsigned shift: {24, 16, 8, 0}) std::cout.put(char(encoded.size() >> shift));
    std::cout << encoded;
  }
  if (ltx::checkContiguous(chain) || !std::cout) throw std::runtime_error("incomplete history");
  if (sqlite3_close(db) != SQLITE_OK) throw std::runtime_error("close SQLite");
  std::cerr << "Verified " << chain.size() << " LTX files against all SQLite commits\n";
} catch (...) {
  std::cerr << "Could not generate a verified SQLite history\n";
  return 1;
}
