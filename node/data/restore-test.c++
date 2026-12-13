#include "restore.h"

#include <algorithm>
#include <array>
#include <stdexcept>

namespace {
using namespace coworkerd::data;

void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

const Database database{{"source", "object"}, 0};

void pageOrders() {
  const std::array<KeptFile, 4> files{{
    {{File::SNAPSHOT, 1, 3, {1, 1}}, 100, 31},
    {{File::SMALL_LOG, 4, 5, {1, 1}}, 100, 51},
    {{File::CUT, 6, 6, {1, 2}}, 0, 0},
    {{File::MERGED_LOG, 6, 9, {1, 2}}, 200, 91},
  }};
  std::array order{0, 1, 2, 3};
  do {
    const std::array ordered{files[order[0]], files[order[1]], files[order[2]], files[order[3]]};
    for (size_t split = 0; split <= ordered.size(); ++split) {
      auto at = [&](int64_t time) {
        auto page = std::span(ordered);
        auto best = restorePoint(database, page.first(split), time, std::nullopt);
        return restorePoint(database, page.subspan(split), time, best);
      };
      check(!at(99), "no file ended before the first commit");
      for (auto time : {100, 101, 199}) {
        auto point = at(time);
        check(point && point->database == database && point->through == 5 && point->checksum == 51,
            "choose the last commit at the boundary without interpolating a merged log");
      }
      auto end = at(200);
      check(end && end->through == 9 && end->checksum == 91, "include the merged file at its end time");
    }
  } while (std::next_permutation(order.begin(), order.end()));

  auto snapshot = restorePoint(database, std::span(files).first(1), 100, std::nullopt);
  check(snapshot && snapshot->through == 3 && snapshot->checksum == 31, "snapshot alone is a restore point");
  try {
    restorePoint(Database{database.object, 1}, {}, 100, snapshot);
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("carried a bookmark into another database");
}
}  // namespace

int main() {
  pageOrders();
}
