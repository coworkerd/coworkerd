#pragma once

#include <kj/debug.h>
#include <kj/filesystem.h>
#include <kj/io.h>

#include <algorithm>
#include <chrono>
#include <fcntl.h>
#include <filesystem>
#include <format>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

namespace coworkerd::data {

// Keep a second name for each immutable journal record. Sync the names
// before saving the receipt that authorizes trim, including on restart.
class SettlementLinks {
public:
  using Day = std::chrono::sys_days;
  static Day today() {
    return std::chrono::floor<std::chrono::days>(std::chrono::system_clock::now());
  }

  SettlementLinks(const kj::Directory& stack, const char* name, Day date = today())
      : stack(stack), path(std::string(name) + "/" + dayName(date)), archive(open(stack, name)),
        folder(open(*archive, dayName(date).c_str())) {}

  void add(const kj::Directory& source, kj::PathPtr file) const {
    KJ_REQUIRE(file.size() == 1, "expected a local record name");
    auto name = file.toString();
    int from = KJ_REQUIRE_NONNULL(source.getFd());
    int to = KJ_REQUIRE_NONNULL(folder->getFd());
    struct stat original, link;
    KJ_SYSCALL(::fstatat(from, name.cStr(), &original, AT_SYMLINK_NOFOLLOW));
    KJ_REQUIRE(S_ISREG(original.st_mode), "not a regular journal record");
    if (::linkat(from, name.cStr(), to, name.cStr(), 0) != 0) {
      // A retry after an interrupted sync may find its own link.
      KJ_REQUIRE(errno == EEXIST, "cannot link superseded record", errno);
      KJ_SYSCALL(::fstatat(to, name.cStr(), &link, AT_SYMLINK_NOFOLLOW));
      KJ_REQUIRE(original.st_dev == link.st_dev && original.st_ino == link.st_ino,
          "different archived record");
    }
  }

  std::string sync() const {
    folder->sync();
    archive->sync();
    stack.sync();
    return path;
  }

  // Only the startup caller expires links. Report one warning if this
  // fails and continue startup without consulting the archive again.
  static void expire(const std::filesystem::path& stack, const char* name, Day now = today()) {
    namespace fs = std::filesystem;
    auto root = stack / name;
    auto status = fs::symlink_status(root);
    if (!fs::exists(status)) return;
    KJ_REQUIRE(fs::is_directory(status), "invalid settlement archive");
    // A hard link keeps the original mtime. Give even the last link of
    // a UTC day seven full days before removing that day's directory.
    auto keep = dayName(now - std::chrono::days(7));
    for (auto& entry: fs::directory_iterator(root)) {
      auto day = entry.path().filename().string();
      if (day.size() != 10 || day >= keep || day[4] != '-' || day[7] != '-' ||
          !fs::is_directory(entry.symlink_status())) continue;
      day.erase(7, 1);
      day.erase(4, 1);
      if (!std::ranges::all_of(day, [](char c) { return c >= '0' && c <= '9'; })) continue;
      auto date = std::chrono::year(std::stoi(day.substr(0, 4))) /
          std::stoi(day.substr(4, 2)) / std::stoi(day.substr(6));
      if (date.ok()) fs::remove_all(entry.path());
    }
  }

private:
  const kj::Directory& stack;
  std::string path;
  kj::Own<const kj::Directory> archive, folder;

  static std::string dayName(Day day) {
    auto date = std::chrono::year_month_day(day);
    return std::format("{:04}-{:02}-{:02}", int(date.year()), unsigned(date.month()), unsigned(date.day()));
  }

  static kj::Own<const kj::Directory> open(const kj::Directory& parent, const char* name) {
    int fd = KJ_REQUIRE_NONNULL(parent.getFd());
    if (::mkdirat(fd, name, 0700) != 0) {
      KJ_REQUIRE(errno == EEXIST, "cannot create settlement archive", errno);
    }
    return kj::newDiskDirectory(KJ_SYSCALL_FD(::openat(fd, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW)));
  }
};

}  // namespace coworkerd::data
