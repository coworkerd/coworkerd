#pragma once

#include <kj/filesystem.h>
#include <mutex>

namespace coworkerd::data {

// KJ 59cc025f uses one unsynchronized counter in createNamedTemporary,
// even across different directories. Share one lock across translation
// units, but never keep it while filling or syncing a file.
inline std::mutex temporaryNameMutex;

class FileReplacement {
public:
  FileReplacement(const kj::Directory& directory, kj::PathPtr path, kj::WriteMode mode) {
    std::lock_guard lock(temporaryNameMutex);
    replacement = directory.replaceFile(path, mode);
  }

  const kj::File& get() { return replacement->get(); }

  void commit() {
    // KJ's rename fallback can allocate another name to move a conflicting
    // entry out of the way.
    std::lock_guard lock(temporaryNameMutex);
    replacement->commit();
  }

private:
  kj::Own<kj::Directory::Replacer<kj::File>> replacement;
};

inline kj::Own<const kj::File> temporaryFile(const kj::Directory& directory) {
  // Without O_TMPFILE, KJ creates a named file and immediately unlinks it.
  std::lock_guard lock(temporaryNameMutex);
  return directory.createTemporary();
}

}  // namespace coworkerd::data
