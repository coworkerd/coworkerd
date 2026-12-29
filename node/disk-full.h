#pragma once

#include <kj/exception.h>
#include <kj/string.h>

#include <cerrno>
#include <cstring>

namespace coworkerd {

inline bool diskFull(int error) { return error == ENOSPC || error == EDQUOT; }

// An exception of a system call carries the system's own words.
inline bool diskFull(const kj::Exception& error) {
  auto text = error.getDescription();
  return text.contains(::strerror(ENOSPC)) || text.contains(::strerror(EDQUOT));
}

}  // namespace coworkerd
