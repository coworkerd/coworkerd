#pragma once

#include "config.h"

#include <kj/io.h>

#include <string>

namespace coworkerd::egress {

// The certificates a child process verifies TLS destinations of raw connections against: the set fetch() uses, which is
// the system's store (the default file and directory of the TLS library, with egress.systemTrustStore) and egress.caFile.
// A child cannot read either itself.
struct TrustRoots {
  // PEM, from offset 0, open for reading only, in memory that nobody can write to any more (elsewhere than on Linux: an
  // unlinked file). Children share the open file, so they read with pread(). Not a file in run/, which every child can
  // write to.
  kj::OwnFd file;
  size_t count = 0;
};
TrustRoots collectTrustRoots(const EgressConfig& config);
// For the start of the node: the same, with a line in its log. None when that fails, which must not stop a node whose
// tenants may never open a raw connection.
kj::Maybe<kj::OwnFd> handOverTrustRoots(const EgressConfig& config);

}  // namespace coworkerd::egress
