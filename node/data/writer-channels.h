#pragma once

#include "../durable-log-port.h"
#include "../process-pool.h"

namespace coworkerd::data {

// The pool already owns the child end of this socket. The node end
// goes directly to the log thread in the successful spawn turn.
inline ProcessPool::DurableChannel writerChannels(DurableLogPort& port) {
  port.useWriterChannels();
  return {
    .ended = [&port](const std::string& channel) { return port.processEnded(channel); },
    .drain = [&port](const std::string& channel) { return port.drainChannel(channel); },
    .spawned = [&port](const std::string& channel, uint64_t generation, uint32_t pid, kj::OwnFd fd) {
      port.writerStarted(channel, generation, pid, kj::mv(fd));
    }
  };
}

}  // namespace coworkerd::data
