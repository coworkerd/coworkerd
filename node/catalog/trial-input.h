#pragma once

#include "state/activation-trial.h"

#include <kj/async-io.h>

namespace coworkerd::catalog {

enum class TrialInputError { INVALID, TOO_LARGE };
using TrialInput = std::variant<state::ActivationTrial, TrialInputError>;

// Count LF against the first line. Stop on a full unterminated line
// without waiting for a (possibly much larger) manifest or for EOF.
inline kj::Promise<TrialInput> readTrial(kj::AsyncInputStream& body, uint64_t budget) {
  constexpr auto limit = state::ActivationTrial::HEADER_BYTES;
  std::array<char, limit> buffer;
  std::string bytes;
  size_t header = 0;
  for (;;) {
    auto count = co_await body.tryRead(buffer.data(), 1, header ? buffer.size() : limit - bytes.size());
    if (!count) break;
    auto offset = bytes.size();
    bytes.append(buffer.data(), count);
    if (!header) {
      auto lf = bytes.find('\n', offset);
      if (lf == bytes.npos) {
        if (bytes.size() == limit) co_return TrialInputError::TOO_LARGE;
        continue;
      }
      header = lf + 1;
    }
    if (bytes.size() - header > budget) co_return TrialInputError::TOO_LARGE;
  }
  try {
    co_return state::ActivationTrial::decode(bytes, budget);
  } catch (const kj::Exception&) {
  } catch (const std::exception&) {}
  co_return TrialInputError::INVALID;
}

}  // namespace coworkerd::catalog
