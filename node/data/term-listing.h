#pragma once

#include "keys.h"
#include "object-store.h"
#include "state/term-chain.h"

#include <kj/debug.h>

namespace coworkerd::data {

// A suffix beginning at N skips N-1 and N-1.end. The slash follows
// the dot in byte order. Pass StartAfter only on the first page.
template <class Objects, class Progress = ListingProgress>
kj::Promise<state::TermChain> listTerms(Objects& objects, Shard shard, uint64_t first = 1) {
  KJ_REQUIRE(first && first <= UINT32_MAX, "invalid term listing boundary");
  const auto prefix = termsPrefix(shard);
  std::string after;
  if (first > 1) after = key(TermKey{shard, first - 1, TermKey::TERM}) + "/";
  state::TermChain chain;
  chain.number = first - 1;
  Progress progress;
  std::string cursor;
  do {
    auto page = co_await objects.listPage(prefix, 1000, cursor, "", after);
    progress.advance(page.nextToken);
    requireStorage(page.commonPrefixes.empty(), "incomplete term listing");
    for (const auto& item: page.objects) {
      requireStorage(item.key.starts_with(prefix), "foreign term listing entry");
      auto position = state::parseTermPosition(std::string_view(item.key).substr(prefix.size()));
      if (position) chain.observe(*position, item.etag, item.lastModifiedUnixMs);
    }
    cursor = std::move(page.nextToken);
    after.clear();
  } while (!cursor.empty());
  co_return chain;
}

inline bool currentTerm(const state::TermChain& tip, uint64_t number, std::string_view validator) {
  return !tip.damaged && !tip.ended && tip.number == number &&
      !validator.empty() && tip.validator == validator;
}

}  // namespace coworkerd::data
