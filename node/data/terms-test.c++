#include "terms.h"

#include <kj/debug.h>

#include <algorithm>
#include <bit>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>

namespace {
using namespace coworkerd::data;
using Strings = std::vector<std::string>;
constexpr uint64_t FORMAT = 7;  // test bucket
const Shard SHARD{std::string(64, 'a'), 4};
const Member A{"a", 1}, B{"b", 2}, C{"c", 3}, D{"d", 4}, E{"e", 5};
const std::vector<Member> members{A, B, C, D, E};

void check(bool ok, const char* context) {
  if (!ok) throw std::runtime_error(context);
}

template <typename F>
void invalid(F attempt) {
  try {
    attempt();
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("accepted an invalid term or quorum");
}

TermRecord proposal(Member owner, Strings partners = {}, const TermRecord* old = nullptr) {
  auto count = quorum(partners.size() + 1, partners.size()).confirmations;
  return {SHARD, old ? old->number + 1 : 1, owner, "instance", std::string(32, owner.nodeId.front()),
      "takeover", 1234567890123, old ? std::optional(old->owner) : std::nullopt,
      old ? old->number : 0, std::move(partners), count};
}

std::string replace(std::string s, std::string_view from, std::string_view to) {
  return s.replace(s.find(from), from.size(), to);
}

void codecs() {
  auto first = proposal(A);
  auto term = proposal(B, {"a", "c", "d"}, &first);
  term.reason = "owner \"left\"\n";
  term.owner.nodeEpoch = UINT64_MAX;
  term.number = UINT64_MAX;
  term.previousTerm = UINT64_MAX - 1;
  auto bytes = encodeTerm(term, FORMAT);
  check(bytes == encodeTerm(term, FORMAT) && bytes.find("dataEpoch") == std::string::npos, "unstable term");
  check(decodeTerm(bytes, FORMAT) == term && decodeTerm(encodeTerm(first, FORMAT), FORMAT) == first, "term");
  check(decodeTerm(replace(bytes, "{", R"({"future":[1],)"), FORMAT) == term, "future field");
  check(!decodeTerm(bytes, FORMAT + 1), "term format");
  term.nonce[0] = '0';
  check(encodeTerm(term, FORMAT) != bytes, "two different proposals have equal bytes");
  check(!decodeTerm(replace(bytes, R"(["a","c","d"])", R"(["a","a","d"])"), FORMAT), "duplicate partner");
  check(!decodeTerm(replace(bytes, R"(["a","c","d"])", R"(["a","b","d"])"), FORMAT), "owner partner");
  check(!decodeTerm(replace(bytes, R"("confirmations":2)", R"("confirmations":1.5)"), FORMAT), "fraction");
  check(!decodeTerm(replace(bytes, R"("shard":4)", R"("shard":4294967296)"), FORMAT), "shard overflow");
  check(!decodeTerm(replace(bytes, "18446744073709551615", "18446744073709551616"), FORMAT), "epoch overflow");
  check(!decodeTerm(replace(bytes, "18446744073709551614", "1"), FORMAT), "wrong predecessor");
  check(!decodeTerm(replace(bytes, std::string(32, 'b'), "bad"), FORMAT), "invalid nonce");
  term.confirmations = 0;
  invalid([&] { encodeTerm(term, FORMAT); });
  term.confirmations = 4;
  invalid([&] { encodeTerm(term, FORMAT); });
  for (auto value : {Start::OPEN, Start::VOID}) {
    auto start = encodeStart(value, FORMAT);
    check(decodeStart(replace(start, "{", R"({"more":false,)"), FORMAT) == value, "start");
    check(!decodeStart(start, FORMAT + 1), "start format");
  }
  check(!decodeStart(R"({"format":7,"start":"OPEN"})", FORMAT) &&
      !decodeStart(R"({"format":7,"start":"void","start":"open"})", FORMAT), "invalid start");
  auto release = encodeRelease({SHARD, term.number, term.owner}, FORMAT);
  auto back = decodeRelease(replace(release, "{", R"({"extra":1,)"), FORMAT);
  check(back && back->shard == SHARD && back->number == term.number && back->owner == term.owner, "release");
  check(!decodeRelease(release, FORMAT + 1) && !decodeRelease(replace(release, "\"b\"", "\"..\""), FORMAT),
      "invalid release");
  auto path = epochsPrefix(SHARD) + "00000000000000af";
  check(key(EpochKey{SHARD, 175, EpochKey::TERM}) == path &&
      key(EpochKey{SHARD, 175, EpochKey::START}) == path + ".start" &&
      key(EpochKey{SHARD, 175, EpochKey::RELEASED}) == path + ".released", "epoch keys");
}

void policy() {
  for (uint32_t n = 1; n <= 10; ++n) {
    auto q = quorum(n);
    check(q.partners == std::min(n - 1, 3u) && q.confirmations == (q.partners + 1) / 2, "defaults");
    q = quorum(n, 10);
    check(q.partners == n - 1 && q.confirmations == n / 2, "partner override");
    check(answersNeeded(q) == (n == 1 ? 0 : n - n / 2), "answer threshold");
  }
  check(answersNeeded(quorum(7, 5, 4)) == 2, "confirmation override");
  invalid([] { quorum(0); });
  invalid([] { quorum(3, 2, 3); });
  invalid([] { quorum(3, 2, 0); });
  std::vector<Connection> links{{"b", false, false, 101}, {"c", true, true, 0}};
  check(choosePartners(members, "a", links, 3) == Strings{"d", "e"}, "exclude unreachable and departing");
  check(choosePartners(members, "b", {}, 2) == Strings{"a", "c"}, "fixed order");
  Strings order{"e", "a", "c", "b", "d"};
  check(successor(order, "c", members) == B && successor(order, "d", members) == E &&
      successor(order, "a", std::vector{D, E}) == D && !successor(order, "d", std::vector{D}), "successor");

  auto term = proposal(A, {"b", "c", "d"});
  auto decide = [&](bool pending) { return partnerChange(term, members, links, pending, 100); };
  links.resize(1);
  check(decide(true) == PartnerChange::KEEP, "one silent partner is dispensable");
  links.push_back({"c", false, false, 100});
  check(decide(true) == PartnerChange::KEEP, "silence must exceed the window");
  links[1].unchangedMs++;
  check(decide(false) == PartnerChange::KEEP && decide(true) == PartnerChange::REPLACE, "pending writes");
  term = proposal(A, {"c"});
  links[1] = {"c", true, true, 0};
  check(decide(false) == PartnerChange::REPLACE, "announced stop");
  term = proposal(A, {"c", "d", "e"});
  links[1].announcedStop = false;
  links[0] = {"b", true, false, 99};
  check(decide(true) == PartnerChange::KEEP, "early return");
  links[0].unchangedMs++;
  check(decide(false) == PartnerChange::READMIT, "stable return");
}
}  // namespace

int main() {
  try {
    codecs();
    policy();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
