#include "number-tokens.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <iostream>
#include <stdexcept>
#include <string>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

void integers() {
  for (auto one : {"1", "1.0", "1e0", "1E+0", "10e-1", "0.1e1", "100e-2", "0.001e3"}) check(exactInteger(one) == 1, one);
  for (auto zero : {"0", "-0", "0.0", "-0.0e-5", "0e99999999999999999999"}) check(exactInteger(zero) == 0, zero);
  check(exactInteger("9007199254740993") == (uint64_t{1} << 53) + 1, "above 2^53");
  check(exactInteger("1e19") == 10000000000000000000u, "power of ten");
  check(exactInteger("18446744073709551615") == UINT64_MAX && exactInteger("1.8446744073709551615e19") == UINT64_MAX,
      "largest value");
  // A long mantissa and an exponent that undoes it.
  auto zeros = std::string(400, '0');
  check(exactInteger("1" + zeros + "e-400") == 1 && exactInteger("0." + zeros + "1e401") == 1 &&
      exactInteger("123" + zeros + "e-400") == 123 && !exactInteger("1" + zeros + "1e-401") &&
      exactInteger("1.8446744073709551615" + zeros + "e19") == UINT64_MAX, "long mantissa");
  check(exactInteger("1" + zeros + "e-399") == 10 && !exactInteger("1" + zeros + "e-401") &&
      !exactInteger("0." + zeros + "1e400"), "long mantissa off by one");
  for (auto later : {"2", "2.0", "18446744073709551616", "1e400", "0.5e1"}) check(positiveInteger(later), later);
  for (auto other : {"0", "-0", "-2", "1.5", "1e-400", "1.", "01", "x"}) check(!positiveInteger(other), other);
  check(jsonNumber("-0.5e+3") && !jsonNumber("1.") && !jsonNumber("01") && !jsonNumber("+1") && !jsonNumber("1e"),
      "number grammar");
  for (auto none : {"1.00000000000000001", "0.99999999999999999", "18446744073709551616", "1.8446744073709551616e19",
           "2e19", "1e20", "1e99999999999999999999", "1e-99999999999999999999", "-1", "1e-1", "1e-400", "1.", ".5", "01", "+1", "1e", "1e+",
           "1x", "-", ""}) {
    check(!exactInteger(none), none);
  }
}

// Strings and nested values hold digits too. Each number keeps its own
// token, even where equal values are spelled differently.
void tokens() {
  std::string text = R"({"a\"1":[1.0,{"b":"2,\\"},-0,1e0],"c":10e-1,"d":1})";
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.data(), text.size()), root);
  NumberTokens tokens(text, root.asReader());
  auto object = root.asReader().getObject();
  auto list = object[0].getValue().getArray();
  check(tokens(list[0]) == "1.0" && tokens(list[2]) == "-0" && tokens(list[3]) == "1e0" &&
      tokens(object[1].getValue()) == "10e-1" && tokens(object[2].getValue()) == "1", "token of each number");
  bool refused = false;
  try {
    tokens(list[1]);
  } catch (const kj::Exception&) {
    refused = true;
  }
  check(refused, "token of an object");
  // A lookup of an earlier number indexes all numbers.
  check(tokens(object[2].getValue()) == "1" && tokens(list[3]) == "1e0" && tokens(list[0]) == "1.0" &&
      tokens(object[1].getValue()) == "10e-1", "indexed tokens");

  // A number of another message is not in this value, even at the same
  // position and value.
  capnp::MallocMessageBuilder other;
  auto copy = other.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.data(), text.size()), copy);
  auto foreign = copy.asReader().getObject()[2].getValue();
  for (bool indexed : {false, true}) {
    NumberTokens fresh(text, root.asReader());
    if (indexed) {
      fresh(list[2]);
      fresh(list[0]);
    }
    refused = false;
    try {
      fresh(foreign);
    } catch (const kj::Exception&) {
      refused = true;
    }
    check(refused, "token of another message");
  }
}

capnp::MallocMessageBuilder& decoded(std::string_view text, capnp::MallocMessageBuilder& message) {
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.data(), text.size()), message.initRoot<json::Json>());
  return message;
}

// Every order of nested numbers around "format" finds the format's token,
// by a first lookup and by the index.
void orders() {
  std::vector<std::string> members = {R"("format":1.0e0)", R"("a":[2,{"format":3}])", R"("b":{"c":[4e0,[5]]})",
      R"("d":"6,\"format\":7")", R"("e":-0.5)"};
  std::sort(members.begin(), members.end());
  unsigned count = 0;
  do {
    std::string text = "{";
    for (auto& member : members) text += (text.size() > 1 ? "," : "") + member;
    text += '}';
    capnp::MallocMessageBuilder message;
    auto root = decoded(text, message).getRoot<json::Json>().asReader();
    std::vector<std::pair<json::Json::Reader, std::string_view>> wanted = {
        {json::field(root, "format"), "1.0e0"}, {json::field(root, "e"), "-0.5"},
        {json::field(json::field(root, "a").getArray()[1], "format"), "3"}};
    // Every lookup order: resumed walks, and an index after an earlier number.
    std::vector<size_t> order = {0, 1, 2};
    do {
      NumberTokens tokens(text, root);
      for (auto i : order) check(tokens(wanted[i].first) == wanted[i].second, "format among nested numbers");
    } while (std::next_permutation(order.begin(), order.end()));
    ++count;
  } while (std::next_permutation(members.begin(), members.end()));
  check(count == 120, "all orders");
}

// Every number is JSON, read or not; the decoder alone accepts "1.".
void grammar() {
  for (auto text : {R"({"a":1.,"format":1})", R"({"a":[01],"format":1})", R"({"format":1,"a":{"b":-.5}})"}) {
    bool refused = false;
    try {
      capnp::MallocMessageBuilder message;
      auto root = decoded(text, message).getRoot<json::Json>().asReader();
      NumberTokens tokens(text, root);
    } catch (const kj::Exception&) {
      refused = true;
    }
    check(refused, text);
  }
}
}  // namespace

int main() {
  try {
    integers();
    tokens();
    orders();
    grammar();
    return 0;
  } catch (const kj::Exception& e) {
    std::cerr << e.getDescription().cStr() << '\n';
    return 1;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
