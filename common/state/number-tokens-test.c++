#include "number-tokens.h"

#include <capnp/message.h>
#include <kj/debug.h>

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
}
}  // namespace

int main() {
  try {
    integers();
    tokens();
    return 0;
  } catch (const kj::Exception& e) {
    std::cerr << e.getDescription().cStr() << '\n';
    return 1;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
