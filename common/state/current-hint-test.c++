#include "current-hint.h"

#include "keys.h"
#include <stdexcept>

namespace {
using namespace coworkerd::state;

void check(bool ok, const std::string& message) {
  if (!ok) throw std::runtime_error(message);
}

void hints() {
  check(encodeCurrentHint(7) == R"({"format":2,"sequence":7})", "wrong hostname encoding");
  for (uint64_t n: {uint64_t(0), MAX_COUNTER + 1}) {
    bool rejected = false;
    try {
      encodeCurrentHint(n);
    } catch (const std::invalid_argument&) {
      rejected = true;
    }
    check(rejected, "encoded invalid sequence");
  }
  for (auto n: {uint64_t(1), MAX_COUNTER})
    check(decodeCurrentHint(encodeCurrentHint(n)) == n, "lost hint position");
  for (auto invalid: {"", "0", "01", "+1", "-1", "1.00000000000000001", "10000000000", R"("1")"}) {
    auto bytes = encodeCurrentHint(7);
    bytes.replace(bytes.find('7'), 1, invalid);
    check(!decodeCurrentHint(bytes), "invalid position " + bytes);
  }
  for (std::string version: {"2", "2.0", "2e0", "20E-1", "0.00200e+3", "20000e-0004", "2e-0"}) {
    auto bytes = R"({"x":[{"format":1}],"x":"\":{}","sequence":7,"f\u006frmat": )" + version + " }";
    check(decodeCurrentHint(bytes) == 7, "wrong numeric version or ignored field " + version);
  }
  for (std::string version: {"2.00000000000000001", "1.99999999999999999", "20", "0.1", "0", "-1", "1",
      "1e9999999999999999999999", "1e-1", "\"1\"", "true", "null", "[]", "{}", "1.", "01"}) {
    auto bytes = R"({"format":)" + version + R"(,"sequence":1})";
    check(!decodeCurrentHint(bytes), "accepted version " + version);
  }
  check(decodeCurrentHint(R"({"sequence":2,"format":2,"q":0,"q":1})") == 2, "unknown duplicates");
  check(decodeCurrentHint(R"({"q":[1e400,"\n\"1."],"sequence":2,"format":200e-2})") == 2,
      "ignored value displaced the version token");
  check(!decodeCurrentHint(R"({"q":[1],"sequence":2,"format":2.00000000000000001})"),
      "borrowed a nested version");
  check(!decodeCurrentHint(R"({"format":2,"sequence":2,"q":[0.]})"),
      "malformed number in ignored field");
  check(!decodeCurrentHint("{\"format\":2,\"sequence\":2,\"q\":\"\n\"}"),
      "literal control in ignored string");
  for (std::string bad: {R"({"format":2,"sequence":2,"sequence":2})", R"({"rev":2})",
      R"({"format":2,"sequence":2,"for\u006dat":2})", R"({"format":2,"sequence":"2"})",
      R"({"sequence":2})", R"({"format":2})", R"({"format":2,"sequence":2}!)", "[]", "{"}) {
    check(!decodeCurrentHint(bad), "accepted unusable hint " + bad);
  }
  auto body = encodeCurrentHint(1);
  check(!decodeCurrentHint(body + '\0' + body), "ignored trailing bytes");
  check(!decodeCurrentHint(R"({"format":2,"sequence":1,"sequenc\u0065":1})"), "escaped duplicate");
}
}  // namespace

int main() {
  hints();
}
