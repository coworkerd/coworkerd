#include "current-hint.h"

#include <stdexcept>

namespace {
using namespace coworkerd::state;
constexpr auto tenant = CurrentHint::TENANT, host = CurrentHint::HOSTNAME;

void check(bool ok, const std::string& message) {
  if (!ok) throw std::runtime_error(message);
}

void hints() {
  check(encodeCurrentHint(tenant, 7) == R"({"format":2,"revision":"7"})", "wrong tenant encoding");
  check(encodeCurrentHint(host, 7) == R"({"format":2,"sequence":"7"})", "wrong hostname encoding");
  for (auto kind: {tenant, host}) {
    bool rejected = false;
    try {
      encodeCurrentHint(kind, 0);
    } catch (const std::invalid_argument&) {
      rejected = true;
    }
    check(rejected, "encoded zero");
    for (uint64_t n: {uint64_t(1), uint64_t(9007199254740993ull), uint64_t(UINT64_MAX)}) {
      auto bytes = encodeCurrentHint(kind, n);
      check(decodeCurrentHint(kind, bytes) == n, "lost hint position");
      check(!decodeCurrentHint(kind == host ? tenant : host, bytes), "wrong hint kind");
    }
    for (auto invalid: {"", "0", "01", "+1", "-1", "1e0", "1 ", "18446744073709551616", "1\\u0000"}) {
      auto bytes = encodeCurrentHint(kind, 7);
      bytes.replace(bytes.find('7'), 1, invalid);
      check(!decodeCurrentHint(kind, bytes), "invalid position " + bytes);
    }
  }
  for (std::string version: {"2", "2.0", "2e0", "20E-1", "0.00200e+3", "20000e-0004", "2e-0"}) {
    auto bytes = R"({"x":[{"format":1}],"x":"\":{}","revision":"\u0037","f\u006frmat": )" + version + " }";
    check(decodeCurrentHint(tenant, bytes) == 7, "wrong numeric version or ignored field " + version);
  }
  for (std::string version: {"2.00000000000000001", "1.99999999999999999", "20", "0.1", "0", "-1", "1",
      "1e9999999999999999999999", "1e-1", "\"1\"", "true", "null", "[]", "{}", "1.", "01"}) {
    auto bytes = R"({"format":)" + version + R"(,"sequence":"1"})";
    check(!decodeCurrentHint(host, bytes), "accepted version " + version);
  }
  check(decodeCurrentHint(host, R"({"sequence":"2","format":2,"q":0,"q":1})") == 2, "unknown duplicates");
  check(decodeCurrentHint(host, R"({"q":[1e400,"\n\"1."],"sequence":"2","format":200e-2})") == 2,
      "ignored value displaced the version token");
  check(!decodeCurrentHint(host, R"({"q":[1],"sequence":"2","format":2.00000000000000001})"),
      "borrowed a nested version");
  check(!decodeCurrentHint(host, R"({"format":2,"sequence":"2","q":[0.]})"),
      "malformed number in ignored field");
  check(!decodeCurrentHint(host, "{\"format\":2,\"sequence\":\"2\",\"q\":\"\n\"}"),
      "literal control in ignored string");
  for (std::string bad: {R"({"format":2,"sequence":"2","sequence":"2"})", R"({"rev":2})",
      R"({"format":2,"sequence":"2","for\u006dat":1})", R"({"format":2,"sequence":2})",
      R"({"sequence":"2"})", R"({"format":2})", R"({"format":2,"sequence":"2"}!)", "[]", "{"}) {
    check(!decodeCurrentHint(host, bad), "accepted unusable hint " + bad);
  }
  auto body = encodeCurrentHint(tenant, 1);
  check(!decodeCurrentHint(tenant, body + '\0' + body), "ignored trailing bytes");
  check(!decodeCurrentHint(tenant, R"({"format":2,"revision":"1","revisio\u006e":"1"})"), "escaped duplicate");
}
}  // namespace

int main() {
  hints();
}
