// Run the same conditional create and read-back as an uploader against
// the fault case's loopback store. The caller observes the wire separately.
#include "object-store.h"

#include <charconv>
#include <iostream>
#include <string>
#include <string_view>

int main(int argc, char** argv) try {
  if (argc != 2) return 2;
  std::string_view text = argv[1];
  unsigned port = 0;
  auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), port);
  if (ec != std::errc{} || end != text.data() + text.size() || !port || port > 65535) return 2;
  auto io = kj::setupAsyncIo();
  coworkerd::ObjectStoreConfig config;
  config.endpoint = "http://127.0.0.1:" + std::to_string(port);
  config.accessKey = config.secretKey = "fixture";
  config.createTimeoutMs = 1000;  // The late create is held until the client retries.
  coworkerd::ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
  auto result = store.create("do/upload", "owner").wait(io.waitScope);
  std::cout << std::boolalpha << R"({"created":)" << result.created << R"(,"status":)" << result.status
            << R"(,"readBack":)" << result.readBack << R"(,"retries":)" << result.retries << "}\n";
  return 0;
} catch (const kj::Exception& error) {
  if (coworkerd::isStorageFailure(error) && coworkerd::isWriteOutcomeUnknown(error)) {
    std::cout << R"({"outcome":"unknown"})" << "\n";
    return 0;
  }
  std::cerr << error.getDescription().cStr() << '\n';
  return 1;
}
