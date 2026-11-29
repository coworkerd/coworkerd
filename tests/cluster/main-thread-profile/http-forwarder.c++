#include <kj/async-io.h>
#include <kj/compat/http.h>

#ifdef __linux__
#include <arpa/inet.h>
#include <barrier>
#include <charconv>
#include <cstdio>
#include <pthread.h>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <thread>
#include <vector>
#endif

namespace {
void forward(const char* listenAddress, const char* upstreamAddress
#ifdef __linux__
    , int socket = -1, std::barrier<>* ready = nullptr
#endif
) {
  auto io = kj::setupAsyncIo();
  auto& network = io.provider->getNetwork();
#ifdef __linux__
  auto listener = socket >= 0
      ? io.lowLevelProvider->wrapListenSocketFd(socket, kj::LowLevelAsyncIoProvider::TAKE_OWNERSHIP)
      : network.parseAddress(listenAddress).wait(io.waitScope)->listen();
#else
  auto listener = network.parseAddress(listenAddress).wait(io.waitScope)->listen();
#endif
  auto upstream = network.parseAddress(upstreamAddress).wait(io.waitScope);
  auto headers = kj::HttpHeaderTable::Builder().build();
  auto& timer = io.provider->getTimer();
  auto client = kj::newHttpClient(timer, *headers, *upstream);
  auto service = kj::newHttpService(*client);
  kj::HttpServer server(timer, *headers, *service);
#ifdef __linux__
  if (ready != nullptr) ready->arrive_and_wait();
#endif
  server.listenHttp(*listener).wait(io.waitScope);
}

#ifdef __linux__
unsigned parseUnsigned(std::string_view text) {
  unsigned value = 0;
  const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
  KJ_REQUIRE(error == std::errc() && end == text.data() + text.size(), "invalid unsigned integer");
  return value;
}

int reusePortListener(unsigned port) {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(port);
  int fd;
  KJ_SYSCALL(fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
  const int enable = 1;
  KJ_SYSCALL(::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &enable, sizeof(enable)));
  KJ_SYSCALL(::bind(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)));
  KJ_SYSCALL(::listen(fd, SOMAXCONN));
  return fd;
}
#endif
}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 3 || argc == 4,
      "usage: coworkerd-bench-http-forwarder <listen-address> <upstream-address> [threads]");
  if (argc == 3) {
    forward(argv[1], argv[2]);
    return 0;
  }
#ifdef __linux__
  const auto count = parseUnsigned(argv[3]);
  KJ_REQUIRE(count == 1 || count == 2 || count == 4, "the benchmark uses one, two or four threads");
  constexpr std::string_view loopback = "127.0.0.1:";
  const std::string_view address = argv[1];
  KJ_REQUIRE(address.starts_with(loopback), "threaded benchmark listens on IPv4 loopback");
  const auto port = parseUnsigned(address.substr(loopback.size()));
  KJ_REQUIRE(port > 0 && port <= 65535, "invalid listener port");
  std::barrier ready(count + 1);
  std::vector<std::thread> workers;
  for (unsigned i = 0; i < count; ++i) {
    const int fd = reusePortListener(port);
    workers.emplace_back([fd, i, &ready, upstream = argv[2]] {
      const auto name = "forward-" + std::to_string(i);
      KJ_REQUIRE(pthread_setname_np(pthread_self(), name.c_str()) == 0);
      forward(nullptr, upstream, fd, &ready);
    });
  }
  ready.arrive_and_wait();
  std::puts("READY");
  std::fflush(stdout);
  for (auto& worker : workers) worker.join();
#else
  KJ_FAIL_REQUIRE("the multi-loop benchmark requires Linux SO_REUSEPORT");
#endif
}
