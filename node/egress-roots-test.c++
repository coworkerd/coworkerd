#include "egress-roots.h"

#include <kj/debug.h>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>

#include <fcntl.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>

namespace {
using namespace coworkerd;
using namespace coworkerd::egress;
namespace fs = std::filesystem;

std::string certificate(const char* name) {
  EVP_PKEY* key = EVP_EC_gen("P-256");
  X509* one = X509_new();
  ASN1_INTEGER_set(X509_get_serialNumber(one), 1);
  X509_gmtime_adj(X509_getm_notBefore(one), 0);
  X509_gmtime_adj(X509_getm_notAfter(one), 3600);
  X509_set_pubkey(one, key);
  X509_NAME_add_entry_by_txt(X509_get_subject_name(one), "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>(name), -1, -1, 0);
  X509_set_issuer_name(one, X509_get_subject_name(one));
  KJ_REQUIRE(X509_sign(one, key, EVP_sha256()) > 0);
  BIO* out = BIO_new(BIO_s_mem());
  PEM_write_bio_X509(out, one);
  char* data = nullptr;
  const auto size = BIO_get_mem_data(out, &data);
  std::string text(data, size);
  BIO_free(out);
  X509_free(one);
  EVP_PKEY_free(key);
  return text;
}

std::string content(int file) {
  struct stat info;
  KJ_SYSCALL(fstat(file, &info));
  std::string out(static_cast<size_t>(info.st_size), 0);
  KJ_REQUIRE(pread(file, out.data(), out.size(), 0) == info.st_size);
  return out;
}

struct Store {
  Store() {
    auto name = (fs::temp_directory_path() / "roots-test-XXXXXX").string();
    KJ_REQUIRE(mkdtemp(name.data()) != nullptr);
    root = name;
    fs::create_directories(root / "certs");
    setenv(X509_get_default_cert_file_env(), (root / "bundle.pem").c_str(), 1);
    setenv(X509_get_default_cert_dir_env(), (root / "certs").c_str(), 1);
  }
  ~Store() { fs::remove_all(root); }
  void write(const std::string& name, const std::string& text) { std::ofstream(root / name) << text; }
  fs::path root;
};

void set() {
  Store store;
  const auto a = certificate("a"), b = certificate("b"), c = certificate("c");
  store.write("bundle.pem", "# a store's comments\n" + a + b);
  store.write("certs/again.pem", b);
  store.write("certs/broken.pem", "-----BEGIN CERTIFICATE-----\nnothing\n-----END CERTIFICATE-----\n");
  store.write("certs/README", "no certificate");
  store.write("own.pem", c);
  EgressConfig config;
  auto system = collectTrustRoots(config);
  KJ_REQUIRE(system.count == 2 && content(system.file.get()) == a + b, "each certificate once");
  config.caFile = (store.root / "own.pem").string();
  auto both = collectTrustRoots(config);
  KJ_REQUIRE(both.count == 3 && content(both.file.get()) == a + b + c);
  config.systemTrustStore = false;
  auto own = collectTrustRoots(config);
  KJ_REQUIRE(own.count == 1 && content(own.file.get()) == c, "without the system's store only egress.caFile counts");
  config.caFile.clear();
  auto none = collectTrustRoots(config);
  KJ_REQUIRE(none.count == 0 && content(none.file.get()).empty());

  std::ostringstream logs;
  auto* original = std::cout.rdbuf(logs.rdbuf());
  KJ_DEFER(std::cout.rdbuf(original));
  KJ_REQUIRE(handOverTrustRoots(config) != kj::none);
  KJ_REQUIRE(logs.str().find("\"certificates\":0,\"warning\":") != std::string::npos);
  logs.str("");
  config.systemTrustStore = true;
  KJ_REQUIRE(handOverTrustRoots(config) != kj::none);
  KJ_REQUIRE(logs.str() == "[egress] {\"event\":\"trust-roots\",\"certificates\":2}\n");
}

// Whoever holds the descriptor cannot change what the others read.
void sealed() {
  Store store;
  const auto a = certificate("a");
  store.write("bundle.pem", a);
  auto roots = collectTrustRoots({});
  const int file = roots.file.get();
  KJ_REQUIRE((fcntl(file, F_GETFL) & O_ACCMODE) == O_RDONLY && (fcntl(file, F_GETFD) & FD_CLOEXEC));
  KJ_REQUIRE(pwrite(file, "x", 1, 0) == -1 && ftruncate(file, 0) == -1);
#ifdef __linux__
  KJ_REQUIRE(fcntl(file, F_GET_SEALS) == (F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL));
  // Opened again for writing, as a child with /proc could.
  const auto path = "/proc/self/fd/" + std::to_string(file);
  if (kj::OwnFd again{open(path.c_str(), O_RDWR | O_CLOEXEC)}; again.get() >= 0) {
    KJ_REQUIRE(pwrite(again.get(), "x", 1, 0) == -1 && errno == EPERM);
    KJ_REQUIRE(ftruncate(again.get(), 0) == -1 && ftruncate(again.get(), 1 << 20) == -1);
    KJ_REQUIRE(mmap(nullptr, 1, PROT_READ | PROT_WRITE, MAP_SHARED, again.get(), 0) == MAP_FAILED);
  }
#endif
  KJ_REQUIRE(content(file) == a);
}

}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  const std::string mode = argv[1];
  if (mode == "set") set();
  else if (mode == "sealed") sealed();
  else KJ_FAIL_REQUIRE("unknown case", mode.c_str());
}
