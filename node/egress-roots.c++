// The trust roots for the child processes: see egress-roots.h.
#include "egress-roots.h"
#include "support.h"

#include <kj/debug.h>
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>

#include <fcntl.h>
#ifdef __linux__
#include <sys/mman.h>
#endif
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <set>
#include <sstream>
#include <vector>

namespace coworkerd::egress {
namespace {
namespace fs = std::filesystem;

struct Collected {
  std::string pem;
  std::set<std::string> known;  // digests: a store's directory often holds the certificates of its file again
};

// Every certificate of a PEM file. What is no certificate is left out, as the TLS library does with a store.
void add(Collected& out, const std::string& text) {
  std::unique_ptr<BIO, decltype(&BIO_free)> in(BIO_new_mem_buf(text.data(), static_cast<int>(text.size())), BIO_free);
  while (true) {
    // Also takes "TRUSTED CERTIFICATE"; written below without its trust settings, which other libraries cannot read.
    std::unique_ptr<X509, decltype(&X509_free)> one(PEM_read_bio_X509_AUX(in.get(), nullptr, nullptr, nullptr), X509_free);
    if (!one) break;
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned size = 0;
    if (X509_digest(one.get(), EVP_sha256(), digest, &size) != 1) continue;
    if (!out.known.emplace(reinterpret_cast<const char*>(digest), size).second) continue;
    std::unique_ptr<BIO, decltype(&BIO_free)> written(BIO_new(BIO_s_mem()), BIO_free);
    KJ_REQUIRE(PEM_write_bio_X509(written.get(), one.get()) == 1, "cannot write a trust root");
    char* data = nullptr;
    const auto length = BIO_get_mem_data(written.get(), &data);
    out.pem.append(data, length);
  }
  ERR_clear_error();
}

std::string content(const fs::path& path) {
  std::ifstream input(path, std::ios::binary);
  std::ostringstream text;
  if (input.good()) text << input.rdbuf();
  return text.str();
}

void fill(int file, const std::string& text) {
  for (size_t at = 0; at < text.size();) {
    ssize_t size;
    KJ_SYSCALL(size = pwrite(file, text.data() + at, text.size() - at, static_cast<off_t>(at)));
    at += static_cast<size_t>(size);
  }
}

#ifdef __linux__
// A child could open the descriptor for writing again through /proc, read-only or not, and so give the next one roots of
// its own. The seals hold for the file, however it is opened.
kj::OwnFd readOnly(const std::string& text) {
  kj::OwnFd file = KJ_SYSCALL_FD(memfd_create("coworkerd-egress-roots", MFD_CLOEXEC | MFD_ALLOW_SEALING));
  fill(file.get(), text);
  KJ_SYSCALL(fcntl(file.get(), F_ADD_SEALS, F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL));
  return KJ_SYSCALL_FD(open(kj::str("/proc/self/fd/", file.get()).cStr(), O_RDONLY | O_CLOEXEC));
}
#else
kj::OwnFd readOnly(const std::string& text) {
  auto path = (fs::temp_directory_path() / "coworkerd-egress-roots-XXXXXX").string();
  kj::OwnFd writer = KJ_SYSCALL_FD(mkostemp(path.data(), O_CLOEXEC));
  kj::OwnFd file = KJ_SYSCALL_FD(open(path.c_str(), O_RDONLY | O_CLOEXEC));
  KJ_SYSCALL(unlink(path.c_str()));
  fill(writer.get(), text);
  return file;
}
#endif

}  // namespace

TrustRoots collectTrustRoots(const EgressConfig& config) {
  Collected out;
  if (config.systemTrustStore) {
    const auto place = [](const char* variable, const char* standard) -> std::string {
      const char* given = std::getenv(variable);
      return given != nullptr ? given : standard;
    };
    if (const auto file = place(X509_get_default_cert_file_env(), X509_get_default_cert_file()); !file.empty())
      add(out, content(file));
    std::error_code error;
    for (const auto& entry : fs::directory_iterator(place(X509_get_default_cert_dir_env(), X509_get_default_cert_dir()), error)) {
      if (entry.is_regular_file(error)) add(out, content(entry.path()));
    }
  }
  // Its presence and form were checked where fetch() reads it.
  if (!config.caFile.empty()) add(out, content(config.caFile));
  return {readOnly(out.pem), out.known.size()};
}

kj::Maybe<kj::OwnFd> handOverTrustRoots(const EgressConfig& config) {
  kj::Maybe<kj::OwnFd> file;
  size_t count = 0;
  std::string problem;
  KJ_IF_SOME(error, kj::runCatchingExceptions([&] {
    auto roots = collectTrustRoots(config);
    count = roots.count;
    file = kj::mv(roots.file);
  })) problem = error.getDescription().cStr();
  if (problem.empty() && count == 0) problem = "the system's store and egress.caFile hold no certificate";
  std::cout << "[egress] {\"event\":\"trust-roots\",\"certificates\":" << count << (problem.empty() ? std::string() :
      ",\"warning\":\"TLS over raw connections will fail: " + jsonEscape(problem) + "\"") << "}" << std::endl;
  return file;
}

}  // namespace coworkerd::egress
