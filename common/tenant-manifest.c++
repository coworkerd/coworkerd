#include "tenant-manifest.h"
#include "support.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/debug.h>
#include <kj/encoding.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <openssl/hmac.h>
#include <openssl/crypto.h>

#include <sys/stat.h>

#include <algorithm>

namespace coworkerd {
namespace {
using json::Json;
using json::field;
using json::quote;

constexpr size_t NONCE_BYTES = 12, TAG_BYTES = 16;

bool hexDigest(const std::string& value) {
  return value.size() == 64 && std::all_of(value.begin(), value.end(),
      [](unsigned char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); });
}

std::string string(Json::Reader object, const char* name) {
  auto value = field(object, name);
  KJ_REQUIRE(value.isString(), "expected a string", name);
  return value.getString().cStr();
}
template <typename F>
auto decoded(const std::string& bytes, F&& read, unsigned maxDepth = 32) {
  capnp::MallocMessageBuilder message;
  auto json = message.initRoot<Json>();
  capnp::JsonCodec codec;
  codec.setMaxNestingDepth(maxDepth);
  codec.decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), json);
  KJ_REQUIRE(json.isObject(), "expected a JSON object");
  return read(json.asReader());
}
std::string randomHex(size_t bytes) {
  std::string raw(bytes, '\0');
  KJ_REQUIRE(RAND_bytes(reinterpret_cast<unsigned char*>(raw.data()), static_cast<int>(bytes)) == 1, "cannot draw random bytes");
  constexpr char alphabet[] = "0123456789abcdef";
  std::string out;
  for (unsigned char c : raw) { out += alphabet[c >> 4]; out += alphabet[c & 15]; }
  return out;
}
std::string base64(const unsigned char* bytes, size_t size) {
  return kj::encodeBase64(kj::arrayPtr(reinterpret_cast<const kj::byte*>(bytes), size)).cStr();
}
std::optional<std::string> unbase64(const std::string& text) {
  auto result = kj::decodeBase64(kj::arrayPtr(text.data(), text.size()));
  if (result.hadErrors) return std::nullopt;
  return std::string(reinterpret_cast<const char*>(result.begin()), result.size());
}

}  // namespace

std::string newNamespaceId() { return randomHex(32); }
std::string manifestNamespaceJson(const ManifestNamespace& entry) {
  return "{\"id\":" + quote(entry.id) + ",\"createdRevision\":" + std::to_string(entry.createdRevision) + ",\"status\":" +
      quote(entry.status) + ",\"shards\":" + std::to_string(entry.shards) + "}";
}

// ---- Secrets at rest ----
SecretsKey SecretsKey::load(const std::filesystem::path& file) {
  struct stat info{};
  KJ_REQUIRE(::stat(file.c_str(), &info) == 0, "cannot read the secrets key file (secrets.keyFile)", file.string().c_str());
  KJ_REQUIRE(S_ISREG(info.st_mode) && (info.st_mode & 077) == 0,
      "the secrets key file must be a regular file readable by its owner only (mode 0600)", file.string().c_str());
  std::string text;
  try { text = readFile(file); } catch (const kj::Exception&) {
    KJ_FAIL_REQUIRE("cannot read the secrets key file (secrets.keyFile)", file.string().c_str());
  }
  std::string hex;
  try {
    hex = decoded(text, [](Json::Reader json) {
      KJ_REQUIRE(json.getObject().size() == 1, "one field");
      return string(json, "key");
    });
  } catch (const kj::Exception&) {
    KJ_FAIL_REQUIRE("the secrets key file must be {\"key\":\"<64 hexadecimal digits>\"}", file.string().c_str());
  }
  KJ_REQUIRE(hexDigest(hex), "the secrets key file must be {\"key\":\"<64 hexadecimal digits>\"} (32 bytes)", file.string().c_str());
  SecretsKey key;
  for (size_t i = 0; i < 32; ++i) key.key[i] = static_cast<unsigned char>(std::stoul(hex.substr(i * 2, 2), nullptr, 16));
  hex.assign(hex.size(), '0');
  text.assign(text.size(), '0');
  key.print = sha256Hex(std::string("coworkerd-secrets-key") + std::string(reinterpret_cast<const char*>(key.key.data()), 32)).substr(0, 12);
  return key;
}

std::string SecretsKey::restoreNamespaceId(const std::string& tuple) const {
  constexpr char RESTORE_DOMAIN[] = "coworkerd/d1-time-travel/namespace/v1";
  unsigned char child[32], result[32]; unsigned int length = 0;
  KJ_REQUIRE(HMAC(EVP_sha256(), key.data(), key.size(), reinterpret_cast<const unsigned char*>(RESTORE_DOMAIN),
      sizeof(RESTORE_DOMAIN) - 1, child, &length) && length == 32, "cannot derive restore namespace key");
  auto erase = kj::defer([&]() { OPENSSL_cleanse(child, sizeof(child)); });
  KJ_REQUIRE(HMAC(EVP_sha256(), child, sizeof(child), reinterpret_cast<const unsigned char*>(tuple.data()),
      tuple.size(), result, &length) && length == 32, "cannot derive restore namespace");
  std::string out;
  for (auto byte : result) { out += "0123456789abcdef"[byte >> 4]; out += "0123456789abcdef"[byte & 15]; }
  return out;
}

std::string SecretsKey::generateJson() {
  std::array<unsigned char, 32> bytes{};
  KJ_REQUIRE(RAND_bytes(bytes.data(), bytes.size()) == 1, "cannot draw a secrets key");
  std::string out = "{\"key\":\"";
  for (auto byte : bytes) { out += "0123456789abcdef"[byte >> 4]; out += "0123456789abcdef"[byte & 15]; }
  return out + "\"}\n";
}

std::string secretAad(const std::string& tenant, const std::string& worker, const std::string& name) {
  return tenant + "/" + worker + "/" + name;
}

ManifestSecret SecretsKey::seal(const std::string& aad, const std::string& plaintext, uint64_t setAtUnixMs) const {
  std::array<unsigned char, NONCE_BYTES> nonce{};
  KJ_REQUIRE(RAND_bytes(nonce.data(), nonce.size()) == 1, "cannot draw a nonce");
  std::string out(plaintext.size() + TAG_BYTES, '\0');
  auto* ctx = EVP_CIPHER_CTX_new();
  KJ_REQUIRE(ctx != nullptr, "cannot seal a secret");
  KJ_DEFER(EVP_CIPHER_CTX_free(ctx));
  int length = 0, final = 0;
  auto* bytes = reinterpret_cast<unsigned char*>(out.data());
  KJ_REQUIRE(EVP_EncryptInit_ex(ctx, EVP_aes_256_gcm(), nullptr, nullptr, nullptr) == 1 &&
      EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_IVLEN, NONCE_BYTES, nullptr) == 1 &&
      EVP_EncryptInit_ex(ctx, nullptr, nullptr, key.data(), nonce.data()) == 1 &&
      EVP_EncryptUpdate(ctx, nullptr, &length, reinterpret_cast<const unsigned char*>(aad.data()), static_cast<int>(aad.size())) == 1 &&
      EVP_EncryptUpdate(ctx, bytes, &length, reinterpret_cast<const unsigned char*>(plaintext.data()),
          static_cast<int>(plaintext.size())) == 1 &&
      EVP_EncryptFinal_ex(ctx, bytes + length, &final) == 1 &&
      EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, TAG_BYTES, bytes + plaintext.size()) == 1,
      "cannot seal a secret");
  ManifestSecret sealed{base64(nonce.data(), nonce.size()), base64(bytes, out.size()), setAtUnixMs};
  std::fill(out.begin(), out.end(), '\0');
  return sealed;
}

std::optional<std::string> SecretsKey::open(const std::string& aad, const ManifestSecret& sealed) const {
  auto nonce = unbase64(sealed.nonce), text = unbase64(sealed.ciphertext);
  if (!nonce || !text || nonce->size() != NONCE_BYTES || text->size() < TAG_BYTES) return std::nullopt;
  const size_t size = text->size() - TAG_BYTES;
  std::string plain(size, '\0');
  auto* ctx = EVP_CIPHER_CTX_new();
  if (ctx == nullptr) return std::nullopt;
  KJ_DEFER(EVP_CIPHER_CTX_free(ctx));
  int length = 0, final = 0;
  auto* tag = reinterpret_cast<unsigned char*>(text->data()) + size;
  const bool opened = EVP_DecryptInit_ex(ctx, EVP_aes_256_gcm(), nullptr, nullptr, nullptr) == 1 &&
      EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_IVLEN, NONCE_BYTES, nullptr) == 1 &&
      EVP_DecryptInit_ex(ctx, nullptr, nullptr, key.data(), reinterpret_cast<const unsigned char*>(nonce->data())) == 1 &&
      EVP_DecryptUpdate(ctx, nullptr, &length, reinterpret_cast<const unsigned char*>(aad.data()), static_cast<int>(aad.size())) == 1 &&
      EVP_DecryptUpdate(ctx, reinterpret_cast<unsigned char*>(plain.data()), &length,
          reinterpret_cast<const unsigned char*>(text->data()), static_cast<int>(size)) == 1 &&
      EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, TAG_BYTES, tag) == 1 &&
      EVP_DecryptFinal_ex(ctx, reinterpret_cast<unsigned char*>(plain.data()) + length, &final) == 1;
  if (!opened) {
    std::fill(plain.begin(), plain.end(), '\0');
    return std::nullopt;
  }
  return plain;
}

std::optional<size_t> sealedLength(const ManifestSecret& sealed) {
  auto text = unbase64(sealed.ciphertext);
  if (!text || text->size() < TAG_BYTES) return std::nullopt;
  return text->size() - TAG_BYTES;
}

}  // namespace coworkerd
