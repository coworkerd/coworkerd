#include "tenancy.h"
#include "state/manifest.h"
#include "deployment.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <functional>
#include <iostream>
#include <string>

namespace {
using namespace coworkerd;

TenantRecord record(const std::string& fields) {
  return decodeTenantRecord("{\"name\":\"customer\"" + fields + "}");
}

void rejected(const std::function<void()>& run, const std::string& diagnostic) {
  std::string reason;
  try { run(); }
  catch (const kj::Exception& error) { reason = error.getDescription().cStr(); }
  KJ_REQUIRE(reason.find(diagnostic) != std::string::npos,
      "expected a named refusal", diagnostic.c_str(), reason.c_str());
}

void applyEgress(TenantRecord& tenant, const std::string& text) {
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.data(), text.size()), root);
  applyTenantEgress(tenant, root);
}

state::Manifest policyManifest(const TenantRecord& record) {
  state::Manifest manifest{};
  manifest.tenantId = record.name;
  manifest.status = record.status;
  manifest.revision = 1;
  manifest.createdAtUnixMs = manifest.updatedAtUnixMs = 1;
  manifest.writer = std::string(16, 'a');
  manifest.computation.front() = 1;
  manifest.deletion = "null";
  manifest.outbound = record.outbound;
  manifest.privateNetwork = record.privateNetwork;
  return manifest;
}

state::Manifest roundTripManifest(const state::Manifest& manifest) {
  return state::decodeManifest(state::encodeManifest(manifest, {}), manifest.tenantId, manifest.revision);
}

void records() {
  auto old = record("");
  KJ_REQUIRE(!old.outbound && !old.privateNetwork);
  auto cleared = record(R"(,"outbound":null,"egress":{"privateNetwork":false})");
  KJ_REQUIRE(!cleared.outbound && !cleared.privateNetwork);
  auto minimal = record(R"(,"outbound":{"worker":"platform/policy"})");
  KJ_REQUIRE(minimal.outbound.has_value() && minimal.outbound->worker == "platform/policy" &&
      minimal.outbound->entrypoint.empty() && minimal.outbound->params == "{}");
  auto full = record(R"(,"outbound":{"worker":"platform/policy","entrypoint":"Policy","params":{"list":["api.example",null,true,3],"nested":{"name":"客户"}}},"egress":{"privateNetwork":true})");
  auto roundTrip = decodeTenantRecord(tenantRecordJson(full));
  KJ_REQUIRE(roundTrip.outbound == full.outbound && roundTrip.privateNetwork);
  const auto publicRecord = tenantRecordPublicJson(full);
  KJ_REQUIRE(publicRecord.find("\"attached\":true") != std::string::npos &&
      publicRecord.find("\"privateNetwork\":true") != std::string::npos);
  for (const auto* hidden : {"platform/policy", "Policy", "api.example", "客户", "\"params\"", "\"entrypoint\""})
    KJ_REQUIRE(publicRecord.find(hidden) == std::string::npos, "tenant response disclosed policy configuration", hidden);
  KJ_REQUIRE(tenantRecordPublicJson(old).find("\"attached\":false") != std::string::npos);
  rejected([&] { decodeTenantRecord(publicRecord); }, "outbound");
  // Destroying the decoder and another decode cannot alter owned parameter bytes.
  record(R"(,"outbound":{"worker":"platform/other","params":{"other":1}})");
  KJ_REQUIRE(full.outbound->params.find("客户") != std::string::npos);

  auto manifest = policyManifest(full);
  auto restored = roundTripManifest(manifest);
  KJ_REQUIRE(restored.outbound == full.outbound && restored.privateNetwork);
  KJ_REQUIRE(manifest == restored);
  restored.outbound->params = "{}";
  KJ_REQUIRE(manifest != restored, "policy changes must publish a new manifest");
  restored = manifest;
  restored.privateNetwork = false;
  KJ_REQUIRE(manifest != restored, "grant changes must publish a new manifest");
}

void fields() {
  for (const auto& invalid : {"false", "[]", "\"policy\"", "4"}) {
    rejected([&] { record(",\"outbound\":" + std::string(invalid)); }, "outbound");
  }
  for (const auto& invalid : {
      R"({})", R"({"worker":"policy"})", R"({"worker":null})",
      R"({"worker":"platform/policy","entrypoint":""})",
      R"({"worker":"platform/policy","entrypoint":null})",
      R"({"worker":"platform/policy","entrypoint":"Policy\u0000Other"})",
      R"({"worker":"platform/policy","params":null})",
      R"({"worker":"platform/policy","params":[]})",
      R"({"worker":"platform/policy","unknown":true})",
      R"({"worker":"platform/policy","worker":"platform/other"})",
      R"({"worker":"platform/policy","params":{"COWORKERD_OUTBOUND_SOURCE":{}}})",
      R"({"worker":"platform/policy","params":{"key":1,"key":2}})",
      R"({"worker":"platform/policy","params":{"nested":{"key":1,"key":2}}})"}) {
    rejected([&] { record(",\"outbound\":" + std::string(invalid)); }, "outbound");
  }
  rejected([] { record(R"(,"outbound":null,"outbound":{"worker":"platform/policy"})"); }, "duplicate tenant policy");
  rejected([] { record(R"(,"egress":{},"egress":{"privateNetwork":true})"); }, "duplicate tenant policy");

  auto tenant = record(R"(,"egress":{"privateNetwork":true})");
  applyEgress(tenant, "{}");
  KJ_REQUIRE(tenant.privateNetwork, "omission must preserve the grant");
  applyEgress(tenant, R"({"privateNetwork":false})");
  KJ_REQUIRE(!tenant.privateNetwork);
  for (const auto& invalid : {"null", "[]", R"({"privateNetwork":null})",
      R"({"privateNetwork":"true"})", R"({"privateNetwork":1})",
      R"({"allowInternal":true})", R"({"privateNetwork":true,"unknown":0})",
      R"({"privateNetwork":true,"privateNetwork":false})"}) {
    rejected([&] { applyEgress(tenant, invalid); }, "egress");
    KJ_REQUIRE(!tenant.privateNetwork, "invalid updates must not partially grant access");
    rejected([&] { record(",\"egress\":" + std::string(invalid)); }, "egress");
  }
}

void bounds() {
  const std::string prefix = R"(,"outbound":{"worker":"platform/policy","params":)";
  auto maximum = record(prefix + "{\"x\":\"" + std::string(MAX_OUTBOUND_PARAMS_BYTES - 8, 'a') + "\"}}");
  KJ_REQUIRE(maximum.outbound->params.size() == MAX_OUTBOUND_PARAMS_BYTES);
  rejected([&] { record(prefix + "{\"x\":\"" + std::string(MAX_OUTBOUND_PARAMS_BYTES - 7, 'a') + "\"}}"); }, "64 KiB");
  // The byte limit includes escaping and UTF-8, not just the number of characters.
  std::string nonAscii;
  for (size_t i = 0; i < MAX_OUTBOUND_PARAMS_BYTES / 2; ++i) nonAscii += "牛";
  rejected([&] { record(prefix + "{\"x\":\"" + nonAscii + "\"}}"); }, "64 KiB");

  auto nested = [](unsigned depth) {
    std::string value = "0";
    for (unsigned i = 0; i < depth; ++i) value = "{\"x\":" + value + "}";
    return value;
  };
  auto deepest = record(prefix + nested(MAX_OUTBOUND_PARAMS_DEPTH) + "}");
  KJ_REQUIRE(deepest.outbound.has_value());
  KJ_REQUIRE(roundTripManifest(policyManifest(deepest)).outbound == deepest.outbound,
      "the record and manifest envelopes must allow the entire parameter depth");
  rejected([&] { record(prefix + nested(MAX_OUTBOUND_PARAMS_DEPTH + 1) + "}"); }, "64 nesting");
}

void collisions() {
  const auto policy = *record(R"(,"outbound":{"worker":"platform/policy","params":{"policy":{}}})").outbound;
  VersionDefinition target;
  KJ_REQUIRE(!outboundBindingCollision(policy, target));
  target.variables.push_back({"policy", "text", "test"});
  KJ_REQUIRE(outboundBindingCollision(policy, target).value() == "policy");
  target.variables.clear();
  target.secrets.push_back("policy");
  KJ_REQUIRE(outboundBindingCollision(policy, target).value() == "policy");
  target.secrets.clear();
  target.bindings.push_back({"policy", "platform/service", ""});
  KJ_REQUIRE(outboundBindingCollision(policy, target).value() == "policy");
  target.bindings.clear();
  target.durableObjects.push_back({"policy", "Actor", ""});
  KJ_REQUIRE(outboundBindingCollision(policy, target).value() == "policy");
  target.durableObjects.clear();
  target.secrets.push_back(OUTBOUND_SOURCE_BINDING);
  KJ_REQUIRE(outboundBindingCollision(policy, target).value() == OUTBOUND_SOURCE_BINDING,
      "the trusted source overlay must not hide a target binding");
}
}  // namespace

int main(int argc, char** argv) {
  try {
    KJ_REQUIRE(argc == 2, "expected records, fields, bounds or collisions");
    const std::string name = argv[1];
    if (name == "records") records();
    else if (name == "fields") fields();
    else if (name == "bounds") bounds();
    else if (name == "collisions") collisions();
    else KJ_FAIL_REQUIRE("unknown tenancy test", name.c_str());
    std::cout << "PASS " << name << '\n';
    return 0;
  } catch (const kj::Exception& error) {
    std::cerr << error.getDescription().cStr() << '\n';
    return 1;
  }
}
