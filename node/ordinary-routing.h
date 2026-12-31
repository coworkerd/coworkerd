#pragma once

#include "json.h"
#include "support.h"
#include <kj/debug.h>

namespace coworkerd {

// Match the child's registry identity before the child chooses a loop. The
// prefix carries only this fingerprint, never any descriptor fields.
inline std::string ordinaryRoutingKey(kj::StringPtr worker, kj::StringPtr version, kj::StringPtr definition,
    kj::StringPtr fingerprint, kj::StringPtr objects, kj::StringPtr namespaces) {
  auto identity = kj::str(worker, "\n", version, "\n", definition, "\n", fingerprint, "\n", objects, "\n", namespaces);
  return sha256Hex(std::string_view(identity.begin(), identity.size()));
}

inline std::string ordinaryRoutingKey(capnp::JsonCodec& codec, capnp::JsonValue::Reader descriptor) {
  auto plan = json::field(descriptor, "rootPlan");
  auto selection = json::field(descriptor, "rootSelection");
  auto fingerprint = json::field(plan, "versionFingerprint");
  KJ_REQUIRE(fingerprint.isString(), "missing ordinary Worker revision");
  return ordinaryRoutingKey(codec.encodeRaw(json::field(descriptor, "workerId")),
      codec.encodeRaw(json::field(descriptor, "versionId")),
      codec.encodeRaw(json::field(descriptor, "definitionHash")), codec.encodeRaw(fingerprint),
      codec.encodeRaw(json::field(selection, "durableObjectBindings")),
      codec.encodeRaw(json::field(descriptor, "nativeNamespaces")));
}

// Namespace order and inactive entries are part of the execution identity.
template <typename Classes, typename Lookup>
std::string ordinaryNamespaceList(const Classes& classes, Lookup&& lookup) {
  std::string out = "[";
  for (const auto& name: classes) {
    if (out.size() != 1) out += ',';
    out += "{\"className\":" + json::quote(name) + ",\"namespaceId\":" + json::quote(lookup(name)) + '}';
  }
  return out + ']';
}

}  // namespace coworkerd
