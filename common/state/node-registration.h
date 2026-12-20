#pragma once

#include "bucket-marker.h"
#include "object-state.h"
#include "record-json.h"
#include "support.h"

#include <capnp/message.h>
#include <stdexcept>

namespace coworkerd::state {

// The immutable members/<node>/epochs/<epoch> record, not the heartbeat.
// Match the entire identity before acting on the cluster id. An unreadable
// registration supplies neither a peer nor evidence of a cluster mismatch.
inline std::optional<MemberFeatures> decodeNodeRegistration(
    std::string_view bytes, const NodeRegistration& expected) {
  if (!nodeIdName(expected.nodeId) || !expected.epoch || expected.instance.empty()) return {};
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  auto tokens = decodeRecordJson(bytes, root);
  if (!tokens) return {};
  MemberFeatures member{expected.nodeId, {}, {}, MemberFeatures::NODE};
  bool id = false, instance = false, epoch = false, role = false, features = false;
  for (auto field: root.asReader().getObject()) {
    std::string_view name(field.getName().begin(), field.getName().size());
    auto value = field.getValue();
    if (name == "knownFeatures") {
      if (features || !value.isArray()) return {};
      features = true;
      for (auto item: value.getArray()) {
        if (!item.isString()) return {};
        auto text = item.getString();
        std::string feature(text.begin(), text.size());
        try {
          (void)key(FeatureKey{feature});
        } catch (const std::invalid_argument&) {
          return {};
        }
        if (!member.known.insert(std::move(feature)).second) return {};
      }
      continue;
    }
    if (name == "epoch") {
      if (epoch || !value.isNumber() || expected.epoch > MAX_COUNTER ||
          exactInteger((*tokens)(value)) != expected.epoch) return {};
      epoch = true;
      continue;
    }
    if (name != "nodeId" && name != "instance" &&
        name != "role" && name != "clusterId") continue;
    if (!value.isString()) return {};
    auto text = value.getString();
    std::string_view token(text.begin(), text.size());
    if (name == "nodeId") {
      if (id || token != expected.nodeId) return {};
      id = true;
    } else if (name == "instance") {
      if (instance || token != expected.instance) return {};
      instance = true;
    } else if (name == "role") {
      if (role || token != "node") return {};
      role = true;
    } else {
      if (!member.clusterId.empty() || token.size() != 32 ||
          token.find_first_not_of("0123456789abcdef") != token.npos) return {};
      member.clusterId = token;
    }
  }
  if (!id || !instance || !epoch || !role || !features || member.clusterId.empty()) return {};
  return member;
}

// Called by the publisher inside member admission. Preserve the ordinary
// membership fields for readers during the section 12 compatibility window.
inline std::string encodeNodeRegistration(const MemberRecord& record, const MemberFeatures& member) {
  auto out = memberRecordJson(record);
  out.pop_back();
  out += ",\"role\":\"node\",\"clusterId\":" + json::quote(member.clusterId) + ",\"knownFeatures\":[";
  for (const auto& name: member.known) {
    if (out.back() != '[') out += ',';
    out += json::quote(name);
  }
  out += "]}";
  if (decodeNodeRegistration(out, {record.nodeId, record.instance, record.epoch}) != member)
    throw std::invalid_argument("invalid node registration");
  return out;
}

}  // namespace coworkerd::state
