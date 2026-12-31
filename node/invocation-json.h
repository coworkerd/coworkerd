#pragma once

#include "coworkerd.capnp.h"
#include "json.h"
#include "support.h"
#include <capnp/dynamic.h>
#include <capnp/message.h>
#include <kj/encoding.h>

namespace coworkerd {

// The descriptor is already typed. Stream the fields in schema order instead
// of first copying the entire invocation, including application data, into a
// second JsonValue message. Keep the codec for shapes outside this contract.
inline std::string encodeInvocation(v1::rpc::InvocationDescriptor::Reader descriptor) {
  std::string out;
  out.reserve(1024);
  auto quote = [&](kj::StringPtr text) {
    out += '"';
    appendJsonEscaped(out, {text.begin(), text.size()});
    out += '"';
  };
  auto put = [&](auto& self, capnp::DynamicValue::Reader value, capnp::Type type) -> bool {
    using T = capnp::schema::Type;
    switch (type.which()) {
      case T::VOID: out += "null"; return true;
      case T::BOOL: out += value.as<bool>() ? "true" : "false"; return true;
      case T::TEXT: quote(value.as<capnp::Text>()); return true;
      case T::UINT64: {
        auto digits = kj::toCharSequence(value.as<uint64_t>());
        out += '"';
        out.append(digits.begin(), digits.size());
        out += '"';
        return true;
      }
      case T::UINT16:
      case T::UINT32:
      case T::FLOAT64: {
        const auto n = value.as<double>();
        if (kj::isNaN(n) || n == kj::inf() || n == -kj::inf()) return false;
        auto digits = kj::toCharSequence(n);
        out.append(digits.begin(), digits.size());
        return true;
      }
      case T::LIST: {
        const auto list = value.as<capnp::DynamicList>();
        const auto element = type.asList().getElementType();
        out += '[';
        for (auto index: kj::indices(list)) {
          if (index != 0) out += ',';
          if (!self(self, list[index], element)) return false;
        }
        out += ']';
        return true;
      }
      case T::STRUCT: {
        auto record = value.as<capnp::DynamicStruct>();
        auto schema = record.getSchema();
        if (schema.getUnionFields().size() != 0) return false;
        out += '{';
        bool first = true;
        for (auto field: schema.getFields()) {
          if (!record.has(field, capnp::HasMode::NON_NULL)) continue;
          if (!first) out += ',';
          first = false;
          quote(field.getProto().getName());
          out += ':';
          if (!self(self, record.get(field), field.getType())) return false;
        }
        out += '}';
        return true;
      }
      default: return false;
    }
  };
  auto record = capnp::toDynamic(descriptor);
  if (put(put, record, record.getSchema())) return out;
  capnp::MallocMessageBuilder storage;
  auto value = storage.initRoot<capnp::JsonValue>();
  capnp::JsonCodec().encode(descriptor, value);
  return json::encodeCompact(value.asReader());
}

}  // namespace coworkerd
