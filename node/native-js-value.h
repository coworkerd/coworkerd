#pragma once

#include "native-web-socket.h"

#include <capnp/membrane.h>
#include <capnp/serialize.h>

namespace coworkerd::native {

using PackedValue = v1::rpc::NativePackedValue;
using ValueSource = v1::rpc::NativeValueSource;
using CapabilitySink = v1::rpc::NativeCapabilitySink;
using WireJsTarget = v1::rpc::NativeJsTarget;
using JsTarget = v1::rpc::JsRpcTarget;

class PackedSource final: public ValueSource::Server {
public:
  PackedSource(capnp::AnyStruct::Reader value, std::shared_ptr<BulkTransport> transport,
      kj::Own<capnp::MembranePolicy> policy)
      : transport(std::move(transport)), policy(kj::mv(policy)) {
    const auto size = value.totalSize();
    KJ_REQUIRE(size.wordCount <= BulkTransport::PACKED_BYTES / sizeof(capnp::word) - 8,
        "native JS RPC payload too large");
    memory = this->transport->reservePacked((size.wordCount + 8) * sizeof(capnp::word), size.capCount, true);
    capnp::MallocMessageBuilder message(size.wordCount + 2);
    capnp::BuilderCapabilityTable table;
    table.imbue(message.initRoot<capnp::AnyPointer>()).setAs<capnp::AnyStruct>(value);
    words = capnp::messageToFlatArray(message);
    KJ_REQUIRE(words.size() <= size.wordCount + 8 && table.getTable().size() <= size.capCount,
        "native JS RPC encoding exceeded the reservation");
    caps = kj::heapArray<kj::Maybe<kj::Own<capnp::ClientHook>>>(table.getTable().size());
    for (auto i: kj::indices(caps)) {
      KJ_IF_SOME(cap, table.getTable()[i]) { caps[i] = kj::mv(cap); }
    }
  }

  static void put(PackedValue::Builder meta, capnp::AnyStruct::Reader value,
      std::shared_ptr<BulkTransport> transport, kj::Own<capnp::MembranePolicy> policy) {
    auto source = kj::heap<PackedSource>(value, std::move(transport), kj::mv(policy));
    meta.setBytes(source->words.asBytes().size());
    meta.setCapabilities(source->caps.size());
    meta.setSource(kj::mv(source));
  }

  kj::Promise<void> send(SendContext context) override {
    KJ_REQUIRE(memory.get() != nullptr, "native JS RPC value already transferred");
    auto credit = kj::mv(memory);
    auto content = kj::mv(words);
    auto transferred = kj::mv(caps);
    auto params = context.getParams();
    auto receipt = params.getReceipt();
    auto peerCaps = params.getCapabilities();
    auto target = transport->bytes.capnpToKjExplicitEnd(params.getOutput());
    context.releaseParams();
    bool complete = false;
    KJ_DEFER(if (!complete) {
      transport->holdCanceledSend(receipt.abortRequest().send().ignoreResult(), kj::mv(credit));
    });
    auto window = co_await transport->reserveValueWindow(content.asBytes().size());
    credit = kj::mv(credit).attach(kj::mv(window));
    PayloadInput input(content.asBytes());
    const auto size = content.asBytes().size();
    const auto copied = co_await input.pumpTo(*target, size);
    KJ_REQUIRE(copied == size, "native JS RPC value pump truncated");
    co_await target->end();
    for (auto i: kj::indices(transferred)) {
      auto req = peerCaps.putRequest();
      req.setIndex(i);
      KJ_IF_SOME(cap, transferred[i]) {
        req.setPresent(true);
        req.setValue(capnp::membrane(capnp::Capability::Client(kj::mv(cap)), policy->addRef()));
      }
      co_await req.send().ignoreResult();
    }
    complete = true;
  }

private:
  std::shared_ptr<BulkTransport> transport;
  kj::Own<capnp::MembranePolicy> policy;
  kj::Own<void> memory;
  kj::Array<capnp::word> words;
  kj::Array<kj::Maybe<kj::Own<capnp::ClientHook>>> caps;
};

class PackedDestination {
public:
  explicit PackedDestination(PackedValue::Reader meta, BulkTransport& transport, kj::Own<capnp::MembranePolicy> policy)
      : policy(kj::mv(policy)) {
    const auto length = meta.getBytes();
    const auto count = meta.getCapabilities();
    KJ_REQUIRE(length != 0 && length % sizeof(capnp::word) == 0, "invalid native JS RPC value size");
    memory = transport.reservePacked(length, count, false);
    words = kj::heapArray<capnp::word>(length / sizeof(capnp::word));
    caps = kj::heapArray<kj::Maybe<kj::Own<capnp::ClientHook>>>(count);
  }

  void abort() {
    revoked = true;
    words = nullptr;
    caps = nullptr;
    memory = nullptr;
  }

  kj::Own<capnp::MembranePolicy> policy;
  kj::Own<void> memory;
  kj::Array<capnp::word> words;
  kj::Array<kj::Maybe<kj::Own<capnp::ClientHook>>> caps;
  size_t bytesReceived = 0;
  size_t capsReceived = 0;
  bool eof = false;
  bool revoked = false;
};

class PackedOutput final: public capnp::ByteStream::Server {
public:
  explicit PackedOutput(std::shared_ptr<PackedDestination> sink): sink(std::move(sink)) {}

  kj::Promise<void> write(WriteContext context) override {
    const auto data = context.getParams().getBytes();
    auto target = sink->words.asBytes();
    KJ_REQUIRE(!sink->revoked && !sink->eof && data.size() > 0 &&
        data.size() <= BulkTransport::FRAGMENT_BYTES && data.size() <= target.size() - sink->bytesReceived,
        "invalid native JS RPC value fragment");
    target.slice(sink->bytesReceived, sink->bytesReceived + data.size()).copyFrom(data);
    sink->bytesReceived += data.size();
    return kj::READY_NOW;
  }

  kj::Promise<void> end(EndContext) override {
    KJ_REQUIRE(!sink->revoked && !sink->eof && sink->bytesReceived == sink->words.asBytes().size(),
        "native JS RPC value ended before its complete payload");
    sink->eof = true;
    return kj::READY_NOW;
  }

private:
  std::shared_ptr<PackedDestination> sink;
};

class PackedCapabilitySink final: public CapabilitySink::Server {
public:
  explicit PackedCapabilitySink(std::shared_ptr<PackedDestination> sink): sink(std::move(sink)) {}

  kj::Promise<void> put(PutContext context) override {
    const auto params = context.getParams();
    const auto index = params.getIndex();
    KJ_REQUIRE(!sink->revoked && index == sink->capsReceived && index < sink->caps.size(),
        "invalid native JS RPC capability index");
    if (params.getPresent()) sink->caps[index] = capnp::ClientHook::from(
        capnp::reverseMembrane(params.getValue(), sink->policy->addRef()));
    ++sink->capsReceived;
    return kj::READY_NOW;
  }

private:
  std::shared_ptr<PackedDestination> sink;
};

class PackedAbort final: public MessageReceipt::Server {
public:
  explicit PackedAbort(std::shared_ptr<PackedDestination> sink): sink(std::move(sink)) {}
  kj::Promise<void> abort(AbortContext) override {
    sink->abort();
    return kj::READY_NOW;
  }
private:
  std::shared_ptr<PackedDestination> sink;
};

class UnpackedValue {
public:
  explicit UnpackedValue(std::shared_ptr<PackedDestination> payload)
      : words(kj::mv(payload->words)), memory(kj::mv(payload->memory)), message(words),
        caps(kj::mv(payload->caps)) {
    KJ_REQUIRE(message.getEnd() == words.end(), "native JS RPC value has extra segments");
  }

  capnp::AnyPointer::Reader root() { return caps.imbue(message.getRoot<capnp::AnyPointer>()); }

  static kj::Promise<kj::Own<UnpackedValue>> read(PackedValue::Reader meta,
      std::shared_ptr<BulkTransport> transport, kj::Own<capnp::MembranePolicy> policy) {
    auto sink = std::make_shared<PackedDestination>(meta, *transport, kj::mv(policy));
    auto req = meta.getSource().sendRequest();
    req.setOutput(kj::heap<PackedOutput>(sink));
    req.setCapabilities(kj::heap<PackedCapabilitySink>(sink));
    req.setReceipt(kj::heap<PackedAbort>(sink));
    bool complete = false;
    KJ_DEFER(if (!complete) sink->abort());
    co_await req.send().ignoreResult();
    KJ_REQUIRE(!sink->revoked && sink->eof && sink->capsReceived == sink->caps.size(),
        "native JS RPC value did not complete its capability table");
    complete = true;
    co_return kj::heap<UnpackedValue>(std::move(sink));
  }

private:
  kj::Array<capnp::word> words;
  kj::Own<void> memory;
  capnp::FlatArrayMessageReader message;
  capnp::ReaderCapabilityTable caps;
};

// A small native call already has a message and a capability table. Copy
// directly into them, preserving the policy on every introduced capability.
// The credit has no operations. Dropping the remote message (also on cancel
// or disconnect) releases its sender window without another explicit call.
class InlineJsCredit final: public capnp::Capability::Server {
public:
  explicit InlineJsCredit(kj::Own<void> credit): credit(kj::mv(credit)) {}
  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer>) override {
    return internalUnimplemented("InlineJsCredit", interfaceId, methodId);
  }
private:
  kj::Own<void> credit;
};

struct InlineJsValue {
  static constexpr size_t MAX_WORDS = 512;
  static constexpr size_t MAX_CAPS = 1;

  template <typename Reader>
  static void put(PackedValue::Builder meta, Reader value, const std::shared_ptr<BulkTransport>& transport,
      kj::Own<capnp::MembranePolicy> policy, bool sendInline) {
    if (sendInline) {
      const auto size = value.totalSize();
      if (size.wordCount <= MAX_WORDS && size.capCount <= MAX_CAPS) {
        const auto bytes = size.wordCount * sizeof(capnp::word);
        // The small-message reservation covers two copies, the cap table
        // and a write window. Include room for the envelope and credit.
        KJ_IF_SOME(credit, transport->tryReserveSmallMessage(bytes + 256)) {
          auto payload = meta.getInlineValue();
          payload.adopt(capnp::copyOutOfMembrane(value,
              capnp::Orphanage::getForMessageContaining(payload), kj::mv(policy)));
          const auto actual = payload.asReader().targetSize();
          KJ_REQUIRE(actual.wordCount <= size.wordCount && actual.capCount <= size.capCount,
              "native inline JS RPC value exceeded reservation");
          meta.setBytes(actual.wordCount * sizeof(capnp::word));
          meta.setCapabilities(actual.capCount);
          meta.setInlineCredit(capnp::Capability::Client(kj::heap<InlineJsCredit>(kj::mv(credit))));
          return;
        }
      }
    }
    // Fallback precedes the only send. A failed operation is never replayed.
    PackedSource::put(meta, value, transport, kj::mv(policy));
  }

  // Require a single representation. Validate the actual message before
  // exposing capabilities or allowing a metadata-controlled allocation.
  static kj::Own<void> check(PackedValue::Reader meta, BulkTransport& transport) {
    KJ_REQUIRE(meta.hasInlineValue() == meta.hasInlineCredit() &&
        meta.hasInlineValue() != meta.hasSource(), "invalid native JS RPC encoding");
    if (!meta.hasInlineValue()) return {};
    auto value = meta.getInlineValue();
    KJ_REQUIRE(value.isStruct(), "invalid native inline JS RPC payload");
    const auto size = value.targetSize();
    KJ_REQUIRE(size.wordCount <= MAX_WORDS && size.capCount <= MAX_CAPS &&
        size.wordCount * sizeof(capnp::word) == meta.getBytes() && size.capCount == meta.getCapabilities(),
        "invalid native inline JS RPC size");
    return transport.reservePacked(meta.getBytes(), meta.getCapabilities(), false);
  }
};

class JsSender final: public JsTarget::Server {
public:
  JsSender(WireJsTarget::Client target, std::shared_ptr<BulkTransport> transport,
      kj::Own<capnp::MembranePolicy> policy, bool sendInline)
      : target(kj::mv(target)), transport(std::move(transport)), policy(kj::mv(policy)),
        sendInline(sendInline) {}

  kj::Promise<void> call(CallContext context) override {
    auto req = target.callRequest();
    auto params = req.initParams();
    params.setAcceptInline(true);
    InlineJsValue::put(params, context.getParams(), transport, policy->addRef(), sendInline);
    context.releaseParams();
    auto called = req.send();
    capnp::PipelineBuilder<JsTarget::CallResults> pipeline;
    pipeline.setCallPipeline(capnp::reverseMembrane(
        called.getPipeline().castAs<JsTarget>(), policy->addRef()));
    context.setPipeline(pipeline.build());
    auto reply = co_await called;
    auto result = reply.getResult();
    auto credit = InlineJsValue::check(result, *transport);
    if (result.hasInlineValue()) {
      auto payload = result.getInlineValue().getAs<JsTarget::CallResults>();
      context.adoptResults(capnp::copyIntoMembrane(payload, context.getResultsOrphanage(payload.totalSize()),
          policy->addRef()));
      co_return;
    }
    auto value = co_await UnpackedValue::read(result, transport, policy->addRef());
    context.setResults(value->root().getAs<JsTarget::CallResults>());
  }

private:
  WireJsTarget::Client target;
  std::shared_ptr<BulkTransport> transport;
  kj::Own<capnp::MembranePolicy> policy;
  bool sendInline;
};

class JsReceiver final: public WireJsTarget::Server {
public:
  JsReceiver(JsTarget::Client target, std::shared_ptr<BulkTransport> transport,
      kj::Own<capnp::MembranePolicy> policy)
      : target(kj::mv(target)), transport(std::move(transport)), policy(kj::mv(policy)) {}

  kj::Promise<void> call(CallContext context) override {
    auto params = context.getParams().getParams();
    const bool inlineReply = params.getAcceptInline();
    const bool inlineRequest = params.hasInlineValue();
    auto credit = InlineJsValue::check(params, *transport);
    kj::Own<UnpackedValue> assembled;
    capnp::AnyPointer::Reader payload;
    if (inlineRequest) {
      payload = params.getInlineValue();
    } else {
      auto pending = UnpackedValue::read(params, transport, policy->addRef());
      context.releaseParams();
      assembled = co_await pending;
      payload = assembled->root();
    }
    auto req = target.typelessRequest(capnp::typeId<JsTarget>(), 0, payload.targetSize(), {});
    if (inlineRequest) {
      auto orphanage = capnp::Orphanage::getForMessageContaining(
          static_cast<capnp::AnyPointer::Builder&>(req));
      req.adopt(capnp::copyIntoMembrane(payload, orphanage, policy->addRef()));
      context.releaseParams();
      credit = nullptr;
    } else {
      req.set(payload);
      assembled = nullptr;
    }
    auto called = req.send();
    JsTarget::CallResults::Pipeline local(called.noop());
    auto exported = capnp::membrane(local.getCallPipeline(), policy->addRef());
    capnp::PipelineBuilder<WireJsTarget::CallResults> pipeline;
    pipeline.setPipeline(kj::cp(exported));
    context.setPipeline(pipeline.build());
    auto result = co_await called;
    auto outgoing = context.getResults();
    outgoing.setPipeline(kj::mv(exported));
    InlineJsValue::put(outgoing.initResult(), result.getAs<JsTarget::CallResults>(), transport,
        policy->addRef(), inlineReply);
  }

private:
  JsTarget::Client target;
  std::shared_ptr<BulkTransport> transport;
  kj::Own<capnp::MembranePolicy> policy;
};

// The inside is always this endpoint's application. Imports speak the normal
// JS RPC interface to it. Exports speak the fragmented form to the native hop.
class ValueMembrane final: public capnp::MembranePolicy, public kj::Refcounted {
public:
  explicit ValueMembrane(std::shared_ptr<BulkTransport> transport, bool sendInline = false)
      : transport(std::move(transport)), sendInline(sendInline) {}

  kj::Maybe<capnp::Capability::Client> inboundCall(
      uint64_t interfaceId, uint16_t method, capnp::Capability::Client inner) override {
    if (method == 0 && interfaceId == capnp::typeId<WireJsTarget>())
      return capnp::Capability::Client(kj::heap<JsReceiver>(inner.castAs<JsTarget>(), transport, addRef()));
    KJ_REQUIRE(method != 0 || interfaceId != capnp::typeId<JsTarget>(), "unframed JS RPC call on native session");
    return kj::none;
  }

  kj::Maybe<capnp::Capability::Client> outboundCall(
      uint64_t interfaceId, uint16_t method, capnp::Capability::Client outer) override {
    if (method == 0 && interfaceId == capnp::typeId<JsTarget>())
      return capnp::Capability::Client(kj::heap<JsSender>(outer.castAs<WireJsTarget>(), transport, addRef(), sendInline));
    KJ_REQUIRE(method != 0 || interfaceId != capnp::typeId<WireJsTarget>(), "invalid nested native JS RPC call");
    return kj::none;
  }

  bool shouldResolveBeforeRedirecting() override { return true; }
  kj::Own<capnp::MembranePolicy> addRef() override { return kj::addRef(*this); }

private:
  std::shared_ptr<BulkTransport> transport;
  bool sendInline;
};

} // namespace coworkerd::native
