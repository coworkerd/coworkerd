@0xd3f914c7fb36eb25;

using Cxx = import "/capnp/c++.capnp";
$Cxx.namespace("coworkerd::v1::rpc");

using import "/capnp/compat/http-over-capnp.capnp".HttpService;

interface EventDispatcher @0xf20697475ec1752d {
  getHttpService @0 () -> (http :HttpService);
  unused1 @1 ();
  unused2 @2 ();
  unused3 @3 ();
  unused4 @4 ();
  unused5 @5 ();
  unused6 @6 ();
  unused7 @7 ();
  unused8 @8 ();
  # A JS RPC session on this event: workerd's own mechanism for a method call on a Service Binding or a Durable
  # Object stub (src/workerd/io/worker-interface.capnp). `topLevel` takes exactly one method call, and dropping
  # `session` ends the session. The node implements it on the channel its runtime's SERVER Binding opens and on the
  # peer session, where it only proxies capabilities: it reads the method's name -- our envelope -- and never a
  # serialized JavaScript value (docs/architecture.md, section 3).
  jsRpcSession @9 () -> (topLevel :JsRpcTarget, session :JsRpcSession);
}

# Mirrors of workerd's JS RPC types (src/workerd/io/worker-interface.capnp), with the interface ids workerd's own
# clients and servers send and a layout equal to theirs field for field: a serialized JavaScript value (`JsValue`) and
# a span context are `AnyPointer` here, because the node copies them from one message to the other -- capabilities
# inside them included -- and never decodes them. Everything the node reads is text: the name of the method.
interface JsRpcTarget @0xa1a96525142a9d98 {
  struct CallParams @0xaff95bff9d8bfd33 {
    union {
      methodName @0 :Text;
      methodPath @2 :List(Text);
    }
    operation :union {
      # A `JsValue` holding the call's arguments, or no arguments at all.
      callWithArgs @1 :AnyPointer;
      getProperty @3 :Void;
    }
    resultsStreamHandler :union {
      obsolete4 @4 :Capability;
      # The caller's `JsValue.ExternalPusher`, through which the callee pushes the streams and stubs its answer
      # carries: the node passes the capability on, so they are pushed into the calling isolate itself.
      externalPusher @5 :Capability;
    }
    callerSpanContext @6 :AnyPointer;
  }

  struct CallResults @0xf8796f556942bdc7 {
    # The returned `JsValue`.
    result @0 :AnyPointer;
    callPipeline @1 :JsRpcTarget;
    hasDisposer @2 :Bool;
    obsolete3 @3 :Capability;
  }

  call @0 CallParams -> CallResults;
}

interface JsRpcSession @0xbbfec607777f1620 {
  # No methods: the session lasts as long as the capability is held.
}

interface InvocationBudgetLifetime {
  # Opaque to workerd. Dropping this capability releases the live invocation budget.
}

interface WorkerdBootstrap @0x878048cda334ade3 {
  # A node binding bootstrap can wait for a cold Durable Object load. Abandoning
  # the call must drop the connection that owns the load's waiter.
  startEvent @0 (cfBlobJson :Text, fromPersistentStub :Bool, fromHandoff :Bool,
                 forwardedBy :Text, causedBy :List(Text), budgetLifetime :Capability, budgetTicket :UInt64)
      -> (dispatcher :EventDispatcher, budgetAccepted :Bool) $Cxx.allowCancellation;
}

# Native ordinary-process loopback props. The wire type and method are private
# to this transport; upstream workerd keeps using WorkerdBootstrap unchanged.

# Private node transport for hibernatable sockets. The socket ID names the
# original upgrade. The authority changes when the object opens on a new home.
struct ThreadedSocketAuthority @0xab062bc88f9558c5 {
  socketId @0 :Text;
  invocationId @1 :Text;
  dataEpoch @2 :UInt64;
  shardEpoch @3 :UInt64;
  generation @4 :UInt64;
}

struct ThreadedSocketFrame @0xba48661ff14acb08 {
  union {
    text @0 :Text;
    binary @1 :Data;
    close :group {
      code @2 :UInt16;
      reason @3 :Text;
    }
  }
}

struct ThreadedSocketSnapshot @0x9e4cd226c6cf0c04 {
  authority @0 :ThreadedSocketAuthority;
  lastFrame @1 :UInt64;
  tags @2 :List(Text);
  hasAttachment @3 :Bool;
  attachment @4 :Data;
  autoResponseUnixMs @5 :UInt64;
  closedOutgoing @6 :Bool;
  autoResponseEnabled @7 :Bool;
  autoRequest @8 :Text;
  autoResponse @9 :Text;
  facetId @10 :UInt32;
}

const threadedSocketFacetMaxWords :UInt32 = 8192;  # 64 KiB
const threadedSocketTreeMaxWords :UInt32 = 131072;  # 1 MiB

struct ThreadedSocketFacet @0xdcd0f9f40ff655bf {
  id @0 :UInt32;
  parent @1 :UInt32;
  name @2 :Text;
  className @3 :Text;
  actorId @4 :Text;
  namespaceId @5 :Text;
  hasActorName @6 :Bool;
  actorName @7 :Text;
  props @8 :AnyPointer;
}

struct ThreadedSocketOpen @0x807618c69c531b73 {
  namespaceId @0 :Text;
  objectId @1 :Text;
  invocationId @2 :Text;
  dataEpoch @3 :UInt64;
  shardEpoch @4 :UInt64;
  generation @5 :UInt64;
  walOpenId @6 :UInt64;
}

interface ThreadedSocketControl @0xdc432f018090bcc4 {
  send @0 (authority :ThreadedSocketAuthority, frame :ThreadedSocketFrame) -> () $Cxx.allowCancellation;
  setAutoResponse @1 (authority :ThreadedSocketAuthority, enabled :Bool, request :Text, response :Text) -> (accepted :Bool);
  park @2 (open :ThreadedSocketOpen, sockets :List(ThreadedSocketSnapshot), attempt :UInt64,
      facets :List(ThreadedSocketFacet), rootName :Text)
      -> (accepted :Bool) $Cxx.allowCancellation;
  adopt @3 (open :ThreadedSocketOpen, attempt :UInt64, resolveOnly :Bool)
      -> (sockets :List(ThreadedSocketSnapshot), accepted :Bool, facets :List(ThreadedSocketFacet), rootName :Text)
      $Cxx.allowCancellation;
  resolvePark @4 (open :ThreadedSocketOpen, attempt :UInt64) -> (accepted :Bool);
  closeAborted @5 (open :ThreadedSocketOpen, socketIds :List(Text)) -> () $Cxx.allowCancellation;
}

interface ThreadedBootstrap @0xa0c731b2df279451 extends(WorkerdBootstrap) {
  # The native binding bootstrap has the same cancellation contract as startEvent.
  startNativeEvent @0 (cfBlobJson :Text, coworkerdProps :AnyPointer, budgetLifetime :Capability,
                       budgetTicket :UInt64, lease :NativeLeaseControl)
      -> (dispatcher :EventDispatcher, budgetAccepted :Bool) $Cxx.allowCancellation;
  socketControl @1 () -> (control :ThreadedSocketControl);
  # Negotiated through the local execution installation. Eligibility is not
  # a grant. The node still admits the operation against the current parent.
  objectGet @2 (cfBlobJson :Text, request :ShortHttpRequest)
      -> (reply :ShortHttpReply) $Cxx.allowCancellation;
  objectSession @3 (cfBlobJson :Text)
      -> (topLevel :JsRpcTarget, session :JsRpcSession) $Cxx.allowCancellation;
}

interface NativeLeaseControl @0xbbb54ed58665162a $Cxx.allowCancellation {
  whenEnded @0 () -> ();

  # Optional on the private ordinary execution link. The HTTP call can end
  # after a positive receipt. Dropping the owner cancels the endpoint. An
  # accepted handshake alone never reports the Worker result.
  adoptWebSocket @1 (owner :SocketOwner) -> (accepted :Bool);
  finishWebSocket @2 (end :SocketEnd) -> ();
  interface SocketOwner @0xc2d4e975dc4a1275 {}
  enum SocketEnd @0xebaf83cf566073ac {
    completed @0;
    disconnected @1;
    failed @2;
  }
}

# Private RPC between a node loop and a registered execution owner. An
# endpoint identifies an already authenticated handoff. An echo is a fence and
# cannot authenticate an endpoint by itself.
struct NativeExecutionEndpoint @0xea59bc24874e1293 {
  nodeOwner @0 :UInt64;
  nodeIncarnation @1 :Text;
  processGeneration @2 :UInt64;
  executionOwner @3 :UInt64;
  executionIncarnation @4 :UInt64;
  sessionIncarnation @5 :UInt64;
  # Only meaningful in the binary A registration receipt. Excluded from
  # endpoint identity. An older peer or a cold copy leaves this at zero.
  registrationResident @6 :UInt64;
}

# One bounded JSON line follows the private generation socket's 'S' preface.
# The node supplies its owner and incarnation and states the expected process
# generation. The process confirms that generation and assigns the selected
# execution owner, owner incarnation and session incarnation.
# Registration accepts with A (or H for reuse), refuses with U followed by
# one NativeRegistrationUnavailableCause ordinal, or refuses with L followed
# by one NativeResource ordinal. U proves that no execution was claimed,
# regardless of whether the node recognizes the cause.
# Version 11 pairs the node pressure page with its execution owners.
const nativeExecutionSessionProtocol :UInt16 = 11;
# A zero length prefix on the inherited parent socket starts generation drain.
const nativeExecutionDrainControl :UInt64 = 0;
# A prefix of one says that the next message on that socket, with its own
# length prefix, is a NativeTenantGone. No message has a length of one.
const nativeTenantGoneControl :UInt64 = 1;

struct NativeExecutionRegistration @0xa2c9d9ce837cae8d {
  processIdentity @0 :Text;
  endpoint @1 :NativeExecutionEndpoint;
  union {
    ordinaryRoute @2 :Text;
    durableRouteJson @3 :Text;
  }
  protocol @4 :UInt16;
  reuseRegisteredSession @5 :Bool;
  excludedOrdinaryOwner @6 :UInt64;
  excludedOrdinaryIncarnation @7 :UInt64;
  # An optional second stream for a confirmed ordinary session. The full
  # endpoint must match. This never selects a copy or opens an invocation.
  residentHttp @8 :UInt64;
}

enum NativeRegistrationUnavailableCause @0xcad9e210a517fd41 {
  unspecified @0;
  copyHandoffTimeout @1;
  copyLoadTimeout @2;
  startup @3;
  loopStart @4;
  memorySampleUnavailable @5;
  generationDraining @6;
}

struct NativeExecutionAttempt @0xc86eefa95bc791bd {
  endpoint @0 :NativeExecutionEndpoint;
  invocationId @1 :Text;
  # Assigned in wire submission order. A sequence need only exceed the previous one.
  sequence @2 :UInt64;
}

# A flat message prefixed by its byte length on the durable parent socket.
# The generation ledger owns the budget ticket until the attempt settles.
struct NativeSqlCancel @0xe8d89d3b707a700f {
  attempt @0 :NativeExecutionAttempt;
  budgetTicket @1 :UInt64;
}

# The node deleted this tenant. Its copies leave the process: none is given
# to a new call, and every call that runs in one ends within the owner
# handoff limit. A tenant id is never used again. Durable homes ignore the
# message; the node closes their trees through the data channel.
struct NativeTenantGone @0xc4f1e07a9b3d5286 {
  tenant @0 :Text;
}

enum NativeExecutionRefusal @0xb92212efddbf25e7 {
  unspecified @0;
  unavailable @1;
  capacity @2;
  leaseExpired @3;
  storageCloseUnconfirmed @4;
  fenced @5;
  retiring @6;
  loadPackageUnavailable @7;
  loadEvaluationFailed @8;
  loadLimitExceeded @9;
  walUnavailable @10;
  invalidDurableRoute @11;
}

enum NativeResourceOwner @0xf317e35d1873ab17 {
  unspecified @0;
  node @1;
  process @2;
  copy @3;
  home @4;
  mailbox @5;
}

enum NativeResource @0xb0015c042e8fab25 {
  unspecified @0;
  memory @1;
  descriptors @2;
  threads @3;
  addressSpace @4;
  envelope @5;
  walEntries @6;
  residentObjects @7;
}


# A bounded first operation, never a lease or a reference to a prior event.
# Results that require an external pusher wait for the original caller.
struct NativeObjectAction @0xc4e220ca15d778e9 {
  union {
    get @0 :ShortHttpRequest;
    method @1 :JsRpcTarget.CallParams;
  }
}

struct NativeExecutionOpenResult @0x869a06fd588662bc {
  attempt @0 :NativeExecutionAttempt;
  union {
    unset @1 :Void;
    prepared :group {
      dispatcher @2 :EventDispatcher;
      budgetAccepted @3 :Bool;
      # Nonzero only for a loaded ordinary Worker or tenant object. This hint is
      # scoped to the authenticated session, its exact route and live copy.
      # Zero (including an older peer) requires the full descriptor.
      residentInstance @7 :UInt64;
      # A typed Open returns exactly one endpoint. Old peers return dispatcher.
      http @8 :import "/capnp/compat/http-over-capnp.capnp".HttpService;
      # Both ends of this socket offer can deliver a complete message directly.
      directMessages @9 :Bool;
      # A resident instance alone does not authorize the extra data stream.
      residentHttpReady @10 :Bool;
      # Only this exact authenticated session and resident root install
      # a nonzero receiver. A deliver response returns the running result,
      # not a dispatcher or permission to execute a second operation.
      objectTree @11 :UInt64;
      method @12 :JsRpcTarget;
      session @13 :JsRpcSession;
      inlineJsValues @14 :Bool;
      # Only for a negotiated deliver(GET). A complete value replaces http.
      # The response is final for this operation, including a zero-byte body.
      httpValue @15 :ShortHttpValue;
      # A negotiated method can return its single completed value instead
      # of method. The result pipeline and session both remain live.
      methodValue @16 :JsRpcTarget.CallResults;
    }
    refused :group {
      reason @4 :NativeExecutionRefusal;
      resource @5 :NativeResource;
      owner @6 :NativeResourceOwner;
    }
  }
}

enum NativeExecutionCancelDisposition @0xc8296a02fbbbe34e {
  unknown @0;
  beforeExecution @1;
  executed @2;
}

interface NativeExecutionSession @0xab2cb2ee744535f9 {
  # Prepared grants an endpoint. It is neither proof of execution nor proof
  # that the attempt can be replayed. A refusal is legal only after the owner
  # fences this attempt before execution. A dropped reply supplies no proof.
  # ordinaryReselected suppresses optional balancing after the node's one
  # authenticated FENCED reselection; it never suppresses owner validity checks.
  open @0 (attempt :NativeExecutionAttempt, cfBlobJson :Text, coworkerdProps :AnyPointer,
           budgetLifetime :Capability, budgetTicket :UInt64, lease :NativeLeaseControl,
           ordinaryCpuHeadroom :Bool, ordinaryReselected :Bool, residentInstance :UInt64,
           # Optional one-shot offer for this attempt. Only startWebSocket
           # is implemented. No dispatch, JS RPC, or replay through this path.
           socketUpgrade :import "/capnp/compat/http-over-capnp.capnp".HttpService.ClientRequestContext,
           # Public ordinary HTTP only. The sender owns lease expiry and uses
           # cancel(attempt) through drain. The receiver may return http without
           # a dispatcher or a reverse whenEnded call. A missing flag retains
           # both legacy behaviours. No handler runs until the HTTP request.
           ingressHttp :Bool,
           # The ordinary HTTP callback accepts NativeHttpReply for fixed bodies.
           fixedResponse :Bool,
           # Only the authenticated, one-shot socketUpgrade route.
           directMessages :Bool,
           # The reply accepts a fixed response and body in a single call.
           directResponse :Bool,
           # Allow this warm, public HTTP Open to install a local GET plan.
           installResidentHttp :Bool, directObjectBindings :Bool)
      -> (result :NativeExecutionOpenResult) $Cxx.allowCancellation;
  # An absent or expired attempt record supplies no proof of non-execution.
  cancel @1 (attempt :NativeExecutionAttempt)
      -> (attempt :NativeExecutionAttempt, disposition :NativeExecutionCancelDisposition);
  # Installed once per session. The child calls the observer after fencing opens.
  # The response confirms that the observer acknowledged the notification.
  observeDrain @2 (observer :NativeExecutionDrainObserver) -> () $Cxx.allowCancellation;
  # A zero objectTree in an open receipt means no support. Never probe by
  # executing an operation. Only an authenticated pre-entry refusal permits
  # reselection. The same attempt sequence, budget and cancellation apply.
  deliver @3 (attempt :NativeExecutionAttempt, cfBlobJson :Text, budgetTicket :UInt64,
              residentInstance :UInt64, objectTree :UInt64, action :NativeObjectAction,
              inlineGet :Bool = false, inlineMethod :Bool = false)
      -> (result :NativeExecutionOpenResult) $Cxx.allowCancellation;
}

interface NativeExecutionDrainObserver @0xdbb3f96b35a336ee {
  draining @0 (endpoint :NativeExecutionEndpoint) -> ();
}

# These capabilities are exchanged only on the authenticated native execution hop.
interface NativeWebSocket @0xcb9b494aff84a76f extends (import "/capnp/compat/http-over-capnp.capnp".WebSocket) {
  # A complete message fitting one fragment may travel on the open itself.
  # Only a positive receipt confirms delivery. An old receiver ignores complete
  # and returns the body for this same sequence. Never replay a lost receipt.
  startMessage @0 (sequence :UInt64, text :Bool, bytes :UInt32, complete :Data)
      -> (body :import "/capnp/compat/byte-stream.capnp".ByteStream, receipt :NativeMessageReceipt,
          delivered :Bool);
  # For negotiated whole messages of at most one fragment. One in flight
  # per direction. Return means consumed. No receipt or stream is exported.
  deliver @1 (sequence :UInt64, text :Bool, data :Data) -> ();
  # A regular call can interrupt an awaiting deliver on this endpoint.
  cancelDelivery @2 (sequence :UInt64) -> ();
}

interface NativeMessageReceipt @0xb368f1a846b7cbd9 {
  abort @0 ();
}

# Only when fixedResponse was offered. Headers are delivered immediately.
# The body can arrive in several acknowledged writes. The final write also
# ends the downstream body. Cancellation travels independently of that write.
interface NativeHttpReply @0xce34467e8e3b31a1 extends (import "/capnp/compat/http-over-capnp.capnp".HttpService.ClientRequestContext) {
  startFixed @0 (response :import "/capnp/compat/http-over-capnp.capnp".HttpResponse)
      -> (receipt :NativeMessageReceipt);
  writeFixed @1 (bytes :Data) -> () $Cxx.allowCancellation;
  # No body handle or separate receipt for a complete, immediately available
  # response. Only one response per HTTP callback. Cancel only that response.
  deliverFixed @2 (response :import "/capnp/compat/http-over-capnp.capnp".HttpResponse, bytes :Data) -> ();
  cancelFixed @3 () -> ();
}

interface NativeBodyStream @0xc7a29de2a4807355 extends (import "/capnp/compat/byte-stream.capnp".ByteStream) {
  # Cancellation must use a separate capability so it can reach an awaiting writer.
  getReceipt @0 () -> (receipt :NativeMessageReceipt);
  # Acknowledge after the receiving body consumes this fragment. The sender
  # can then release the charge while the rest of the body remains open.
  writeChunk @1 (bytes :Data) -> ();
}

struct NativePackedValue @0xe6bc08ecaeca0037 {
  bytes @0 :UInt32;
  capabilities @1 :UInt32;
  source @2 :NativeValueSource;
  # For a negotiated small value only. Its typed payload and at most one
  # capability cross the same membrane as the streamed representation.
  # Holding this message retains the sender's bounded write credit.
  inlineValue @3 :AnyPointer;
  inlineCredit @4 :Capability;
  # A request advertises reply support independently of its own encoding.
  acceptInline @5 :Bool;
}

interface NativeValueSource @0xeff3d748065a3fc0 {
  send @0 (output :import "/capnp/compat/byte-stream.capnp".ByteStream,
           capabilities :NativeCapabilitySink, receipt :NativeMessageReceipt) -> () $Cxx.allowCancellation;
}

interface NativeCapabilitySink @0x92c76d1e7c5c3f17 {
  # At most one of these small, acknowledged messages is outstanding per value.
  put @0 (index :UInt32, present :Bool, value :Capability) -> () $Cxx.allowCancellation;
}

interface NativeJsTarget @0x9d28f77ac49ac690 {
  call @0 (params :NativePackedValue) -> (result :NativePackedValue, pipeline :Capability)
      $Cxx.allowCancellation;
}

# Only for a bodyless GET. A live reply continues the same execution.
struct ShortHttpRequest {
  url @0 :Text;
  headers @1 :List(PeerHeader);
}

struct ShortHttpValue {
  status @0 :UInt16;
  statusText @1 :Text;
  headers @2 :List(PeerHeader);
  body @3 :Data;
}

struct ShortHttpReply {
  union {
    value @0 :ShortHttpValue;
    stream @1 :HttpService;
  }
}

# Read only the external count of workerd's JsValue. An external may be
# pushed separately from the serialized result. Never inspect V8 bytes.
struct ShortJsValueShape {
  serialized @0 :Data;
  externals @1 :List(External);
  struct External {}
}

struct ShortObjectResult {
  # Only if a live result or background work still follows the original caller.
  tail @2 :CallerLease;
  union {
    rejected @0 :InvocationRejection;
    http @1 :ShortHttpReply;
    # Already bound to the selected actor. The kernel's real call, including
    # its pusher and result pipeline, still goes through the lease membrane.
    methodTarget @3 :JsRpcTarget;
    # Joined calls return the real result pipeline, or a continuation to
    # attach the original pusher to the operation already in progress.
    methodValue @4 :JsRpcTarget.CallResults;
    methodWait @5 :JsRpcTarget;
  }
}

interface PeerServer @0xab4d6df924ec776f {
  openInvocation @0 (invocation :RemoteInvocation)
      -> (result :InvocationOpenResult) $Cxx.allowCancellation;
  # A request to a Durable Object, sent to the node that owns the object's shard: accepted only when the receiver holds
  # the shard at the epoch the sender expects (or, with epoch 0, once it took the shard), refused before anything ran.
  openObjectInvocation @1 (invocation :ObjectInvocation)
      -> (result :InvocationOpenResult) $Cxx.allowCancellation;
  # The Durable Object log of the node that calls: its replicator opens one stream per peer and sends it the records of
  # every shard this node is a peer of, and this node buffers them until a segment on the object store covers them.
  openDurableLog @2 (session :DurableLogSession) -> (sink :DurableLogSink, persistentAppend :Bool);
  # What this node still holds of a previous owner's log for one shard: a new owner asks for it after it has replayed
  # the object store, so that the writes the previous owner answered but did not get into a segment are not lost.
  fetchDurableTail @3 (request :DurableTailRequest) -> (result :DurableTailResult);
  # One keepalive per authenticated session, regardless of the number of open calls.
  keepAlive @4 () -> ();
  # Both sides must negotiate this on the authenticated session before sending.
  shortObject @5 (attempt :UInt64, invocation :ObjectInvocation, http :ShortHttpRequest, method :Bool,
                  operation :JsRpcTarget.CallParams, replyBudgetMs :UInt16 = 5)
      -> (result :ShortObjectResult) $Cxx.allowCancellation;
  updateShortCaller @6 (attempt :UInt64, state :CallerLeaseState, closed :Bool) -> ();
}

struct DurableLogSession {
  # The owner that opens the stream: its node id, its membership epoch and the process that runs it.
  nodeId @0 :Text;
  nodeEpoch @1 :UInt64;
  instance @2 :Text;
  # The receiver's membership epoch the sender addresses (a stream to another epoch is refused).
  destinationEpoch @3 :Text;
  # The first node sequence this stream carries.
  firstSeq @4 :UInt64;
  # An owner requiring a filesystem append must verify persistentAppend in the
  # open result. A legacy node ignores this field and leaves that result false.
  requirePersistentAppend @5 :Bool;
}

interface DurableLogSink {
  # One or more records of the owner's log, in sequence order, each prefixed with its length (UInt32, little endian).
  # The answer is the highest sequence this node now holds of the stream -- kept below a record it refused as fenced
  # until the owner drops that record -- which is what lets the owner open its output gate; `refused` names
  # the reason when the records were not taken (the buffer is full, or the shard's epoch is not the one this node
  # knows: the owner has been fenced). `partial` carries a piece of what the next calls complete --
  # one transaction's frames can be larger than a message may be -- and holds the bytes until the call that is not
  # partial; nothing of a record is held until it is whole.
  # A persistent stream also carries the piece's byte offset in the length-prefixed record.
  append @0 (records :Data, partial :Bool, recordOffset :UInt32) -> (accepted :UInt64, refused :Text);
  # Every record up to and including `upTo` is in a segment on the object store: this node drops them.
  trim @1 (upTo :UInt64) -> ();
  # Records the owner isolated: they were never confirmed and will never be in a segment, so they must not reach a
  # rebuild of their object.
  drop @2 (sequences :List(UInt64)) -> ();
}

struct DurableTailRequest {
  namespaceId @0 :Text;
  shard @1 :UInt32;
  # The asking node's own epoch of the shard: a tail is given out only to the shard's current owner.
  shardEpoch @2 :UInt64;
  # Whose log, and from which sequence on (what the object store already covers); epoch 0: any epoch of that node.
  ownerNodeId @3 :Text;
  ownerNodeEpoch @4 :UInt64;
  afterSeq @5 :UInt64;
  destinationEpoch @6 :Text;
  # Empty for old requesters, which still get a shard page.
  objectId @7 :Text;
}

struct DurableTailResult {
  # The records, each prefixed with its length (UInt32, little endian), in sequence order and without a gap.
  records @0 :Data;
  firstSeq @1 :UInt64;
  lastSeq @2 :UInt64;
  # The sequence up to which this node has dropped what it held (trimmed or isolated), and how many records it holds
  # beyond `lastSeq` that it could not give out in one answer.
  droppedTo @3 :UInt64;
  count @4 :UInt32;
  more @5 :Bool;
  refused @6 :Text;
}

struct InvocationOpenResult {
  union {
    accepted @0 :EventDispatcher;
    rejected @1 :InvocationRejection;
  }
}

# The direct caller's side of one open invocation. State is pushed once;
# session keepalive detects silent partitions independently of invocation count.
interface CallerLease $Cxx.allowCancellation {
  waitForDrain @0 () -> (remainingMs :Float64, abandoned :Bool);
  waitForEnd @1 () -> ();
}

# State at send time. The default is an open lease. A closing lease carries
# only a duration; the sender's clock never crosses the node boundary.
struct CallerLeaseState {
  closing @0 :Bool;
  abandoned @1 :Bool;
  remainingMs @2 :Float64;
}

struct InvocationRejection {
  code @0 :Text;
  reason @1 :Text;
  unusedLoadBand @2 :Text; # Reserved pointer slot; no longer read or written.
  inFlight @3 :UInt32;
  limit @4 :UInt32;
  avoidMs @5 :UInt32;
  status @6 :UInt16;
  # LOAD_FAILED: package-unavailable, evaluation, limit or secret-missing.
  category @7 :Text;
  notExecuted @8 :Bool;
  retryable @9 :Bool;
  # Preserve the retired union's wire layout for rolling upgrades.
  unusedWorkerLoad :union {
    unused10 @10 :Void;
    unused11 @11 :UInt32;
  }
}

struct RemoteInvocation {
  workerId @0 :Text;
  versionId @1 :Text;
  contentHash @2 :Text;
  treeId @3 :Text;
  parentInvocationId @4 :Text;
  # Reserved for the former sender-assigned allowance. Executing nodes now resolve their own limit.
  subrequestGrant @5 :UInt16;
  remainingMs @6 :Float64;
  depth @7 :UInt16;
  placementHops @8 :UInt8;
  alreadyPlaced @9 :Bool;
  originServerId @10 :Text;
  callSequence @11 :UInt64;
  orderSequence @12 :UInt64;
  versionPins @13 :List(VersionPin);
  definitionHash @14 :Text;
  destinationEpoch @15 :Text;
  ingressRoot @16 :Bool = false;
  ingressServerId @17 :Text;
  entrypoint @18 :Text;
  # Opaque native loopback props, including its capability table. Nodes only copy it.
  coworkerdProps @19 :AnyPointer;
  # Set by dynamic ingress placement on its first pass. A peer may decline before execution
  # on soft saturation. The ingress can then retry without this preference.
  preferIdle @20 :Bool;
  callerLease @21 :CallerLease;
  # The ingress saw a GET WebSocket upgrade. The executing node validates the
  # request before dispatch and can refuse the open before selecting a process.
  webSocketUpgrade @22 :Bool;
  callerLeaseState @23 :CallerLeaseState;
}

# A request to a Durable Object from the node where its caller runs to the node that owns the object's shard. The owner
# runs it as a request it received itself would run, on its own durable process, with the Worker's active version as it
# sees it; it never sends it on. The caller is a stateless Worker's call tree (treeId set: the request is a Binding call
# of that tree, with its share of the budget and the remaining time) or an object (callerObjectId set: the request
# starts a call tree of its own on the owner).
struct ObjectInvocation {
  workerId @0 :Text;
  namespaceId @1 :Text;
  className @2 :Text;
  objectId @3 :Text;
  # The object's shard, and the shard's epoch the sender expects the receiver to hold; 0: the sender found no live owner
  # and asks the receiver -- the shard's default owner as the sender sees the members -- to take the shard.
  shard @4 :UInt32;
  shardEpoch @5 :UInt64;
  # How many Durable Object calls led to this request (x-coworkerd-do-hops; beyond 8, DO_HOP_LIMIT).
  hops @6 :UInt16;
  # The receiver's membership epoch the sender addresses.
  destinationEpoch @7 :Text;
  originServerId @8 :Text;
  treeId @9 :Text;
  parentInvocationId @10 :Text;
  # Reserved for the former sender-assigned allowance.
  subrequestGrant @11 :UInt16;
  depth @12 :UInt16;
  remainingMs @13 :Float64;
  callSequence @14 :UInt64;
  orderSequence @15 :UInt64;
  ingressServerId @16 :Text;
  callerNamespaceId @17 :Text;
  callerObjectId @18 :Text;
  # A tenant's database (the D1 shape): its name, so the owner runs the platform's own SQL Worker class for it.
  database @19 :Text;
  # The firing of the object's alarm: the time it was scheduled for and how many times the handler has been tried.
  alarmAtUnixMs @20 :UInt64;
  alarmRetryCount @21 :UInt32;
  # Internal alarm routing; only the root object schedules alarms, always at facet 0.
  alarmFacetId @22 :UInt32 = 1;
  # For platform namespaces the owner resolves this class reference against its own build.
  platformDefinition @23 :Text;
  platformClass @24 :Text;
  # SQL wall time left at the sender. Older nodes omit the field.
  sqlRemainingMs @25 :Float64 = -1;
  callerLease @26 :CallerLease;
  socketHandoffNonce @27 :Text;
  socketHandoff @28 :PeerSocketHandoff;
  callerLeaseState @29 :CallerLeaseState;
  # Optional. An empty name has a non-null pointer. Never used for placement.
  actorName @30 :Text;
}

# A receipt from the home over the authenticated Binding's own peer session.
# Issued only after the native durable owner has attached the managed socket.
interface PeerSocketHandoff {
  acknowledge @0 (nonce :Text, home :PeerSocketHandoffHome) -> ();
}

struct PeerSocketHandoffHome {
  authority @0 :ThreadedSocketAuthority;
  nodeId @1 :Text;
  nodeEpoch @2 :UInt64;
  namespaceId @3 :Text;
  objectId @4 :Text;
  definition @5 :Text;
  facet @6 :UInt32;
  transport @7 :PeerSocketHandoffTransport;
}

interface PeerSocketHandoffTransport {
  # Release the home HTTP exchange while keeping the same managed WebSocket.
  releaseHttp @0 () -> (accepted :Bool) $Cxx.allowCancellation;
}

struct ServerConfig {
  # The node's id: the segment of its objects members/<nodeId>/ and nodes/<nodeId>/, which its
  # object store identity alone writes, and of every record it writes.
  nodeId @0 :Text;
  peerListenAddress @1 :Text;
  peers @2 :List(Peer);
  placements @3 :List(Placement);
  initialPlacementHops @4 :UInt8 = 3;
  disableAlreadyPlacedForTest @5 :Bool = false;
  peerTimeoutMs @6 :UInt32 = 2000;
  clockOffsetMsForTest @7 :Int64 = 0;
  membership @8 :MembershipConfig;
  desiredState @9 :DesiredStateConfig;
  placement @10 :PlacementConfig;
  processPool @11 :ProcessPoolConfig;
  ingressPlacement @12 :Bool = true;
  cpuLimitMs @13 :UInt32 = 30000;
  # Quarantine processes; suspects are tenants, sharded over these processes by the tenant's
  # rendezvous hash, and trial loads run here too.
  quarantineProcesses @14 :UInt32 = 2;
  idleEvictMs @17 :UInt32 = 300000;
  unused18 @18 :Void;
  unusedMemoryWatermark @19 :Bool = true; # Retired; preserve the wire slot.
  memoryBudgetBytes @20 :UInt64 = 0;
  memoryLimitMiB @21 :UInt32 = 128;
  suspectBaseMs @15 :UInt32 = 600000;
  suspectMaxMs @16 :UInt32 = 3600000;
  # The Server's exit: how long it waits for its in-flight call trees after
  # announcing that it drains; 0 turns the drain off (exit at once).
  drainTimeoutMs @22 :UInt32 = 30000;
  unused23 @23 :Data;  # Retain the old pointer ordinal for wire compatibility.
  # The load check: before a version's first dispatch to a workerd process (and again once
  # the last check there is older than the placement idle period), the Server loads it there as a
  # trial does and dispatches only if it loads; a failure is an explicit refusal, LOAD_FAILED.
  # false turns the check off; COWORKERD_LOAD_CHECK=0|1 overrides it.
  loadCheck @24 :Bool = true;

  # The single configuration file of `coworkerd --config FILE`. A minimal file
  # names nodeId and storage.endpoint; every other field has a default. The
  # positional test form takes the manifest, threaded executable and addresses from its arguments.
  # Default /var/lib/coworkerd: logs/, run/, cache/ of this Server. Serve only.
  stackDirectory @25 :Text;
  # Keep the retired upstream executable path's ordinal unused.
  unused26 @26 :Void;
  # Keep the retired runtime module path's ordinal unused.
  unused27 @27 :Void;
  # The ingress. Default 0.0.0.0:8930. Serve only.
  listenAddress @28 :Text;
  # Ordinals 29 and 39 named a store 0.3 used beside the object store; 0.4 has no etcd, and a configuration that still
  # names either field is refused at once (common/config.c++).
  unused29 @29 :Text;
  # What other Servers dial for this one (membership.advertisedAddress); default
  # <hostname>:<port of peerListenAddress>, whose default is 0.0.0.0:8934 in serve.
  advertisedAddress @30 :Text;
  # The object store: the desired state (sets desiredState.objectStore and its cache, and the desired state's backend to
  # objectStore unless desiredState.backend says otherwise), the code packages, and the members (the membership's backend
  # to objectStore unless membership.backend says otherwise) with the suspects and the usage beside them.
  storage @31 :StorageConfig;
  # The management endpoints (/__coworkerd/ except ready and probe); COWORKERD_MANAGEMENT_TOKEN
  # overrides the token.
  management @32 :ManagementConfig;
  # The control plane: `coworkerd-apiserver --config FILE` reads the same file -- the object store with the deploy
  # identity (storage), the secrets key (secrets), the management token (management), the usage's retention (usage) --
  # and this.
  control @33 :ControlConfig;
  # The Workers' logs: each Server's local disk history of every Worker, the tenant log quota, and
  # the size rotation of logs/workerd.log.
  logs @34 :LogsConfig;
  # The workerd processes' least-privilege environment: each workerd started through
  # coworkerd-launcher (launcher/PROTOCOL.md).
  sandbox @35 :SandboxConfig;
  # Absolute per-tenant counts for each node and UTC hour. The highest revision wins under
  # nodes/<nodeId>/usage-rows/<tenant>/<hour>/.
  usage @36 :UsageConfig;
  # Tenant Workers' outbound requests (docs/egress-and-auth.md): a tenant's fetch() reaches this node's egress
  # service through <stack>/run/egress.sock; the node checks the destination against the policy, resolves the name and
  # connects itself (TLS included), meters the bytes per tenant and answers. The tenant's workerd process still has
  # no network of its own.
  egress @37 :EgressConfig;
  # The peer listener's authentication: every node signs its peer connections with the first key of a cluster
  # key file and accepts either of its keys. Unset: peer connections are not authenticated (a startup warning).
  peerAuth @38 :PeerAuthConfig;
  # See ordinal 29.
  unused39 @39 :Text;
  # The cluster's secrets key: secrets' values are sealed with it in the tenants' manifests on the object store (AES-256-GCM).
  # The control plane and every node with the objectStore desired state need it.
  secrets @40 :SecretsConfig;
  unused41 @41 :Void;
  # The ingress's inbound WebSocket connections (docs/compatibility.md, section 7).
  ingress @42 :IngressConfig;
  # Durable Objects (docs/compatibility.md, section 7): the workerd processes that run them on this node.
  durableObjects @43 :DurableObjectsConfig;
  # Node-local first-touch diagnostics; never changes request or memory limits.
  hostCheck @44 :HostCheckConfig;
  # After expiry, require one completed invocation in this node's quarantine process.
  suspectProbation @45 :Bool = true;

  struct HostCheckConfig {
    # 0 disables it; otherwise 1000..86400000. A fresh process and fresh pages each round.
    intervalMs @0 :UInt32 = 60000;
    sampleMiB @1 :UInt32 = 16;
  }

  struct DurableObjectsConfig {
    # Each object runs in one durable process chosen by the object's id. Its generation drains before its replacement starts.
    processes @0 :UInt32 = 1;
    # An object's write is answered once K peers hold its frames: the first `peers` nodes after the object's shard on the
    # member ring, or one fewer than the live members when there are not that many. 0 keeps every write on this node
    # alone (its log is written and flushed to this machine's disk before the answer, which costs tens of milliseconds).
    peers @1 :UInt32 = 2;
    # How long a commit waits for its peers before the write fails with STORAGE_UNAVAILABLE. Below workerd's own 30 s
    # output gate timeout, so the caller gets a code it can act on rather than a reset object.
    confirmTimeoutMs @2 :UInt32 = 5000;
    # No effect: accepted (at least 1000) and shown in the state endpoint, read by nothing (#989).
    recoverTimeoutMs @3 :UInt32 = 30000;
    # How often a partner looks through its log for records it has to upload. It does not change how often the owner
    # uploads: a small log every 30 s while a database is written (writerPolicy in node/data/node-opening.c++).
    segmentIntervalMs @4 :UInt32 = 30000;
    # No effect (#989). Small logs are written by time, not by size.
    segmentBytes @5 :UInt64 = 16777216;
    # No effect, all three (#989). The thresholds are fixed: small logs are merged at 64 of them (at 16 in the step
    # about one second after an open), at 32 MiB or after five idle minutes. A snapshot is written once the logs that a
    # cold open would replay after the last one reach the larger of 4 MiB and the database's size, or once they include
    # more than 128 small logs in a database of at most 256 MiB; until a database has its first snapshot, merged logs
    # count as well. Time alone writes no snapshot. Parts are 8 MiB, or more for an image that would need more than
    # 10,000 of them.
    snapshotBytes @6 :UInt64 = 67108864;
    snapshotIntervalMs @7 :UInt32 = 86400000;
    snapshotPartBytes @8 :UInt64 = 16777216;
    # No effect since 0.7.15 (#952). A node uses the disk that it has.
    diskBytes @9 :UInt64 = 0;
    # What one node buffers for the owners it is a peer of. Past it the owners' writes are refused, so their callers get
    # STORAGE_UNAVAILABLE rather than an unbounded buffer here.
    peerBufferBytes @10 :UInt64 = 268435456;
    # The largest one object may become, by its database file at a checkpoint; past it the object answers 413
    # DO_OBJECT_TOO_LARGE (10 GB, as on Cloudflare).
    objectBytes @11 :UInt64 = 10737418240;
    # The WAL size at which a durable process checkpoints an object.
    checkpointBytes @12 :UInt64 = 4194304;
    # No effect (#989).
    idleCheckpointMs @13 :UInt32 = 10000;
    # No effect, both (#989). A failed upload is tried again at a later pass of its owner or partner.
    uploadRetryMs @14 :UInt32 = 500;
    uploadRetryMaxMs @15 :UInt32 = 30000;
    # How many parts of a snapshot or segments a rebuild downloads at once (more than four 16 MiB reads at once met
    # errors on a volume server of SeaweedFS 3.97).
    recoverParallelism @16 :UInt32 = 4;
    # How many objects one durable process keeps resident. Past it the least recently used objects are evicted: a
    # hibernatable WebSocket of an evicted object hibernates rather than closes, so the connection stays up and the
    # next message wakes the object on the same storage. 0: no limit.
    residentObjects @17 :UInt32 = 4096;
    # How often a node publishes what its objects hold, per tenant, for the durableObjectBytes quota.
    usagePublishMs @18 :UInt32 = 3600000;
    # How many objects this node rebuilds at once; foreground requests and background alarms each have a FIFO.
    rebuildConcurrency @19 :UInt32 = 4;
    # Auxiliary alarm discovery; all ownership still uses the ordinary shard acquisition.
    alarmDiscoveryIntervalMs @20 :UInt32 = 60000;
    alarmTakeoverConcurrency @21 :UInt32 = 4;
    # Keep the retired upstream alarm concurrency ordinal unused.
    unused22 @22 :Void;
    # Use disposable storage in a single-node threaded durable fixture.
    threadedTestStorage @23 :Bool = false;
    # Keep the retired backend switch's ordinal unused.
    unused24 @24 :Void;
    # When a new definition first waits for a busy tree, bound the remaining drain time.
    versionDrainTimeoutMs @25 :UInt32 = 30000;
    # Threaded platform database: current transaction's WAL plus live SQLite temporary files.
    sqlDatabaseSpillBytes @26 :UInt64 = 1073741824;
    # Total of those charges in one persistent durable process. 0 uses four times the database limit.
    sqlProcessSpillBytes @27 :UInt64 = 0;
    # Shared across all threaded hibernatable WebSocket data deliveries to homes on this node.
    socketFrameBytesPerNode @28 :UInt64 = 134217728;
    # Hard ceiling for lazy home creation. 0 derives it from the per-process memory budget.
    maxHomes @29 :UInt32 = 0;
    # A partner checks the first record of an owner in a term against the object store in full. The next ones it takes
    # under that proof until something about it changes or can no longer be known to be fresh
    # (docs/durable-data-format.md, section 6.3). false: every record is checked in full.
    partnerGrants @30 :Bool = true;
  }

  struct IngressConfig {
    # Optional ceiling for ingress WebSockets. 0 uses the node's resource limits.
    webSocketsPerNode @0 :UInt32;
    tcpKeepalive @1 :TcpKeepalive;
    # Bounded local resident GETs. Zero keeps the ordinary path.
    residentHttpMaxInFlight @2 :UInt32;

    struct TcpKeepalive {
      idleSeconds @0 :UInt16 = 30;
      intervalSeconds @1 :UInt16 = 10;
      probes @2 :UInt8 = 3;
    }
  }

  struct SecretsConfig {
    # A JSON file {"key":"<64 hexadecimal digits>"} (32 bytes) readable by its owner only; compose's secrets step writes
    # secrets-key.json and gives the control plane and every node a copy. COWORKERD_SECRETS_KEY_FILE overrides it.
    keyFile @0 :Text;
  }

  struct UsageConfig {
    # How often the hours whose counts changed are written (a node that stops loses at most this much).
    flushIntervalMs @0 :UInt32 = 60000;
    # How long the hourly objects are kept; older ones are removed -- by their node once an hour, and by the control plane
    # once a day for the nodes that left. 0 keeps them.
    retentionHours @1 :UInt32 = 744;
    # How often the resident isolates are sampled for the isolate time.
    sampleIntervalMs @2 :UInt32 = 1000;
  }

  struct EgressConfig {
    # on: tenant Workers' fetch() goes through the egress service. off: tenant Workers have no network.
    mode @0 :Text = "on";
    # Default direct-egress destinations: public addresses on publicPorts, or none with deny.
    # Tenant records can attach an outbound Worker and grant privateNetwork access.
    # Neither opens loopback, link-local, metadata, unspecified/reserved or cluster addresses.
    defaultPolicy @1 :Text = "public";
    publicPorts @2 :List(UInt16) = [80, 443];
    # Each request: until the destination's response headers arrive, and then between two reads of either body.
    timeoutMs @3 :UInt32 = 30000;
    # Per tenant and node: requests in flight, and requests per second (a token bucket of that size).
    # 0 disables the corresponding limit.
    concurrency @4 :UInt32 = 0;
    requestsPerSecond @5 :UInt32 = 0;
    # How long a resolved name is reused (the system resolver reports no TTL; this is the upper bound). 0: never.
    dnsCacheMs @6 :UInt32 = 10000;
    # PEM certificates trusted besides the system's (systemTrustStore) for HTTPS destinations.
    caFile @7 :Text;
    systemTrustStore @8 :Bool = true;
    # The cluster's addresses the node cannot see on its own (the control plane, a load balancer): HOST[:PORT],
    # an address or a CIDR. Denied like the object store and the members' addresses, whatever the port.
    # COWORKERD_EGRESS_CLUSTER_ADDRESSES adds to it.
    clusterAddresses @9 :List(Text);
    # Raw TCP connections (connect() from cloudflare:sockets, node:net and node:tls): the ports open to tenants, each
    # "5432" or a range "9000-9100". Both lists are empty by default, and then every connection is refused. Port 25 is
    # refused whatever they say. The environment's COWORKERD_EGRESS_TCP_PUBLIC_PORTS and
    # COWORKERD_EGRESS_TCP_PRIVATE_PORTS, separated by commas, replace them.
    # Ports on public addresses, for every tenant (none with defaultPolicy deny). The privateNetwork grant adds none.
    # List the cluster's own public addresses in clusterAddresses first: a node cannot see one behind a NAT.
    tcpPublicPorts @10 :List(Text);
    # Ports on private networks, for tenants with the privateNetwork grant.
    tcpPrivatePorts @11 :List(Text);
    # A connection without traffic for this long is ended.
    tcpIdleMs @12 :UInt32 = 900000;
    # Per tenant and node: open connections, and new ones per second. 0 disables the corresponding limit. All
    # connections of a node together take at most a quarter of its descriptors and of its memory for requests.
    tcpConcurrency @13 :UInt32 = 256;
    tcpConnectsPerSecond @14 :UInt32 = 100;
  }

  struct PeerAuthConfig {
    # A JSON file {"keys":[{"id":"k2","secret":"<64-128 hex digits>"},{"id":"k1","secret":"..."}]}, readable by its
    # owner only: the first key signs, both are accepted (rotation). Re-read when it changes.
    keyFile @0 :Text;
    # How far a signature's time may be from this node's clock, and how long its nonce is remembered.
    windowMs @1 :UInt32 = 30000;
  }

  struct SandboxConfig {
    # off: workerd is started directly. launcher: through the launcher; the Server
    # refuses to start when the launcher cannot set up the environment here (its startup check).
    # auto: through the launcher when its startup check passes, otherwise directly, with a warning in
    # the startup log and the state endpoint. COWORKERD_SANDBOX_MODE overrides it.
    mode @0 :Text = "auto";
    # Default: coworkerd-launcher beside coworkerd.
    launcherPath @1 :Text;
    # The system call allowlist, installed by the launcher before it executes workerd.
    syscalls @2 :SyscallsConfig;
    # The V8 sandbox's memory protection keys. Every isolate of an ordinary process has its own 8 GiB
    # V8 sandbox, fenced either by memory protection keys or by V8's guard regions (64 GiB on each
    # side, so one isolate reserves 136 GiB of address space and a process holds fewer than a
    # thousand; the node then lowers each ordinary process's resident limit, and keeps
    # processPool.count).
    #   auto      keys when the CPU, the kernel and the container provide them, else guard regions.
    #   off       guard regions.
    #   required  the node refuses to start without keys and names what is missing (the CPU, the
    #             kernel, or the container).
    # This build has the guard-region mode only: auto and off run with guard regions, and required
    # refuses to start. The state endpoint (processes.configuration.v8Sandbox) and the startup log
    # (v8-sandbox) show the mode and the per-process limit. COWORKERD_SANDBOX_PROTECTION_KEYS
    # overrides it. See docs/guide/install.md.
    protectionKeys @3 :Text = "auto";

    struct SyscallsConfig {
      # The allowlist is the build's: scripts/syscall-allowlist.py generates it from a profile of the
      # workerd of the same package, and it names the workerd it belongs to -- a list that names other
      # bytes than the ones a launch runs is refused by the launcher (a launch failure of that slot).
      #   off      no filter.
      #   observe  a call outside the list is reported to the Server (the [syscall-observed] line and
      #            processes.sandbox.syscalls) and then proceeds, so the process behaves as it does
      #            without the filter. Run this before enforce; see docs/guide/install.md.
      #   enforce  a call outside the list ends the process (exit category syscall-denied).
      # COWORKERD_SANDBOX_SYSCALLS overrides it.
      mode @0 :Text = "observe";
      # Default: coworkerd-syscalls-startup.txt beside coworkerd, as the release package has it.
      # COWORKERD_SANDBOX_ALLOWLIST overrides it.
      allowlistPath @1 :Text;
      # The steady-state table: the narrower list of the same build, which the launcher cannot install
      # (it has to execve workerd, so its own filter must allow execve and the other calls only the startup
      # needs, and a seccomp filter can only ever be narrowed). workerd installs it itself at its first
      # request -- the readiness probe, before it has answered anything -- and becomes non-dumpable in the
      # same step. The modes are the startup table's; a call outside the steady table in `observe` is
      # reported by the process itself ([coworkerd-seccomp] in workerd.log, since by then it has no channel
      # to this node that can carry a notification listener), and in `enforce` it ends the process, which
      # this node reports as the exit category syscall-denied, as for the startup table. Default off: run
      # `observe` over real traffic before `enforce`, as for the startup table (docs/guide/install.md).
      steady @2 :SteadyConfig;

      struct SteadyConfig {
        # off, observe or enforce. COWORKERD_SANDBOX_SYSCALLS_STEADY overrides it.
        mode @0 :Text = "off";
        # Default: coworkerd-syscalls-steady.txt beside coworkerd, as the release package has it.
        # COWORKERD_SANDBOX_STEADY_ALLOWLIST overrides it.
        allowlistPath @1 :Text;
      }
    }
  }

  struct ControlConfig {
    # The control plane's API. Default 0.0.0.0:8940.
    listenAddress @0 :Text;
    # Where an uploaded package is unpacked while its request runs; default $TMPDIR (or /tmp).
    temporaryDirectory @1 :Text;
    # The largest upload accepted (a package: code, static assets and their framing).
    maxUploadBytes @2 :UInt64 = 167772160;
    # Time budget for each Server's state or logs and each tenant maintenance step.
    serverTimeoutMs @3 :UInt32 = 2000;
    # The administrator's credential of /v1; COWORKERD_ADMIN_CREDENTIAL overrides it. 16 to 4096
    # printable characters without spaces. Tenant credentials are created through the API.
    adminCredential @4 :Text;
    # Path routes under the cluster's default host: a tenant may route `*` with a prefix /<tenant> or
    # /<tenant>/...; false: only hostnames the tenant owns.
    pathRouting @5 :Bool = true;
    # The bucket check interval. A separate timer at this interval also
    # admits one maintenance step for a tenant named by an authorized request.
    pollIntervalMs @6 :UInt32 = 5000;
    # Minimum age by the store clock for reporting unreferenced code.
    # Only permanent tenant deletion purges that tenant's code directory.
    cleanupGraceMs @7 :UInt64 = 3600000;
  }

  struct LogsConfig {
    # Disk history per tenant (oldest first on eviction), and over all tenants.
    # A tenant's quota (logBufferBytes) replaces the first.
    tenantBufferBytes @0 :UInt32 = 1048576;
    totalBufferBytes @1 :UInt64 = 67108864;
    # The quota: lines per tenant and second beyond this one are dropped (and counted); a longer
    # line is cut to maxLineBytes. Neither touches logs/workerd.log, which keeps every line. A tenant's
    # quota (logLinesPerSecond) replaces it.
    linesPerSecond @2 :UInt32 = 100;
    maxLineBytes @3 :UInt32 = 4096;
    # logs/workerd.log is renamed to workerd.log.1 (and .1 to .2, ...) once it reaches
    # workerdLogMaxBytes; workerdLogFiles files are kept in all. 0 turns the rotation off.
    workerdLogMaxBytes @4 :UInt64 = 268435456;
    workerdLogFiles @5 :UInt32 = 4;
  }

  struct StorageConfig {
    endpoint @0 :Text;
    bucket @1 :Text = "coworkerd";
    region @2 :Text = "us-east-1";
    # A JSON file {"accessKey":"...","secretKey":"..."} with the Servers' identity: it reads, and with the objectStore
    # membership also lists and writes members/<nodeId>/ and nodes/<nodeId>/ (its usage); without one,
    # AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
    credentialsFile @3 :Text;
    # The longest a prefetch waits for one object.
    timeoutMs @4 :UInt32 = 30000;
    # The local cache of code and static files, one for the whole node; default <stackDirectory>/cache.
    cacheDirectory @5 :Text;
    cacheMaxBytes @6 :UInt64 = 5368709120;
    # Every request: its connection (the name resolved and connected) within connectTimeoutMs; its answer, and every
    # read or write after the one before, within readTimeoutMs; a create-if-absent's answer within createTimeoutMs
    # (SeaweedFS 4.48 queues the later writers of one key, about 1 s each). GET, HEAD and listing pages can
    # retry a lost reply on a new connection. A conditional create reads back a lost reply before retrying.
    connectTimeoutMs @7 :UInt32 = 2000;
    readTimeoutMs @8 :UInt32 = 5000;
    createTimeoutMs @9 :UInt32 = 30000;
    # Recovery budget starts at the first retryable HTTP failure for a request or listing page. Zero derives the budget
    # from phase timeouts and the backoff settings.
    operationTimeoutMs @10 :UInt32 = 0;
    max503Retries @11 :UInt32 = 3;
    retryInitialBackoffMs @12 :UInt32 = 100;
    retryMaxBackoffMs @13 :UInt32 = 400;
  }

  struct ManagementConfig {
    # Required as `Authorization: Bearer <token>` on every /__coworkerd/ endpoint but ready and probe;
    # COWORKERD_MANAGEMENT_TOKEN overrides it. A node without one refuses to start.
    token @0 :Text;
    # Development only: start without a token, the endpoints open to whoever reaches the node (warned at startup).
    allowWithoutToken @1 :Bool = false;
  }

  struct Peer {
    nodeId @0 :Text;
    address @1 :Text;
  }

  struct Placement {
    workerId @0 :Text;
    nodeId @1 :Text;
  }
}

struct ProcessPoolConfig {
  count @0 :UInt32 = 1;
  inFlightLimit @1 :UInt32 = 512;
  # Parsed and ignored: each workerd listens on a Unix socket it inherits from the
  # Server, in the stack's run directory, and has no TCP port.
  basePort @2 :UInt32 = 9000;
  probeIntervalMs @3 :UInt32 = 50;
  unused4 @4 :Void;
  stuckTimeoutMs @5 :UInt32 = 3000;
  restartBackoffMs @6 :UInt32 = 100;
  restartMaxMs @7 :UInt32 = 2000;
  watchdog @8 :Bool = true;
  unused9 @9 :Void;
  unused10 @10 :Void;
  unused11 @11 :Void;
  # The only accepted value for this setting is "threaded".
  ordinaryServer @12 :Text = "threaded";
  # Empty: coworkerd-threaded beside the node executable.
  threadedExecutable @13 :Text;
  unused14 @14 :Void;
  # 0 uses the service limit across all execution slots.
  threadedMemoryBytes @15 :UInt64 = 0;
  # Shared-pointer-space budget, below the measured fatal boundary.
  threadedResidentLimit @16 :UInt32 = 1840;
  unused17 @17 :Void;
  unused18 @18 :Void;
  # How long a stateless execution thread remains available after its last task drains.
  ordinaryCopyLingerMs @19 :UInt32 = 1000;
  memoryPressure @20 :MemoryPressure;
}

struct MemoryPressure {
  stopExpansionPercent @0 :Float64 = 80;
  stopOrdinaryPercent @1 :Float64 = 90;
  stopObjectsPercent @2 :Float64 = 95;
}

# Written by workerd resource enforcement, then matched against live invocations.
struct CpuReport {
  event @0 :Text;
  isolate @1 :Text;
  workerId @2 :Text;
  versionId @3 :Text;
  invocationId @4 :Text;
  cpuUsedNs @5 :UInt64;
  cpuLimitMs @6 :UInt32;
  pid @7 :UInt32;
  memoryLimitMiB @8 :UInt32;
  heapUsedBytes @9 :UInt64;
  externalOwnedBytes @10 :UInt64;
  arrayBufferBytes @11 :UInt64;
  peakUsedBytes @12 :UInt64;
  deniedAllocationBytes @13 :UInt64;
  headroomBytes @14 :UInt64;
  nearHeapCalls @15 :UInt64;
  # The collection CPU the limit did not charge (gc.budgetMs); a request's CPU is cpuUsedNs plus this.
  gcExcludedNs @16 :UInt64;
  # gc-pause rows: the collection's kind (mark-compact, scavenge, ...), its pause, what its Worker's budget held after
  # it, whether it ran inside a request (whose identity the row carries) or was an idle collection, and which full
  # collection of its isolate it was (1: the first).
  gcType @17 :Text;
  pauseNs @18 :UInt64;
  gcBudgetNs @19 :UInt64;
  inRequest @20 :Bool;
  idleCollection @21 :Bool;
  majorOrdinal @22 :UInt64;
  # When the collection ended (gc-pause rows).
  observedAtUnixMs @23 :UInt64;
  # memory-culprit rows of the native server: the heap of the isolate whose allocation failed, at its last
  # collection before V8's fatal OOM, and whether the row reports it (the stock workerd rows do not; a value
  # of 0 is a reported heap, for example an isolate that died in its first collection).
  oomIsolateHeapBytes @24 :UInt64;
  oomIsolateHeapReported @25 :Bool;
  # V8 reported a JavaScript heap OOM at the isolate's heap limit or in its own cage.
  oomIsolateLocal @26 :Bool;
  # Bounded byte prefixes from V8's callback, separate from attribution.
  fatalLocationHex @27 :Text;
  fatalMessageHex @28 :Text;
  fatalLine @29 :Int32;
}

struct PlacementConfig {
  unused0 @0 :Void;
  unused1 @1 :Void;
  idleMs @2 :UInt32 = 30000;
  homeProbability @3 :Float64 = 0.05;
  avoidMaxMs @4 :UInt32 = 2000;
  rejectionAvoidMs @5 :UInt32 = 100;
  connectBackoffMs @6 :UInt32 = 100;
  unusedLoadBand @7 :Text = "green"; # Retired; preserve the wire slot.
  unused8 @8 :Void;
  # Stateless Service Binding fetch and method calls try the caller's node first, then the ordinary warm/home policy.
  # Measurements found lower local p99 at both tested tenant counts and all three RTTs, at the cost of additional
  # svc replicas on caller nodes. Select "home" for memory-first deployments or large caller fan-out.
  subcalls @9 :Text = "local";
  unused10 @10 :Void;
  unused11 @11 :Void;
  unused12 @12 :Void;
}

struct MembershipConfig {
  # "file" (static peers) or "objectStore" (heartbeat objects and epoch registrations under members/ in the bucket of the
  # storage block -- or of desiredState.objectStore -- which it needs; written with the node's storage identity; the
  # default when the file has the storage block). The suspects ride it: objectStore keeps them beside the heartbeats.
  backend @0 :Text = "file";
  # Unused since 0.4; accepted.
  endpoint @1 :Text;
  advertisedAddress @2 :Text;
  # objectStore: how old a heartbeat may be before its identity is free again (and, with
  # livenessGraceMs, before the other members drop it); a node that wrote none for that long by its own lease clock
  # (CLOCK_BOOTTIME on Linux; the monotonic clock elsewhere, for development) places calls on itself only when no other member takes them, keeps serving the stateless calls addressed to
  # any epoch it held, and registers again with a new epoch.
  ttlSeconds @3 :UInt32 = 15;
  requestTimeoutMs @4 :UInt32 = 750;
  startupTimeoutMs @5 :UInt32 = 15000;
  retryMs @6 :UInt32 = 250;
  # objectStore only. The heartbeat's interval (less than half of ttlSeconds), how often the members are listed, the
  # grace beyond the TTL before a member whose heartbeat stopped is dropped (at least the heartbeat interval), the
  # largest difference between this machine's clock and the store's Date header (more refuses the start; at runtime it
  # is checked every minute and only warned of), and how long a new epoch's registration settles before it is read back
  # (a registration that reads back another process's is lost).
  heartbeatIntervalMs @7 :UInt32 = 5000;
  listIntervalMs @8 :UInt32 = 5000;
  livenessGraceMs @9 :UInt32 = 10000;
  clockSkewToleranceMs @10 :UInt32 = 2000;
  createSettleMs @11 :UInt32 = 1000;
}

struct DesiredStateConfig {
  # "file" (a manifest file of the stack, the positional form) or "objectStore" (the tenant index and the tenants'
  # manifests in the bucket of the storage block, which `storage` sets): the node reads the index's hint every
  # pollIntervalMs, and the index and the manifests it names when they change.
  backend @0 :Text = "file";
  # Unused since 0.4; accepted.
  endpoint @1 :Text;
  codeDirectory @2 :Text;
  requestTimeoutMs @3 :UInt32 = 750;
  startupTimeoutMs @4 :UInt32 = 15000;
  retryMs @5 :UInt32 = 250;
  versionResolutionForTest @6 :Text;
  deploymentApplyDelayMsForTest @7 :UInt32 = 0;
  objectStore @8 :ObjectStoreConfig;
  cache @9 :BundleCacheConfig;
  # Read the next global change by key and continue until it is absent.
  pollIntervalMs @10 :UInt32 = 5000;
  # Independent RAM budgets for tenant views (including pins and default)
  # and hot package directories. Zero disables only the latter.
  tenantCacheMaxBytes @11 :UInt64 = 134217728;
  packageCacheMaxBytes @12 :UInt64 = 33554432;
  manifestCacheMaxBytes @13 :UInt64 = 536870912;
  # Cluster-wide. Readers trust a checkpoint for half the retention period.
  changeRetentionHours @14 :UInt32 = 24;
}

struct ObjectStoreConfig {
  backend @0 :Text = "s3";
  directory @1 :Text;
  endpoint @2 :Text;
  bucket @3 :Text = "coworkerd";
  region @4 :Text = "us-east-1";
  accessKey @5 :Text;
  secretKey @6 :Text;
  # As StorageConfig's.
  timeoutMs @7 :UInt32 = 30000;
  connectTimeoutMs @8 :UInt32 = 2000;
  readTimeoutMs @9 :UInt32 = 5000;
  createTimeoutMs @10 :UInt32 = 30000;
  operationTimeoutMs @11 :UInt32 = 0;
  max503Retries @12 :UInt32 = 3;
  retryInitialBackoffMs @13 :UInt32 = 100;
  retryMaxBackoffMs @14 :UInt32 = 400;
}

struct BundleCacheConfig {
  directory @0 :Text;
  maxBytes @1 :UInt64 = 5368709120;
  prefetchConcurrency @2 :UInt32 = 2;  # No effect.
}

struct VersionPin {
  workerId @0 :Text;
  versionId @1 :Text;
  contentHash @2 :Text;
  definitionHash @3 :Text;
}

# A version's Durable Object namespace Binding (wrangler's durable_objects.bindings): its name in env and one of the
# version's own classes.
struct DurableObjectBinding {
  binding @0 :Text;
  className @1 :Text;
  # A d1_databases Binding: the tenant's database it names. Its class is then the platform's own SQL Worker class,
  # which no version declares, and its namespace comes from the tenant's databases.
  database @2 :Text;
}

# The Durable Object classes a version's migrations leave, applied in order: those declared (every class is a SQLite
# class), those deleted, and every rename from one class to another.
struct DurableObjectClasses {
  declared @0 :List(Text);
  deleted @1 :List(Text);
  renamed @2 :List(Rename);

  struct Rename {
    from @0 :Text;
    to @1 :Text;
  }
}

struct DeploymentDefinition {
  workerId @0 :Text;
  versionId @1 :Text;
  compatibilityDate @2 :Text;
  mainModule @3 :Text;
  contentHash @4 :Text;
  definitionHash @5 :Text;
  bindings @6 :List(Manifest.Binding);
  format @7 :Text = "v1";
  compatibilityFlags @8 :List(Text);
  variables @9 :List(EnvironmentVariable);
  assets @10 :DeploymentAssets;
  # Names of the secrets the version reads from env (v2 only); their values are
  # set separately under secrets/<workerId>/<name> and never part of a definition.
  secrets @11 :List(Text);
  # The version's Durable Object Bindings and classes (v2 only).
  durableObjects @12 :List(DurableObjectBinding);
  classes @13 :DurableObjectClasses;
  limits @14 :VersionLimits;
}

struct VersionLimits {
  subrequests @0 :UInt32;
}

# The value of a secret's deployment key secrets/<workerId>/<name>: the secret string and when it
# was set.
struct SecretRecord {
  value @0 :Text;
  setAtUnixMs @1 :Float64;
}

# Present when the version's package carries static assets (v2 only).
struct DeploymentAssets {
  notFoundHandling @0 :Text;
  # run_worker_first: true sends every request to the Worker first; a rule
  # list (Cloudflare's patterns, "!" excludes) sends the matching paths first.
  runWorkerFirst @1 :Bool;
  runWorkerFirstRules @2 :List(Text);
}

struct EnvironmentVariable {
  name @0 :Text;
  type @1 :Text = "text";
  value @2 :Text;
}

struct ActiveVersion {
  versionId @0 :Text;
  definitionHash @1 :Text;
  # The Worker's own limits, set through the API; absent or 0: the tenant's default, then the node's.
  limits @2 :WorkerLimits;
}

struct WorkerLimits {
  cpuMs @0 :UInt32;
  memoryMiB @1 :UInt32;
}

# The value of a route's deployment key routes/<host><pathPrefix>.
struct RouteRecord {
  host @0 :Text;
  pathPrefix @1 :Text;
  tenant @2 :Text;
  worker @3 :Text;
}

struct Manifest {
  compatibilityDate @0 :Text;
  routes @1 :List(Route);
  workers @2 :List(Worker);

  struct Route {
    host @0 :Text;
    pathPrefix @1 :Text;
    workerId @2 :Text;
  }

  struct Worker {
    workerId @0 :Text;
    activeVersion @1 :Text;
    versions @2 :List(Version);
    limits @3 :WorkerLimits;
  }

  struct Version {
    versionId @0 :Text;
    mainModule @1 :Text;
    bindings @2 :List(Binding);
    contentHash @3 :Text;
    definitionHash @4 :Text;
    format @5 :Text = "v1";
    compatibilityDate @6 :Text;
    compatibilityFlags @7 :List(Text);
    variables @8 :List(EnvironmentVariable);
    packagePath @9 :Text;
    assets @10 :DeploymentAssets;
    secrets @11 :List(Text);
    durableObjects @12 :List(DurableObjectBinding);
    classes @13 :DurableObjectClasses;
    limits @14 :VersionLimits;
  }

  struct Binding {
    name @0 :Text;
    workerId @1 :Text;
    entrypoint @2 :Text;
    # The version's own asset layer (assets.binding); names no Worker.
    assets @3 :Bool;
  }
}

struct InvocationDescriptor {
  workerId @0 :Text;
  versionId @1 :Text;
  compatibilityDate @2 :Text;
  mainModule @3 :Text;
  contentHash @4 :Text;
  unused5 @5 :Void;
  invocationId @6 :Text;
  treeId @7 :Text;
  lease @8 :InvocationLease;
  orderSequence @9 :UInt64;
  depth @10 :UInt16;
  requiresChildSequence @11 :Bool;
  definitionHash @12 :Text;
  serverId @13 :Text;
  processId @14 :Text;
  processGeneration @15 :UInt64;
  ingressServerId @16 :Text;
  format @17 :Text = "v1";
  compatibilityFlags @18 :List(Text);
  variables @19 :List(EnvironmentVariable);
  entrypoint @20 :Text;
  # The version's secrets with the values of the executing Server's deployment
  # view; the runtime merges them into env when it loads the Worker.
  secrets @21 :List(Secret);
  # A trial load at deployment: the runtime loads the version as for a call
  # and reports its exports, calling no handler. No Binding and no lease.
  trial @22 :Bool;
  # With `trial`: the load check before a call's dispatch, for the entrypoint
  # the call names (`entrypoint`); the source is fetched for `sourceInvocationId`,
  # the call it precedes.
  loadCheck @23 :Bool;
  sourceInvocationId @24 :Text;
  # The load check before this dispatch loaded the version: the call's cold start.
  coldLoaded @25 :Bool;
  # The limits this Worker names: its own, else its tenant's default; 0 means this node's own value
  # applies. These limits are part of the loaded copy's identity.
  cpuLimitMs @26 :UInt32;
  memoryLimitMiB @27 :UInt32;
  unused28 @28 :Void;
  # Actor identity for nested calls from this event.
  durableObject @29 :DurableObjectTarget;
  # A trial load (and a load check): the Durable Object classes the version declares, checked among its exports.
  durableObjectClasses @30 :List(Text);
  # Values for one local outbound-policy fetch; the node retains its role and
  # accounting operation on the invocation lease, never in the Worker env.
  outboundPolicy @31 :OutboundPolicy;

  struct OutboundPolicy {
    paramsJson @0 :Text;
    source @1 :Source;
    struct Source {
      tenant @0 :Text;
      worker @1 :Text;
      version @2 :Text;
    }
  }

  struct Secret {
    name @0 :Text;
    value @1 :Text;
  }

  struct DurableObjectTarget {
    namespaceId @0 :Text;
    objectId @1 :Text;
    unused2 @2 :Void;
    unused3 @3 :Void;
    unused4 @4 :Void;
    unused5 @5 :Void;
    unused6 @6 :Void;
    database @7 :Text;
    unused8 @8 :Void;
    unused9 @9 :Void;
    unused10 @10 :Void;
    unused11 @11 :Void;
    actorName @12 :Text;
  }
}

struct InvocationLease {
  remainingSubrequests @0 :UInt32;
  subrequestLimit @1 :UInt32;
  expiresAtMonotonicMs @2 :Float64;
}

struct BindingDescriptor {
  workerId @0 :Text;
  versionId @1 :Text;
  contentHash @2 :Text;
  treeId @3 :Text;
  parentInvocationId @4 :Text;
  callSequence @5 :UInt64;
  orderSequence @6 :UInt64;
  expiresAtMonotonicMs @7 :Float64;
  sequenceMapSize @8 :UInt64;
  definitionHash @9 :Text;
  entrypoint @10 :Text;
  # A call of the ASSETS Binding: answered by the asset layer of this version.
  assets @11 :Bool;
  # A call to a Durable Object of this Worker: its namespace, class and object id; from an object, that object's
  # namespace and id (a stateless Worker's call names its call tree instead).
  durableObject @12 :DurableObjectCall;

  struct DurableObjectCall {
    namespaceId @0 :Text;
    className @1 :Text;
    objectId @2 :Text;
    callerNamespaceId @3 :Text;
    callerObjectId @4 :Text;
    # A d1_databases Binding's call: the tenant's database it names. The class is then the platform's own SQL Worker
    # class, which no version declares.
    database @5 :Text;
    actorName @6 :Text;
  }
}

# Node-internal only: on a private socket pair between a forwarding loop and
# its control owner. The ticket names an owned record in that node, never a
# version or authorization supplied by a public HTTP client.
interface IngressExecutionControl {
  # Bound to one CONTROL preparation. No request/response body is transported.
  watchExit @0 () -> () $Cxx.allowCancellation;
  failure @1 (opening :Bool, responseStatus :UInt16, type :FailureType, detail :Text, code :Text)
      -> (http :HttpService);
  responseDone @2 (observedAtNanos :Int64, completedAtUnixMs :UInt64) -> (accepted :Bool);
  lateFailure @3 (type :FailureType, detail :Text, completedAtUnixMs :UInt64, code :Text,
      responseStatus :UInt16) -> (accepted :Bool);
  rpcEvent @4 (event :RpcEvent, code :Text, calls :UInt64, failures :List(RpcFailureCount)) -> ();
  struct RpcFailureCount { code @0 :Text; count @1 :UInt64; }
  # Temporary Binding upgrade adapter; #438 removes it when the socket
  # registry moves. Reuses the prepared native HTTP capability, never opens.
  handoffUpgrade @5 (http :HttpService, output :ManagedSocketOutput) -> (http :HttpService);
  withdrawUpgrade @6 () -> ();
  # The accepting owner retains the native and client sockets. Only the
  # Worker 101 metadata and a close command capability reach CONTROL.
  # A private handoff nonce only enables preparation for this invocation.
  openWebSocket @7 (protocol :Text, owner :AcceptingWebSocket, handoffNonce :Text)
      -> (invocationId :Text, handoffAllowed :Bool, execution :Bool = true, waitForPeerPump :Bool);
  # Cumulative inbound messages and the observation time of the last one.
  webSocketProgress @8 (through :UInt64, observedAtNanos :Int64, closed :Bool) -> ();
  webSocketLimit @9 () -> (code :Text);
  # Ordinary HTTP headers rule out a 101 even if the body keeps streaming.
  declineWebSocket @10 () -> ();
  interface AcceptingWebSocket {
    goAway @0 (cause :Text) -> ();
    # A read-only probe. Registry acknowledgment and owner transfer are separate;
    # the transport is free to advance after returning this observation.
    handoffWatermark @1 () -> (ready :Bool, toWorker :UInt64, toClient :UInt64);
    # Both writes have drained and the owner preserves unfinished reads. A
    # later registry decision must name this exact offer and watermark.
    prepareHandoff @2 (offer :UInt64) -> (ready :Bool, toWorker :UInt64, toClient :UInt64) $Cxx.allowCancellation;
    cancelHandoff @3 (offer :UInt64) -> ();
    # Commit is irreversible. A dropped reply releases the new capability
    # and its public socket instead of resuming the old pair of pumps.
    commitHandoff @4 (offer :UInt64, toWorker :UInt64, toClient :UInt64)
        -> (committed :Bool, owner :ManagedSocketOutput);
    # Subscribe after canceling an unmatched offer. A write that drained
    # before this request arrived also satisfies the wait.
    awaitChange @5 (hasPosition :Bool, toWorker :UInt64, toClient :UInt64)
        -> (active :Bool) $Cxx.allowCancellation;
  }
  enum RpcEvent {
    started @0;
    call @1;
    released @2;
    failed @3;
  }
  enum FailureType {
    failed @0;
    overloaded @1;
    disconnected @2;
    unimplemented @3;
  }
}

# Private accepting-owner callback. CONTROL retains candidate policy and waits
# for native acceptance; the grant itself travels in the bounded local mailbox.
interface IngressExecutionTransport {
  # Same-process monotonic deadline; initialize the mirror before any native
  # open can register a pre-abandonment cancellation wait.
  openAttempt @0 (ticket :UInt64, control :IngressExecutionControl, callerLease :CallerLease,
      callerClosing :Bool, callerAbandoned :Bool, callerDeadlineNanos :Int64) -> () $Cxx.allowCancellation;
  # Only an existing remote/compatibility adapter consumes these capabilities.
  # A local grant leaves props entirely on the accepting owner.
  fallbackProps @2 () -> (props :AnyPointer);
  # The receipt stays a capability. The matching nonce and the session
  # observation travel in the single-use attempt mailbox.
  openPeerAttempt @1 (ticket :UInt64, control :IngressExecutionControl, callerLease :CallerLease,
      callerClosing :Bool, callerAbandoned :Bool, callerDeadlineNanos :Int64, receipt :PeerSocketHandoff) -> () $Cxx.allowCancellation;
  # Acknowledge the shard decision before waiting for the peer to use the
  # dispatcher. No object event is submitted just because its peer open arrived.
  awaitObjectDispatch @3 () -> () $Cxx.allowCancellation;
}

struct PeerHeader {
  name @0 :Text;
  value @1 :Text;
}

struct PeerConnectChallenge {
  keyTag @0 :Text;
  target @1 :Text;
  nonce @2 :Text;
}

interface PeerSessionFence $Cxx.allowCancellation {
  # Resolves windowMs after the authenticating key leaves the key file.
  # Registered synchronously on CONTROL during authorizeConnect so key
  # retirement during handshake transit is never missed.
  waitRetired @0 () -> ();
}

interface PeerExecutionControl {
  watchExit @0 () -> () $Cxx.allowCancellation;
  openFailure @1 (type :IngressExecutionControl.FailureType, detail :Text, code :Text)
      -> (rejection :InvocationRejection);
  runtimeFailure @2 (responseStatus :UInt16, type :IngressExecutionControl.FailureType,
                     detail :Text, code :Text)
      -> (http :HttpService);
  finishHttp @3 () -> ();
  cancelBeforeOpen @4 () -> (rejection :InvocationRejection);
}

# Node-internal only: on a private socket pair between a non-control loop and
# CONTROL. Auth secrets, nonce replay state, and admission remain on CONTROL.
interface PeerControl {
  signConnect @0 (targetServerId :Text, capabilities :UInt64)
      -> (signingGeneration :UInt64, headers :List(PeerHeader), challenge :PeerConnectChallenge);
  verifyConnectResponse @1 (challenge :PeerConnectChallenge, headers :List(PeerHeader))
      -> (capabilities :UInt64);
  authorizeConnect @2 (host :Text, headers :List(PeerHeader))
      -> (status :UInt16, authenticated :Bool, capabilities :UInt64,
          responseHeaders :List(PeerHeader), fence :PeerSessionFence);
  managementHttp @3 () -> (http :HttpService);
  legacyPeer @4 (authenticated :Bool, capabilities :UInt64) -> (peer :PeerServer);
  preparePeerInvocation @5 (ticket :UInt64, callerLease :CallerLease)
      -> (outcome :PeerPreparationOutcome, rejection :InvocationRejection,
          control :PeerExecutionControl, socketControl :IngressExecutionControl) $Cxx.allowCancellation;
  preparePeerObject @6 (invocation :ObjectInvocation, ticket :UInt64,
      transport :IngressExecutionTransport, receivedAtMonotonicMs :Float64,
      callerClosing :Bool, callerAbandoned :Bool, callerDeadlineNanos :Int64,
      authenticated :Bool, capabilities :UInt64)
      -> (result :InvocationOpenResult) $Cxx.allowCancellation;
  enum PeerPreparationOutcome {
    rejected @0;
    nativeGrant @1;
    legacy @2;
    capacity @3;
  }
}

# Private to this upgrade. The ticket moves one already charged output
# buffer to the accepting owner. Acknowledgement follows the socket write.
interface ManagedSocketOutput {
  write @0 (ticket :UInt64) -> ();

  # Run once on the Binding decoder owner. Only the terminal disposition and
  # a bounded clean close reason come back. Messages go to the native grant.
  pump @1 (id :Text, nodeEpoch :UInt64, shardEpoch :UInt64, policy :ManagedSocketInput)
      -> (end :End, code :UInt16, reason :Data) $Cxx.allowCancellation;
  enum End {
    stopped @0;
    closed @1;
    disconnected @2;
    refused @3;
  }
}

# Private to a single managed socket. Compare text on the decoder owner.
# Only bounded automatic response settings and their match result cross the channel.
interface ManagedSocketInput {
  select @0 (text :Bool, revision :UInt64, matched :Bool)
      -> (action :Action, position :UInt64, revision :UInt64, configured :Bool, value :Data);
  # A canceled write releases the pending position without advancing the
  # last successful response time. The terminal event must still be admitted.
  answered @1 (position :UInt64, canceled :Bool) -> (accepted :Bool);
  enum Action {
    refuse @0;
    refresh @1;
    answer @2;
    forward @3;
    wake @4;
    busy @5;
  }
}

interface SelectedIngress {
  take @0 (ticket :UInt64) -> (http :HttpService);
  control @1 () -> (http :HttpService);
  # Preparation carries only the ticket for owned metadata. An execution grant
  # moves through the node-local one-shot return record, never as a capability
  # or a public-client authorization. A native result also exports the policy
  # for that grant; the receiver waits for both before opening it. Compatibility
  # does no execution work and does not export a policy.
  prepare @2 (ticket :UInt64, transport :IngressExecutionTransport) -> (result :Preparation, http :HttpService, control :IngressExecutionControl) $Cxx.allowCancellation;
  peerControl @3 () -> (peer :PeerControl);
  binding @4 (ticket :UInt64, transport :IngressExecutionTransport) -> (dispatcher :EventDispatcher) $Cxx.allowCancellation;
  bindingFailure @5 (code :Text) -> ();
  # Node-private. The ticket names a pending frame in the local registry.
  # Only the reverse transport can accept the grant. There is no fallback
  # HTTP capability on which to send the frame body back to CONTROL.
  socketEvent @6 (ticket :UInt64, transport :IngressExecutionTransport)
      -> (opened :Bool, terminalCode :Text, delivery :SocketDelivery) $Cxx.allowCancellation;
  # Private to one forwarding loop. A local handoff can return a one-shot
  # service (e.g. a prepared refusal), or need the transferable WebSocket
  # protocol. Only these cases import a capability across the private channel.
  # A non-native object fallback claims its existing dispatcher here.
  # It must not repeat the admission that produced it.
  claim @7 (id :UInt64) -> (http :HttpService, control :IngressExecutionControl,
                            dispatcher :EventDispatcher);
  # Each opened frame has one completion on CONTROL. The upload owner waits
  # for settlement before issuing another frame. Dropping it cancels delivery.
  interface SocketDelivery {
    finish @0 (delivered :Bool, terminalCode :Text) -> ();
  }
  enum Preparation {
    compatibility @0;
    native @1;
    cancelled @2;
    capacity @3;
    # A one-shot HTTP result from preparation (refusal or an existing remote
    # execution). It does not call compatibility routing/admission again.
    preparedHttp @4;
    openedNative @5;
  }
}
