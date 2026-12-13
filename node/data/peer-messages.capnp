@0xd5083b72caabc24a;

using Cxx = import "/capnp/c++.capnp";
using Peer = import "/coworkerd.capnp";
$Cxx.namespace("coworkerd::data::rpc");

# docs/durable-data-format.md §§4.1, 4.3, 6.3–6.5, 8 and 9.3.
# Schema only. All calls use the existing authenticated peer connection.
# Session identity is checked against membership (docs/bucket-format.md §11).
struct Sender {
  nodeId @0 :Text;
  nodeEpoch @1 :UInt64;
  instance @2 :Text;
  destinationEpoch @3 :UInt64;
  clusterId @4 :Text;
}

struct ShardTerm {
  namespaceId @0 :Text;
  shard @1 :UInt32;
  generation @2 :UInt32;
  term @3 :UInt64;
}

# Relative to the namespace of the enclosing shard.
struct Database {
  objectId @0 :Text;
  number @1 :UInt32;
}

# A position is local to one database in one term. Neither an acknowledgement
# nor an upload notice can advance a different database.
struct Position {
  shard @0 :ShardTerm;
  database @1 :Database;
  commit @2 :UInt64;
}

struct Append {
  position @0 :Position;
  unixMs @1 :Int64;
  preChecksum @2 :UInt64;
  postChecksum @3 :UInt64;
  pageSize @4 :UInt32;
  # One commit, raw SQLite WAL frames including their frame headers. Large
  # records use consecutive pieces of at most 4 MiB with identical metadata.
  # Assemble up to the configured record limit (about 64 MiB in §8). The
  # last piece ends at totalBytes. Never confirm a partial or unflushed record.
  frames @5 :Data;
  offset @6 :UInt64;
  totalBytes @7 :UInt64;
  # True on the first record of the term and whenever the owner knows all
  # earlier commits are in the bucket. Recompute per send, same on all pieces.
  # Only a prefix through n-1 for this database and term. This does not
  # replace the uploaded notice that retires a held database.
  prefixInBucket @8 :Bool;
}

struct AppendResult {
  union {
    pending @0 :Void;
    confirmed @1 :Position;  # cumulative through this commit, inclusive
    refused @2 :Text;
    # Out of order. Resend after this durable position (possibly 0). Never an ACK.
    resumeFrom @3 :Position;
  }
}

interface DataLogSink {
  append @0 (part :Append) -> (result :AppendResult);
  # Only after the bucket holds the entire prefix. No withdrawal operation.
  uploaded @1 (through :Position) -> ();
}

struct FinishTerm {
  previous @0 :ShardTerm;
  successor @1 :ShardTerm;
  # Empty on the first call. A continuation stays bound to both terms.
  cursor @2 :Data;
}

struct Finished {
  previous @0 :ShardTerm;
  # The partner has durably stopped accepting this term and uploaded its
  # records. Each page names databases held or uploaded for hints before OPEN (§11).
  databases @1 :List(Database);
  next @2 :Data;  # empty after the last page
}

struct FinishResult {
  union {
    refused @0 :Text;
    finished @1 :Finished;
  }
}

struct Stopping {
  union {
    restarting @0 :UInt64;  # back by this Unix time in milliseconds
    leaving @1 :Void;
  }
}

# A distinct interface id leaves the existing PeerServer method ordinals and
# the old log sink unchanged. No new listener or transport is needed.
interface DataPeer extends(Peer.PeerServer) {
  openDataLog @0 (owner :Sender) -> (sink :DataLogSink);
  finishTerm @1 (sender :Sender, request :FinishTerm) -> (result :FinishResult);
  partnerStopping @2 (partner :Sender, notice :Stopping) -> ();
}
