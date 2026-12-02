#include <capnp/rpc.capnp.h>
#include <capnp/serialize.h>
#include <capnp/compat/json.h>
#include <kj/io.h>
#include <fcntl.h>
#include <cstdio>
#include <unistd.h>
int main(int argc,char** argv) {
  if(argc!=2) return 2;
  int fd=open(argv[1],O_RDONLY); if(fd<0) return 3;
  capnp::StreamFdMessageReader input(fd);
  capnp::MallocMessageBuilder copy;
  copy.setRoot(input.getRoot<capnp::rpc::Message>());
  auto message=copy.getRoot<capnp::rpc::Message>();
  // Keep the RPC envelope/capability graph; payload bytes stay in the original frame.
  // AnyPointer payloads cannot be JSON-encoded without an interface-specific schema.
  if(message.isCall()) message.getCall().getParams().getContent().clear();
  if(message.isReturn() && message.getReturn().isResults())
    message.getReturn().getResults().getContent().clear();
  capnp::JsonCodec codec;
  auto json=codec.encode(message.asReader());
  puts(json.cStr());close(fd);
}
