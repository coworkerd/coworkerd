#include <capnp/rpc.capnp.h>
#include <capnp/serialize.h>
#include <capnp/compat/json.h>
#include <kj/io.h>
#include <fcntl.h>
#include <cstdio>
#include <unistd.h>
#include <sys/stat.h>
int main(int argc,char** argv) {
  if(argc!=2) return 2;
  int fd=open(argv[1],O_RDONLY); if(fd<0) return 3;
  struct stat stat{};if(fstat(fd,&stat)!=0)return 5;
  while(lseek(fd,0,SEEK_CUR)<stat.st_size) {
  capnp::StreamFdMessageReader input(fd);
  capnp::MallocMessageBuilder copy;
  auto source=input.getRoot<capnp::rpc::Message>();
  auto message=copy.initRoot<capnp::rpc::Message>();
  // Never traverse an unimbued capability pointer in an application payload.
  // Copy only its RPC envelope and descriptor table; raw frame retains payload.
  if(source.isCall()) {
    auto from=source.getCall(); auto to=message.initCall();
    to.setQuestionId(from.getQuestionId()); to.setTarget(from.getTarget());
    to.setInterfaceId(from.getInterfaceId()); to.setMethodId(from.getMethodId());
    to.setAllowThirdPartyTailCall(from.getAllowThirdPartyTailCall());
    to.setNoPromisePipelining(from.getNoPromisePipelining());
    to.setOnlyPromisePipeline(from.getOnlyPromisePipeline());
    to.initParams().setCapTable(from.getParams().getCapTable());
    auto destination=from.getSendResultsTo();
    if(destination.isCaller()) to.getSendResultsTo().setCaller();
    else if(destination.isYourself()) to.getSendResultsTo().setYourself();
    else return 4; // Explicitly reject an unhandled third-party target.
  } else if(source.isReturn() && source.getReturn().isResults()) {
    auto from=source.getReturn(); auto to=message.initReturn();
    to.setAnswerId(from.getAnswerId()); to.setReleaseParamCaps(from.getReleaseParamCaps());
    to.setNoFinishNeeded(from.getNoFinishNeeded());
    to.initResults().setCapTable(from.getResults().getCapTable());
  } else copy.setRoot(source);
  capnp::JsonCodec codec;
  auto json=codec.encode(copy.getRoot<capnp::rpc::Message>().asReader());
  puts(json.cStr());
  }
  close(fd);
}
