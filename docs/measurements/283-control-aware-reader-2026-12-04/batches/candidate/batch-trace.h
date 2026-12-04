#pragma once
#include <capnp/rpc.capnp.h>
#include <capnp/serialize-async.h>
#include <capnp/serialize.h>
#include <atomic>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
#include <cstdio>
namespace workerd::threaded {
// Diagnostic-only message counts. No payload bytes; overflow invalidates a capture.
struct BatchTrace {
  struct Record { uint64_t ns, sequence, session, batch; uint32_t kind, type, question, count; };
  struct Header { uint64_t magic, count, overflow, pid, tid, capacity; };
  static_assert(sizeof(Record) == 48);
  Header* header; Record* records;
  BatchTrace() {
    char path[128]; auto tid = syscall(SYS_gettid);
    snprintf(path, sizeof(path), "/dev/shm/cow283-batch-%d-%ld.bin", getpid(), tid);
    int fd = open(path, O_CREAT|O_EXCL|O_RDWR|O_CLOEXEC, 0600);
    if (fd < 0) _exit(181);
    constexpr uint64_t capacity = 1048576;
    auto size = 4096 + capacity * sizeof(Record);
    if (ftruncate(fd, size)) _exit(182);
    void* p = mmap(nullptr, size, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0); close(fd);
    if (p == MAP_FAILED) _exit(183);
    header = static_cast<Header*>(p); *header = {0x283ba701,0,0,uint64_t(getpid()),uint64_t(tid),capacity};
    records = reinterpret_cast<Record*>(static_cast<char*>(p)+4096);
  }
  static void mark(uint64_t session,uint64_t batch,uint32_t kind,uint32_t type,uint32_t question,uint32_t count) {
    if (access("/diagnostics/batches",F_OK)) return;
    thread_local BatchTrace trace;
    auto n=trace.header->count;
    if(n==trace.header->capacity){trace.header->overflow=1;return;}
    timespec t; if(clock_gettime(CLOCK_MONOTONIC,&t)) _exit(184);
    trace.records[n]={uint64_t(t.tv_sec)*1000000000+t.tv_nsec,n,session,batch,kind,type,question,count};
    __atomic_store_n(&trace.header->count,n+1,__ATOMIC_RELEASE);
  }
};
class BatchMessageStream final: public capnp::MessageStream {
 public:
  BatchMessageStream(capnp::MessageStream& inner,uint64_t session):inner(inner),session(session){}
  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(kj::ArrayPtr<kj::OwnFd> fds,
      capnp::ReaderOptions options,kj::ArrayPtr<capnp::word> scratch) override {
    return inner.tryReadMessage(fds,options,scratch).then([this](kj::Maybe<capnp::MessageReaderAndFds>&& m){
      KJ_IF_SOME(v,m){record(v.reader->getRoot<capnp::rpc::Message>(),0,1);}
      return kj::mv(m);
    });
  }
  kj::Promise<void> writeMessage(kj::ArrayPtr<const int> fds,
      kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments) override {
    auto id=++batch;BatchTrace::mark(session,id,2,0,0,1);
    capnp::SegmentArrayMessageReader reader(segments);record(reader.getRoot<capnp::rpc::Message>(),id,3);
    return inner.writeMessage(fds,segments).then([this,id]{BatchTrace::mark(session,id,4,0,0,1);});
  }
  kj::Promise<void> writeMessages(kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>> messages) override {
    auto id=++batch;BatchTrace::mark(session,id,2,0,0,messages.size());
    for(auto segments:messages){capnp::SegmentArrayMessageReader reader(segments);record(reader.getRoot<capnp::rpc::Message>(),id,3);}
    return inner.writeMessages(messages).then([this,id]{BatchTrace::mark(session,id,4,0,0,1);});
  }
  kj::Maybe<int> getSendBufferSize() override{return inner.getSendBufferSize();}
  kj::Promise<void> end() override{return inner.end();}
 private:
  capnp::MessageStream& inner;uint64_t session,batch=0;
  void record(capnp::rpc::Message::Reader m,uint64_t b,uint32_t kind){
    uint32_t q=0;
    if(m.isCall())q=m.getCall().getQuestionId();
    else if(m.isReturn())q=m.getReturn().getAnswerId();
    else if(m.isFinish())q=m.getFinish().getQuestionId();
    BatchTrace::mark(session,b,kind,uint32_t(m.which()),q,1);
  }
};
}
