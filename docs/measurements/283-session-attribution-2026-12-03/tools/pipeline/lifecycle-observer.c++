#include <sys/mman.h>
#include <fcntl.h>
#include <unistd.h>
#include <time.h>
#include <signal.h>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
static volatile sig_atomic_t stopped=0;
static void stop(int){stopped=1;}
static uint64_t now(clockid_t clock){timespec t{};clock_gettime(clock,&t);return uint64_t(t.tv_sec)*1000000000+t.tv_nsec;}
int main(int argc,char**argv){
 if(argc!=2)return 2;
 constexpr uint32_t capacity=8<<20;constexpr size_t size=64+2*(16+size_t(capacity));
 const auto proc=std::string("/proc/")+argv[1];
 FILE*maps=fopen((proc+"/maps").c_str(),"r");if(!maps){perror("maps");return 3;}
 char*line=nullptr;size_t allocated=0;unsigned long long base=0;
 while(getline(&line,&allocated,maps)>0)if(std::string(line).find("memfd:coworkerd-lifecycle")!=std::string::npos){sscanf(line,"%llx-",&base);break;}
 free(line);fclose(maps);if(!base)return 4;
 int fd=open((proc+"/mem").c_str(),O_RDONLY);if(fd<0){perror("open memory");return 5;}
 auto read=[&](uint64_t offset,void*data,size_t length){return pread(fd,data,length,base+offset)==ssize_t(length);};
 uint32_t magic=0,cap=0;
 if(!read(8,&magic,4)||!read(12,&cap,4)||magic!=0x434c5743||cap!=capacity)return 6;
 signal(SIGTERM,stop);signal(SIGINT,stop);uint64_t last=0,samples=0,missed=0;
 while(!stopped){
  for(int attempt=0;attempt<8;++attempt){
   uint64_t published=0;if(!read(0,&published,8))return 7;
   if(published==0||published==last)break;
   const uint64_t b=64+(published%2)*(16+size_t(capacity));
   uint64_t before=0;if(!read(b,&before,8))return 7;if(before&1)continue;
   uint32_t length=0;if(!read(b+8,&length,4))return 7;if(length>capacity)continue;
   std::string copy(length,0);uint64_t after=0;if(!read(b+16,copy.data(),length)||!read(b,&after,8))return 7;
   if(after!=before)continue;
   if(last&&published>last+1)missed+=published-last-1;
   last=published;++samples;
   printf("{\"monotonicNs\":%llu,\"unixNs\":%llu,\"publication\":%llu,\"lifecycle\":%s}\n",
     (unsigned long long)now(CLOCK_MONOTONIC),(unsigned long long)now(CLOCK_REALTIME),(unsigned long long)published,copy.c_str());
   fflush(stdout);break;
  }
  timespec delay{0,20000000};nanosleep(&delay,nullptr);
 }
 fprintf(stderr,"{\"samples\":%llu,\"missedPublications\":%llu}\n",(unsigned long long)samples,(unsigned long long)missed);
 close(fd);return 0;
}
