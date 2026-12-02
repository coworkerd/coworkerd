#define _GNU_SOURCE
#include <execinfo.h>
#include <fcntl.h>
#include <link.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>
// Diagnostic event log: fixed 32 uint64 words, native little endian.
// type 1 = allocation, 2 = free, 3 = plateau, 4 = installation, 5 = self-test.
static int output=-1;
static uintptr_t base;
static __thread int busy;
static volatile sig_atomic_t plateau;
static int findbase(struct dl_phdr_info* info,size_t size,void* data){
 if(!info->dlpi_name || !*info->dlpi_name){base=info->dlpi_addr;return 1;}return 0;
}
static void emit(uint64_t type,uintptr_t ptr,size_t requested,size_t allocated,int stack){
 if(output<0 || busy)return;busy=1;
 uint64_t event[32]={type,(uint64_t)getpid(),(uint64_t)syscall(SYS_gettid),ptr,requested,allocated,base,0};
 if(stack){void* pcs[24];int depth=backtrace(pcs,24);event[7]=depth;for(int i=0;i<depth;i++)event[8+i]=(uintptr_t)pcs[i];}
 ssize_t n=write(output,event,sizeof(event));if(n!=sizeof(event))_exit(121);
 busy=0;
}
static void allocated(const void* info){
 struct {void* ptr;size_t requested,allocated;} fields;memcpy(&fields,info,sizeof(fields));
 emit(1,(uintptr_t)fields.ptr,fields.requested,fields.allocated,1);
}
static void freed(const void* info){void* ptr;memcpy(&ptr,info,sizeof(ptr));emit(2,(uintptr_t)ptr,0,0,0);}
static void snapshot(int signal){
 uint64_t event[32]={3,(uint64_t)getpid(),(uint64_t)syscall(SYS_gettid),(uint64_t)++plateau,0,0,base,0};
 if(write(output,event,sizeof(event))!=sizeof(event))_exit(126);fsync(output);
}
__attribute__((constructor)) static void begin(){
 char exe[4096];ssize_t n=readlink("/proc/self/exe",exe,sizeof(exe)-1);if(n<=0)return;exe[n]=0;
 const char* name=strrchr(exe,'/');name=name?name+1:exe;if(strcmp(name,"coworkerd-threaded"))return;
 FILE* config=fopen("/profiles/modern-offsets.txt","r");if(!config)_exit(122);
 unsigned long addNew,addDelete,mallocOffset,freeOffset;
 if(fscanf(config,"%lx %lx %lx %lx",&addNew,&addDelete,&mallocOffset,&freeOffset)!=4)_exit(123);fclose(config);
 dl_iterate_phdr(findbase,0);void* warm[24];backtrace(warm,24);
 char path[256];snprintf(path,sizeof(path),"/profiles/modern-%ld.bin",(long)getpid());
 output=open(path,O_CREAT|O_EXCL|O_WRONLY|O_APPEND|O_CLOEXEC,0666);if(output<0)_exit(124);
 typedef _Bool (*Add)(void(*)(const void*));
 int a=((Add)(base+addNew))(allocated), b=((Add)(base+addDelete))(freed);
 emit(4,addNew,a,b,0);if(!a||!b)_exit(125);
 signal(SIGUSR2,snapshot);
 void* test=((void*(*)(size_t))(base+mallocOffset))(12345);
 emit(5,(uintptr_t)test,12345,0,0);
 ((void(*)(void*))(base+freeOffset))(test);
}
