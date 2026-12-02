#define _GNU_SOURCE
#include <fcntl.h>
#include <link.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>
static _Atomic uintptr_t tracked[4096];
static int output=-1,enabled;
static pid_t owner;
static uintptr_t base;
static size_t pageSize;
static volatile sig_atomic_t plateau;
static void event(uint64_t type,uintptr_t ptr,size_t size,size_t value){uint64_t e[32]={type,getpid(),syscall(SYS_gettid),ptr,size,value,base};if(write(output,e,sizeof(e))!=sizeof(e))_exit(121);}
static unsigned hash(uintptr_t p){return ((p>>12)^(p>>24))&4095;}
static void add(void* p,size_t size){
 if(!enabled||getpid()!=owner||!p||size!=65536)return;
 unsigned at=hash((uintptr_t)p);
 for(unsigned i=0;i<4096;i++){uintptr_t v=atomic_load(&tracked[(at+i)&4095]);if(v<=1 && atomic_compare_exchange_strong(&tracked[(at+i)&4095],&v,(uintptr_t)p)){event(1,(uintptr_t)p,size,0);return;}}
 _exit(122);
}
static void drop(void* p){
 if(!enabled||getpid()!=owner||!p)return;unsigned at=hash((uintptr_t)p);
 for(unsigned i=0;i<4096;i++){uintptr_t v=atomic_load(&tracked[(at+i)&4095]);if(v==0)return;if(v==(uintptr_t)p&&atomic_compare_exchange_strong(&tracked[(at+i)&4095],&v,1)){event(2,(uintptr_t)p,0,0);return;}}
}
static void snapshot(int signal){
 unsigned stage=++plateau;event(3,stage,0,0);
 for(unsigned i=0;i<4096;i++){
  uintptr_t p=atomic_load(&tracked[i]);if(p<=1)continue;
  uintptr_t start=p&~(pageSize-1);size_t pages=(p+65536-start+pageSize-1)/pageSize;
  unsigned char bits[32]={0};if(pages>32)_exit(123);
  long result=syscall(SYS_mincore,(void*)start,pages*pageSize,bits);
  uint64_t mask=0,count=0;for(size_t j=0;j<pages;j++)if(bits[j]&1){mask|=1ull<<j;count++;}
  uint64_t e[32]={6,getpid(),syscall(SYS_gettid),p,65536,count,start,mask,pageSize,pages,(uint64_t)result,stage};
  if(write(output,e,sizeof(e))!=sizeof(e))_exit(124);
 }
 event(7,stage,0,0);fsync(output);
}
#ifndef NODE_PROFILE
static int findbase(struct dl_phdr_info* i,size_t size,void* d){if(!i->dlpi_name||!*i->dlpi_name){base=i->dlpi_addr;return 1;}return 0;}
static void allocated(const void* i){struct{void* p;size_t n,a;}v;memcpy(&v,i,sizeof(v));add(v.p,v.n);}
static void freed(const void* i){void* p;memcpy(&p,i,sizeof(p));drop(p);}
#else
extern void* __libc_malloc(size_t);
extern void* __libc_calloc(size_t,size_t);
extern void* __libc_realloc(void*,size_t);
extern void __libc_free(void*);
void* malloc(size_t n){void*p=__libc_malloc(n);add(p,n);return p;}
void* calloc(size_t n,size_t s){void*p=__libc_calloc(n,s);if(!s||n<=SIZE_MAX/s)add(p,n*s);return p;}
void free(void*p){drop(p);__libc_free(p);}
void* realloc(void*p,size_t n){void*q=__libc_realloc(p,n);if(q||!n){drop(p);add(q,n);}return q;}
#endif
__attribute__((constructor)) static void begin(){
 char path[4096];ssize_t n=readlink("/proc/self/exe",path,sizeof(path)-1);if(n<=0)return;path[n]=0;
 const char*name=strrchr(path,'/');name=name?name+1:path;
#ifdef NODE_PROFILE
 if(strcmp(name,"coworkerd"))return;const char*role="node";
#else
 if(strcmp(name,"coworkerd-threaded"))return;const char*role="child";
#endif
 owner=getpid();pageSize=sysconf(_SC_PAGESIZE);snprintf(path,sizeof(path),"/profiles/resident-%s-%ld.bin",role,(long)getpid());
 output=open(path,O_CREAT|O_EXCL|O_WRONLY|O_APPEND|O_CLOEXEC,0666);if(output<0)_exit(125);
#ifndef NODE_PROFILE
 FILE*f=fopen("/profiles/modern-offsets.txt","r");unsigned long a,b,m,fr;if(!f||fscanf(f,"%lx %lx %lx %lx",&a,&b,&m,&fr)!=4)_exit(126);fclose(f);
 dl_iterate_phdr(findbase,0);typedef _Bool(*Add)(void(*)(const void*));
 int x=((Add)(base+a))(allocated),y=((Add)(base+b))(freed);if(!x||!y)_exit(127);event(4,a,x,y);
 enabled=1;void*p=((void*(*)(size_t))(base+m))(65536);event(5,(uintptr_t)p,65536,0);((void(*)(void*))(base+fr))(p);
#else
 event(4,0,1,1);enabled=1;void*p=malloc(65536);event(5,(uintptr_t)p,65536,0);free(p);
#endif
 signal(SIGUSR2,snapshot);
}
