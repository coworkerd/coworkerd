// Diagnostic-only preload: snapshots requested live allocations for node and child.
// This intentionally changes the allocator; never use its timings as production rates.
#include <gperftools/heap-profiler.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
static void dump(int) { HeapProfilerDump("283 plateau signal"); }
__attribute__((constructor)) static void begin() {
  char path[4096];
  auto n = readlink("/proc/self/exe", path, sizeof(path)-1);
  if (n <= 0) return;
  path[n] = 0;
  const char* base = strrchr(path, '/'); base = base ? base+1 : path;
  if (strcmp(base,"coworkerd") && strcmp(base,"coworkerd-threaded")) return;
  char prefix[256]; snprintf(prefix,sizeof(prefix),"/profiles/%s-%ld",base,(long)getpid());
  HeapProfilerStart(prefix);
  signal(SIGUSR2, dump);
}
