// The node executes the launcher through a close-on-exec fd, so this wrapper must be an ELF binary.
// The real launcher receives the original arguments and keeps the child PID and all sandbox setup.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int main(int argc, char **argv) {
  char launcher[] = "/opt/coworkerd/bin/coworkerd-launcher";
  char tracer[] = "/usr/bin/strace";
  argv[0] = launcher;
  for (int i = 1; i < argc && strcmp(argv[i], "--") != 0; ++i) {
    if (strcmp(argv[i], "--threaded") != 0) continue;

    char output[100];
    snprintf(output, sizeof(output), "/profiles/coworkerd-threaded-%ld.trace", (long)getpid());
    char *options[] = {tracer, "-D", "-f", "-ttt", "-qq", "-yy", "-s", "200", "-o", output};
    const size_t count = sizeof(options) / sizeof(options[0]);
    char **trace = calloc(count + (size_t)argc + 1, sizeof(*trace));
    if (!trace) {
      perror("allocate strace arguments");
      return 125;
    }
    memcpy(trace, options, sizeof(options));
    memcpy(trace + count, argv, (size_t)argc * sizeof(*argv));
    execv(tracer, trace);
    perror(tracer);
    return 125;
  }
  execv(launcher, argv);
  perror(launcher);
  return 125;
}
