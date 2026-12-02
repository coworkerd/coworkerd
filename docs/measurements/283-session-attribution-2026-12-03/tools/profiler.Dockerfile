FROM coworkerd-toolchain-81
RUN apt-get update && apt-get install -y --no-install-recommends linux-perf gdb heaptrack libgoogle-perftools-dev python3 binutils && rm -rf /var/lib/apt/lists/*
