# External ledger coverage diagnostic

The no-new-V8 candidate still misses Wasm memory. In the 32 MiB fixture, a Wasm memory grows from one page to 1024 pages, without reading its buffer. The script completes: V8 total external memory is 67,108,864 bytes, HeapStatistics external is zero, and allocator-owned is zero. The MEMORY assertion fails. These are diagnostic counts, not throughput.

Pinned V8 wasm-objects.cc creates CppGCManaged<BackingStore> with an estimated byte size and updates it on growth. objects/managed.h charges its own ExternalMemoryAccounter, outside JSG's ledger. Thus the earlier kernel-only adjustment audit did not establish full coverage.

The initial no-context refused-size fixture crash is retained. Entering a context fixes that fixture; the next run passes the refused-size and stale-clear assertions, with 10 threaded tests passing and only Wasm failing. JSG adjustment tests also pass. No full-suite or cross-architecture acceptance is claimed. Logs retain failures and replace local build paths with placeholders; result.json contains original log hashes.
