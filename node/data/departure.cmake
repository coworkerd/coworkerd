target_sources(coworkerd-node PRIVATE node/data/departure-store.c++ node/data/owner-restart.c++
  node/data/retained-root.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/departure-store.c++ node/data/owner-restart.c++
  node/data/retained-root.c++ node/data/owner-restart-test.c++)

add_executable(coworkerd-data-departure-test EXCLUDE_FROM_ALL
  node/data/departure-test.c++ node/data/owner-recovery.c++
  node/data/departure-store.c++ node/data/shard-state.c++ node/data/terms.c++)
target_link_libraries(coworkerd-data-departure-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-departure COMMAND coworkerd-data-departure-test)
add_dependencies(check coworkerd-data-departure-test)
