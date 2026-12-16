target_sources(coworkerd-node PRIVATE node/data/owner-log.c++)

add_executable(coworkerd-data-owner-log-test EXCLUDE_FROM_ALL
  node/data/owner-log-test.c++ node/data/owner-log.c++ node/data/commit-guard.c++
  node/data/data-state.c++ node/data/shard-state.c++ node/data/terms.c++ node/data/keys.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-owner-log-test PRIVATE common)
add_test(NAME data-owner-log COMMAND coworkerd-data-owner-log-test)
add_dependencies(check coworkerd-data-owner-log-test)
