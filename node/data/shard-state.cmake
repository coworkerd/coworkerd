target_sources(coworkerd-node PRIVATE node/data/shard-state.c++)

add_executable(coworkerd-data-shard-state-test EXCLUDE_FROM_ALL
  node/data/shard-state-test.c++ node/data/shard-state.c++ node/data/terms.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-shard-state-test PRIVATE common)
add_test(NAME data-shard-state COMMAND coworkerd-data-shard-state-test)
add_dependencies(check coworkerd-data-shard-state-test)
