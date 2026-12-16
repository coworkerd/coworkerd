target_sources(coworkerd-node PRIVATE node/data/data-state.c++)

add_executable(coworkerd-data-state-test EXCLUDE_FROM_ALL
  node/data/data-state-test.c++ node/data/data-state.c++ node/data/shard-state.c++
  node/data/terms.c++ node/data/keys.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-state-test PRIVATE common)
add_test(NAME data-state COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/node/data/data-state.test.mjs" "$<TARGET_FILE:coworkerd-data-state-test>")
add_dependencies(check coworkerd-data-state-test)
