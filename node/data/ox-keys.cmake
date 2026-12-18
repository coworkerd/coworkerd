# Read-only helper for independent cluster probes. No daemon or network client.
add_executable(coworkerd-data-ox-keys EXCLUDE_FROM_ALL
  node/data/ox-keys.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-ox-keys PRIVATE common)
add_test(NAME data-ox-keys COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/node/data/ox-keys.test.mjs" $<TARGET_FILE:coworkerd-data-ox-keys>)
add_dependencies(check coworkerd-data-ox-keys)
