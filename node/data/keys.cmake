target_sources(coworkerd-node PRIVATE node/data/keys.c++)
target_sources(coworkerd-apiserver PRIVATE node/data/keys.c++)

# Compare placement with the running node for a fixed set of object ids.
add_executable(coworkerd-data-keys-test EXCLUDE_FROM_ALL node/data/keys-test.c++ node/data/keys.c++
  node/durable-shards.c++)
target_link_libraries(coworkerd-data-keys-test PRIVATE common)
add_test(NAME data-keys COMMAND coworkerd-data-keys-test
  "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/bucket-fill-keys.txt")
add_dependencies(check coworkerd-data-keys-test)
