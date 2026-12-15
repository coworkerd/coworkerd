target_sources(coworkerd-node PRIVATE node/catalog/namespace-owner.c++)

add_executable(coworkerd-namespace-owner-test EXCLUDE_FROM_ALL
  node/catalog/namespace-owner-test.c++ node/catalog/namespace-owner.c++
  node/catalog/tenant-catalog.c++
  node/data/keys.c++ node/data/alarm-hints.c++ node/durable-shards.c++)
target_link_libraries(coworkerd-namespace-owner-test PRIVATE common)
add_test(NAME namespace-owner COMMAND coworkerd-namespace-owner-test)
add_dependencies(check coworkerd-namespace-owner-test)
