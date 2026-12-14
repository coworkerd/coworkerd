target_sources(common PRIVATE node/catalog/runtime-consumers.c++)

add_executable(coworkerd-runtime-consumers-test EXCLUDE_FROM_ALL
  node/catalog/runtime-consumers-test.c++ node/catalog/tenant-catalog.c++
  node/data/keys.c++ node/durable-shards.c++)
target_link_libraries(coworkerd-runtime-consumers-test PRIVATE common)
add_test(NAME runtime-consumers COMMAND coworkerd-runtime-consumers-test)
add_dependencies(check coworkerd-runtime-consumers-test)
