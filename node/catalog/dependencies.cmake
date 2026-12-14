target_sources(coworkerd-node PRIVATE node/catalog/dependencies.c++)

add_executable(coworkerd-dependencies-test EXCLUDE_FROM_ALL
  node/catalog/dependencies-test.c++ node/catalog/dependencies.c++
  node/catalog/tenant-catalog.c++)
target_link_libraries(coworkerd-dependencies-test PRIVATE common)
add_test(NAME dependencies COMMAND coworkerd-dependencies-test)
add_dependencies(check coworkerd-dependencies-test)
