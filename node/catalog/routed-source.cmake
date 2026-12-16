target_sources(coworkerd-node PRIVATE node/catalog/routed-source.c++)

add_executable(coworkerd-routed-source-test EXCLUDE_FROM_ALL
  node/catalog/routed-source-test.c++ node/catalog/routed-source.c++)
target_link_libraries(coworkerd-routed-source-test PRIVATE common)
add_test(NAME catalog-routed-source COMMAND coworkerd-routed-source-test)
add_dependencies(check coworkerd-routed-source-test)
