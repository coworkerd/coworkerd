target_sources(coworkerd-node PRIVATE node/data/facet-registry.c++)

add_executable(coworkerd-data-facet-registry-test EXCLUDE_FROM_ALL
  node/data/facet-registry-test.c++ node/data/facet-registry.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-facet-registry-test PRIVATE common)
add_test(NAME data-facet-registry COMMAND coworkerd-data-facet-registry-test)
add_dependencies(check coworkerd-data-facet-registry-test)
