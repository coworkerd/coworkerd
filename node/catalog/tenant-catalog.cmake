target_sources(coworkerd-node PRIVATE node/catalog/tenant-catalog.c++)

add_executable(coworkerd-tenant-catalog-test EXCLUDE_FROM_ALL
  node/catalog/tenant-catalog-test.c++ node/catalog/tenant-catalog.c++)
target_link_libraries(coworkerd-tenant-catalog-test PRIVATE common)
add_test(NAME tenant-catalog COMMAND coworkerd-tenant-catalog-test)
add_dependencies(check coworkerd-tenant-catalog-test)
