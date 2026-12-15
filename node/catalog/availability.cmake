target_sources(coworkerd-node PRIVATE node/catalog/availability.c++)

add_executable(coworkerd-availability-test EXCLUDE_FROM_ALL
  node/catalog/availability-test.c++ node/catalog/availability.c++ node/catalog/tenant-catalog.c++)
target_link_libraries(coworkerd-availability-test PRIVATE common)
add_test(NAME tenant-availability COMMAND coworkerd-availability-test)
add_dependencies(check coworkerd-availability-test)
