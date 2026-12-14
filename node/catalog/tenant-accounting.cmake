target_sources(common PRIVATE node/catalog/tenant-accounting.c++)

add_executable(coworkerd-tenant-accounting-test EXCLUDE_FROM_ALL node/catalog/tenant-accounting-test.c++)
target_link_libraries(coworkerd-tenant-accounting-test PRIVATE common)
add_test(NAME tenant-accounting COMMAND coworkerd-tenant-accounting-test)
add_dependencies(check coworkerd-tenant-accounting-test)
