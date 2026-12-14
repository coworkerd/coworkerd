target_sources(common PRIVATE common/state/tenant-ids.c++)

add_executable(coworkerd-tenant-ids-test EXCLUDE_FROM_ALL common/state/tenant-ids-test.c++)
target_link_libraries(coworkerd-tenant-ids-test PRIVATE common)
add_test(NAME tenant-ids COMMAND coworkerd-tenant-ids-test)
add_dependencies(check coworkerd-tenant-ids-test)
