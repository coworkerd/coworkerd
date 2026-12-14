target_sources(coworkerd-control PRIVATE apiserver/state/tenant-inventory.c++)

add_executable(coworkerd-tenant-inventory-test EXCLUDE_FROM_ALL apiserver/state/tenant-inventory-test.c++)
target_link_libraries(coworkerd-tenant-inventory-test PRIVATE coworkerd-control)
add_test(NAME tenant-inventory COMMAND coworkerd-tenant-inventory-test)
add_dependencies(check coworkerd-tenant-inventory-test)
