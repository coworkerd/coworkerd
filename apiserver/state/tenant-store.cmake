target_sources(coworkerd-control PRIVATE apiserver/state/tenant-store.c++)

add_executable(coworkerd-tenant-store-test EXCLUDE_FROM_ALL apiserver/state/tenant-store-test.c++)
target_link_libraries(coworkerd-tenant-store-test PRIVATE coworkerd-control)
add_test(NAME tenant-store COMMAND coworkerd-tenant-store-test)
add_dependencies(check coworkerd-tenant-store-test)
