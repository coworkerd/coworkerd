target_sources(coworkerd-control PRIVATE apiserver/state/tenant-maintenance.c++)

add_executable(coworkerd-tenant-maintenance-test EXCLUDE_FROM_ALL apiserver/state/tenant-maintenance-test.c++)
target_link_libraries(coworkerd-tenant-maintenance-test PRIVATE coworkerd-control)
add_test(NAME tenant-maintenance COMMAND coworkerd-tenant-maintenance-test)
add_dependencies(check coworkerd-tenant-maintenance-test)
