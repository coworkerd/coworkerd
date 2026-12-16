add_executable(coworkerd-tenant-patch-test EXCLUDE_FROM_ALL apiserver/state/tenant-patch-test.c++)
target_link_libraries(coworkerd-tenant-patch-test PRIVATE coworkerd-control)
add_test(NAME state-tenant-patch COMMAND coworkerd-tenant-patch-test)
add_dependencies(check coworkerd-tenant-patch-test)
