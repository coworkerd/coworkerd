add_executable(coworkerd-bucket-tenant-storage-test EXCLUDE_FROM_ALL apiserver/state/bucket-tenant-storage-test.c++)
target_link_libraries(coworkerd-bucket-tenant-storage-test PRIVATE coworkerd-control)
add_test(NAME state-bucket-tenant-storage COMMAND coworkerd-bucket-tenant-storage-test)
add_dependencies(check coworkerd-bucket-tenant-storage-test)
