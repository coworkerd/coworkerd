add_executable(coworkerd-bucket-inventory-test EXCLUDE_FROM_ALL
  apiserver/state/bucket-inventory-test.c++ apiserver/state/tenant-inventory.c++)
target_link_libraries(coworkerd-bucket-inventory-test PRIVATE common)
add_test(NAME state-bucket-inventory COMMAND coworkerd-bucket-inventory-test)
add_dependencies(check coworkerd-bucket-inventory-test)
