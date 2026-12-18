add_executable(coworkerd-bucket-maintenance-test EXCLUDE_FROM_ALL apiserver/state/bucket-maintenance-test.c++)
target_link_libraries(coworkerd-bucket-maintenance-test PRIVATE coworkerd-control)
add_test(NAME state-bucket-maintenance COMMAND coworkerd-bucket-maintenance-test)
add_dependencies(check coworkerd-bucket-maintenance-test)
