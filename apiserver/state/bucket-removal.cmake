add_executable(coworkerd-bucket-removal-test EXCLUDE_FROM_ALL apiserver/state/bucket-removal-test.c++)
target_link_libraries(coworkerd-bucket-removal-test PRIVATE coworkerd-control)
add_test(NAME state-bucket-removal COMMAND coworkerd-bucket-removal-test)
add_dependencies(check coworkerd-bucket-removal-test)
