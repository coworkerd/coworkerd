add_executable(coworkerd-bucket-registry-test EXCLUDE_FROM_ALL apiserver/state/bucket-registry-test.c++)
target_link_libraries(coworkerd-bucket-registry-test PRIVATE coworkerd-control)
add_test(NAME state-bucket-registry COMMAND coworkerd-bucket-registry-test)
add_dependencies(check coworkerd-bucket-registry-test)
