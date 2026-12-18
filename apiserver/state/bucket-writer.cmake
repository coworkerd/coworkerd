add_executable(coworkerd-bucket-writer-test EXCLUDE_FROM_ALL apiserver/state/bucket-writer-test.c++)
target_link_libraries(coworkerd-bucket-writer-test PRIVATE coworkerd-control)
add_test(NAME state-bucket-writer COMMAND coworkerd-bucket-writer-test)
add_dependencies(check coworkerd-bucket-writer-test)
