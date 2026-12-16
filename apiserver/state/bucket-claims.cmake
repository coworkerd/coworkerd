add_executable(coworkerd-bucket-claims-test EXCLUDE_FROM_ALL apiserver/state/bucket-claims-test.c++)
target_link_libraries(coworkerd-bucket-claims-test PRIVATE coworkerd-control)
add_test(NAME state-bucket-claims COMMAND coworkerd-bucket-claims-test)
add_dependencies(check coworkerd-bucket-claims-test)
