add_executable(coworkerd-deployment-write-test EXCLUDE_FROM_ALL apiserver/state/deployment-write-test.c++)
target_link_libraries(coworkerd-deployment-write-test PRIVATE coworkerd-control)
add_test(NAME state-deployment-write COMMAND coworkerd-deployment-write-test)
add_dependencies(check coworkerd-deployment-write-test)
