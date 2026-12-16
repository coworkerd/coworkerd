add_executable(coworkerd-namespace-requests-test EXCLUDE_FROM_ALL apiserver/state/namespace-requests-test.c++)
target_link_libraries(coworkerd-namespace-requests-test PRIVATE coworkerd-control)
add_test(NAME state-namespace-requests COMMAND coworkerd-namespace-requests-test)
add_dependencies(check coworkerd-namespace-requests-test)
