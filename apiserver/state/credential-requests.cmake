add_executable(coworkerd-credential-requests-test EXCLUDE_FROM_ALL apiserver/state/credential-requests-test.c++)
target_link_libraries(coworkerd-credential-requests-test PRIVATE coworkerd-control)
add_test(NAME state-credential-requests COMMAND coworkerd-credential-requests-test)
add_dependencies(check coworkerd-credential-requests-test)
