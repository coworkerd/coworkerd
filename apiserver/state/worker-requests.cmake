add_executable(coworkerd-worker-requests-test EXCLUDE_FROM_ALL apiserver/state/worker-requests-test.c++)
target_link_libraries(coworkerd-worker-requests-test PRIVATE coworkerd-control)
add_test(NAME state-worker-requests COMMAND coworkerd-worker-requests-test)
add_dependencies(check coworkerd-worker-requests-test)
