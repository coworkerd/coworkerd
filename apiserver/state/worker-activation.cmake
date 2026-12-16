add_executable(coworkerd-worker-activation-test EXCLUDE_FROM_ALL apiserver/state/worker-activation-test.c++)
target_link_libraries(coworkerd-worker-activation-test PRIVATE coworkerd-control)
add_test(NAME state-worker-activation COMMAND coworkerd-worker-activation-test)
add_dependencies(check coworkerd-worker-activation-test)
