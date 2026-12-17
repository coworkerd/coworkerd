add_executable(coworkerd-worker-upload-test EXCLUDE_FROM_ALL apiserver/state/worker-upload-test.c++)
target_link_libraries(coworkerd-worker-upload-test PRIVATE coworkerd-control)
add_test(NAME state-worker-upload COMMAND coworkerd-worker-upload-test)
add_dependencies(check coworkerd-worker-upload-test)
