add_executable(coworkerd-control-admission-test EXCLUDE_FROM_ALL apiserver/state/control-admission-test.c++)
target_link_libraries(coworkerd-control-admission-test PRIVATE coworkerd-control)
add_test(NAME state-control-admission COMMAND coworkerd-control-admission-test)
add_dependencies(check coworkerd-control-admission-test)
