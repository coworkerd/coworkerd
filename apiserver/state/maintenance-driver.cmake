add_executable(coworkerd-maintenance-driver-test EXCLUDE_FROM_ALL apiserver/state/maintenance-driver-test.c++)
target_link_libraries(coworkerd-maintenance-driver-test PRIVATE coworkerd-control)
add_test(NAME state-maintenance-driver COMMAND coworkerd-maintenance-driver-test)
add_dependencies(check coworkerd-maintenance-driver-test)
