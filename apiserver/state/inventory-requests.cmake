add_executable(coworkerd-inventory-requests-test EXCLUDE_FROM_ALL apiserver/state/inventory-requests-test.c++)
target_link_libraries(coworkerd-inventory-requests-test PRIVATE coworkerd-control)
add_test(NAME state-inventory-requests COMMAND coworkerd-inventory-requests-test)
add_dependencies(check coworkerd-inventory-requests-test)
