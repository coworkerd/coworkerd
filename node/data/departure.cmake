add_executable(coworkerd-data-departure-test EXCLUDE_FROM_ALL
  node/data/departure-test.c++)
target_link_libraries(coworkerd-data-departure-test PRIVATE common)
add_test(NAME data-departure COMMAND coworkerd-data-departure-test)
add_dependencies(check coworkerd-data-departure-test)
