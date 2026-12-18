add_executable(coworkerd-data-partner-coverage-test EXCLUDE_FROM_ALL
  node/data/partner-coverage-test.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-partner-coverage-test PRIVATE common)
add_test(NAME data-partner-coverage COMMAND coworkerd-data-partner-coverage-test)
add_dependencies(check coworkerd-data-partner-coverage-test)
