add_executable(coworkerd-usage-history-test EXCLUDE_FROM_ALL node/catalog/bucket-accounting-test.c++)
target_link_libraries(coworkerd-usage-history-test PRIVATE common)
add_test(NAME state-usage-history COMMAND coworkerd-usage-history-test)
add_dependencies(check coworkerd-usage-history-test)
