add_executable(coworkerd-node-usage-test EXCLUDE_FROM_ALL node/catalog/node-usage-test.c++)
target_link_libraries(coworkerd-node-usage-test PRIVATE common)
add_test(NAME catalog-node-usage COMMAND coworkerd-node-usage-test)
add_dependencies(check coworkerd-node-usage-test)
