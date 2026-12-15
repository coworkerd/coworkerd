add_executable(coworkerd-epoch-publisher-test EXCLUDE_FROM_ALL
  node/catalog/epoch-publisher-test.c++ node/data/shard-state.c++ node/data/keys.c++)
target_link_libraries(coworkerd-epoch-publisher-test PRIVATE common)
add_test(NAME catalog-epoch-publisher COMMAND coworkerd-epoch-publisher-test)
add_dependencies(check coworkerd-epoch-publisher-test)

add_test(NAME node-membership-verified-epoch COMMAND coworkerd-membership-test verified-epoch)
set_tests_properties(node-membership-verified-epoch PROPERTIES TIMEOUT 30)
