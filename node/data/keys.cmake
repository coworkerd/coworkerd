target_sources(coworkerd-node PRIVATE node/data/keys.c++)

add_executable(coworkerd-data-keys-test EXCLUDE_FROM_ALL node/data/keys-test.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-keys-test PRIVATE common)
add_test(NAME data-keys COMMAND coworkerd-data-keys-test)
add_dependencies(check coworkerd-data-keys-test)
