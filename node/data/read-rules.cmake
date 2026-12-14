target_sources(coworkerd-node PRIVATE node/data/read-rules.c++)

add_executable(coworkerd-data-read-rules-test EXCLUDE_FROM_ALL
  node/data/read-rules-test.c++ node/data/read-rules.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-read-rules-test PRIVATE common)
add_test(NAME data-read-rules COMMAND coworkerd-data-read-rules-test)
add_dependencies(check coworkerd-data-read-rules-test)
