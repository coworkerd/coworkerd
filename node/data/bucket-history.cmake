target_sources(coworkerd-node PRIVATE node/data/bucket-history.c++)

add_library(coworkerd-data-bucket-history-tests STATIC EXCLUDE_FROM_ALL
  node/data/bucket-history.c++ node/data/read-rules.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-bucket-history-tests PUBLIC common)

add_executable(coworkerd-data-bucket-history-test EXCLUDE_FROM_ALL node/data/bucket-history-test.c++)
target_link_libraries(coworkerd-data-bucket-history-test PRIVATE coworkerd-ltx coworkerd-data-bucket-history-tests)
add_test(NAME data-bucket-history COMMAND coworkerd-data-bucket-history-test)
add_dependencies(check coworkerd-data-bucket-history-test)
