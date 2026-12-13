add_executable(coworkerd-data-bucket-terms-test EXCLUDE_FROM_ALL
  node/data/bucket-terms-test.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-bucket-terms-test PRIVATE common)
add_test(NAME data-bucket-terms COMMAND coworkerd-data-bucket-terms-test)
add_dependencies(check coworkerd-data-bucket-terms-test)
