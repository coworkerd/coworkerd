add_executable(coworkerd-data-bucket-open-test EXCLUDE_FROM_ALL
  node/data/bucket-open-test.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-bucket-open-test PRIVATE common)
add_test(NAME data-bucket-open COMMAND coworkerd-data-bucket-open-test)
add_dependencies(check coworkerd-data-bucket-open-test)
