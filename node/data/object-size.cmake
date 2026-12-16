add_executable(coworkerd-data-object-size-test EXCLUDE_FROM_ALL
  node/data/object-size-test.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-object-size-test PRIVATE common)
add_test(NAME data-object-size COMMAND coworkerd-data-object-size-test)
add_dependencies(check coworkerd-data-object-size-test)
