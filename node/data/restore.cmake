target_sources(coworkerd-node PRIVATE node/data/restore.c++)

add_executable(coworkerd-data-restore-test EXCLUDE_FROM_ALL node/data/restore-test.c++
  node/data/restore.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-restore-test PRIVATE common)
add_test(NAME data-restore COMMAND coworkerd-data-restore-test)
add_dependencies(check coworkerd-data-restore-test)
