target_sources(coworkerd-node PRIVATE node/data/restore-copy.c++)

add_executable(coworkerd-data-restore-copy-test EXCLUDE_FROM_ALL node/data/restore-copy-test.c++
  node/data/restore-copy.c++ node/data/restore.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-restore-copy-test PRIVATE common)
add_test(NAME data-restore-copy COMMAND coworkerd-data-restore-copy-test)
add_dependencies(check coworkerd-data-restore-copy-test)
