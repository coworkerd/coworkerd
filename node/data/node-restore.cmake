target_sources(coworkerd-node PRIVATE node/data/node-restore.c++)

add_executable(coworkerd-data-node-restore-test EXCLUDE_FROM_ALL
  node/data/node-restore-test.c++ node/data/node-restore.c++
  node/data/restore-copy.c++ node/data/restore.c++)
target_link_libraries(coworkerd-data-node-restore-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-node-restore COMMAND coworkerd-data-node-restore-test)
add_dependencies(check coworkerd-data-node-restore-test)
