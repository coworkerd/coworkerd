target_sources(coworkerd-node PRIVATE node/data/owner-recovery.c++)

add_executable(coworkerd-data-owner-recovery-test EXCLUDE_FROM_ALL
  node/data/owner-recovery-test.c++ node/data/owner-recovery.c++)
target_link_libraries(coworkerd-data-owner-recovery-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-owner-recovery COMMAND coworkerd-data-owner-recovery-test)
add_dependencies(check coworkerd-data-owner-recovery-test)
