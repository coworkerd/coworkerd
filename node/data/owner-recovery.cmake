target_sources(coworkerd-node PRIVATE node/data/owner-recovery.c++ node/data/owner-files.c++
  node/data/journal-entry.c++ node/data/owner-inventory.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/owner-recovery.c++ node/data/owner-files.c++
  node/data/journal-entry.c++ node/data/owner-inventory.c++)

add_executable(coworkerd-data-owner-recovery-test EXCLUDE_FROM_ALL
  node/data/owner-recovery-test.c++ node/data/terms.c++ node/data/owner-recovery.c++ node/data/owner-files.c++
  node/data/journal-entry.c++ node/data/owner-inventory.c++ node/data/owner-log.c++
  node/data/commit-guard.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-owner-recovery-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-owner-recovery COMMAND coworkerd-data-owner-recovery-test)
add_dependencies(check coworkerd-data-owner-recovery-test)
