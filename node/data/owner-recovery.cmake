target_sources(coworkerd-node PRIVATE node/data/owner-recovery.c++ node/data/owner-files.c++
  node/data/journal-entry.c++ node/data/owner-inventory.c++ node/data/owner-handover.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/owner-recovery.c++ node/data/owner-files.c++
  node/data/journal-entry.c++ node/data/owner-inventory.c++ node/data/owner-handover.c++)

add_executable(coworkerd-data-owner-recovery-test EXCLUDE_FROM_ALL
  node/data/owner-recovery-test.c++ node/data/terms.c++ node/data/owner-recovery.c++ node/data/owner-files.c++
  node/data/journal-entry.c++ node/data/owner-inventory.c++ node/data/owner-log.c++
  node/data/commit-guard.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-owner-recovery-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-owner-recovery COMMAND coworkerd-data-owner-recovery-test)
add_dependencies(check coworkerd-data-owner-recovery-test)

add_executable(coworkerd-data-owner-handover-test EXCLUDE_FROM_ALL
  node/data/owner-handover-test.c++ node/data/facet-registry.c++ node/data/replay-job.c++ node/data/cached-position.c++
  node/data/owner-handover.c++ node/data/uploader.c++ node/data/owner-log.c++ node/data/commit-guard.c++
  node/data/owner-recovery.c++ node/data/owner-files.c++ node/data/journal-entry.c++
  node/data/terms.c++ node/data/owner-inventory.c++
  node/data/open-image.c++ node/data/open-boundary.c++ node/data/recovered-position.c++
  node/data/upload-pruning.c++ node/data/lazy-open.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-owner-handover-test PRIVATE coworkerd-data-bucket-history-tests coworkerd-ltx)
add_test(NAME data-owner-handover COMMAND coworkerd-data-owner-handover-test)
add_test(NAME data-owner-selected-replay COMMAND coworkerd-data-owner-handover-test selected-replay)
add_dependencies(check coworkerd-data-owner-handover-test)
add_test(NAME data-owner-handover-noise COMMAND coworkerd-data-owner-handover-test noise)
