add_executable(coworkerd-data-object-size-test EXCLUDE_FROM_ALL
  node/data/object-size-test.c++ node/data/commit-guard.c++ node/data/terms.c++
  node/data/owner-recovery.c++ node/data/owner-files.c++ node/data/owner-log.c++
  node/data/journal-entry.c++ node/data/owner-inventory.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-object-size-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-object-size COMMAND coworkerd-data-object-size-test)
add_dependencies(check coworkerd-data-object-size-test)
