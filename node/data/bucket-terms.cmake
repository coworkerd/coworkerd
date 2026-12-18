add_executable(coworkerd-data-bucket-terms-test EXCLUDE_FROM_ALL
  node/data/bucket-terms-test.c++ node/data/owner-recovery.c++ node/data/terms.c++
  node/data/partner-log.c++ node/data/append-transfer.c++ node/data/data-peer.c++
  node/data/partner-round.c++ node/data/leaving.c++ node/data/shard-state.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-bucket-terms-test PRIVATE coworkerd-data-bucket-history-tests coworkerd-ltx)
add_test(NAME data-bucket-terms COMMAND coworkerd-data-bucket-terms-test)
add_dependencies(check coworkerd-data-bucket-terms-test)
