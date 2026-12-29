target_sources(coworkerd-node PRIVATE node/data/departure-store.c++ node/data/departure.c++ node/data/owner-restart.c++
  node/data/retained-publisher.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/departure-store.c++ node/data/departure.c++ node/data/owner-restart.c++
  node/data/retained-publisher.c++ node/data/owner-restart-test.c++)

add_executable(coworkerd-data-departure-test EXCLUDE_FROM_ALL
  node/data/departure-test.c++ node/data/owner-recovery.c++
  node/data/departure-store.c++ node/data/shard-state.c++ node/data/terms.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-departure-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-departure COMMAND coworkerd-data-departure-test)
add_dependencies(check coworkerd-data-departure-test)

add_executable(coworkerd-data-departure-node-test EXCLUDE_FROM_ALL
  node/data/departure-node-test.c++ node/data/departure-store.c++ node/data/departure.c++
  node/data/leaving.c++ node/data/terms.c++ node/data/shard-state.c++ node/data/owner-recovery.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-departure-node-test PRIVATE coworkerd-data-bucket-history-tests)
foreach(case publication proposed dispatched selected-suffix retained-inventory self-retirement writer-replaced writer-epoch writer-released confirming-upload void-receipts inventory roster change-plan member-exit independent maintenance settled side-by-side taken-meanwhile maintenance-replacement)
  add_test(NAME data-departure-${case} COMMAND coworkerd-data-departure-node-test ${case})
endforeach()
add_dependencies(check coworkerd-data-departure-node-test)
