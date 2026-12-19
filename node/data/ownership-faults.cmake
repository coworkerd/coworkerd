add_executable(coworkerd-ownership-faults-test EXCLUDE_FROM_ALL
  node/data/ownership-faults-test.c++ node/data/departure-store.c++ node/data/departure.c++
  node/data/leaving.c++ node/data/terms.c++ node/data/shard-state.c++ node/data/owner-recovery.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-ownership-faults-test PRIVATE coworkerd-data-bucket-history-tests)
add_dependencies(check coworkerd-ownership-faults-test)
foreach(rule IN ITEMS T4 E5 E1-E2 T1b E4 T3 R2 P1-P3)
  add_test(NAME "ownership-fault-${rule}" COMMAND coworkerd-ownership-faults-test ${rule})
endforeach()
