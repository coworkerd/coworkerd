add_executable(coworkerd-data-node-partners-test EXCLUDE_FROM_ALL
  node/data/node-partners-test.c++ node/data/alarm-hints.c++
  node/data/leaving.c++ node/data/terms.c++ node/data/keys.c++ node/data/shard-state.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-node-partners-test PRIVATE common coworkerd-ltx)
add_test(NAME data-node-partners COMMAND coworkerd-data-node-partners-test)
add_dependencies(check coworkerd-data-node-partners-test)
