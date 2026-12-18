target_sources(coworkerd-node PRIVATE node/data/node-transfer.c++ node/data/owner-delivery.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/node-transfer.c++ node/data/owner-delivery.c++)

target_sources(coworkerd-node PRIVATE node/data/node-finish.c++ node/data/local-partner.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/local-partner.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/node-finish.c++ node/data/partner-round.c++)

add_executable(coworkerd-data-node-sessions-test EXCLUDE_FROM_ALL
  node/data/node-sessions-test.c++ node/data/node-transfer.c++ node/data/owner-delivery.c++
  node/data/append-transfer.c++ node/data/node-finish.c++ node/data/partner-round.c++
  node/data/terms.c++ node/data/keys.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++"
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-node-sessions-test PRIVATE common)
add_test(NAME data-node-sessions COMMAND coworkerd-data-node-sessions-test)
add_dependencies(check coworkerd-data-node-sessions-test)
