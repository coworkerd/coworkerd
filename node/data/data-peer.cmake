target_sources(coworkerd-node PRIVATE node/data/data-peer.c++ node/data/node-sessions.c++
  node/data/data-hooks.c++ node/data/node-inbound.c++)

target_compile_definitions(coworkerd-durable-channel-test PRIVATE COWORKERD_DURABLE_CHANNEL_TEST)
# The port runs on its own loop in this test too. The bucket variant
# belongs to the isolated cluster harness and is not a default test.
target_sources(coworkerd-durable-channel-test PRIVATE node/data/node-sessions.c++
  node/data/data-peer.c++ node/data/data-hooks.c++ node/data/node-inbound.c++
  node/data/node-port-test.c++ node/data/terms.c++
  node/data/settlement-restore-test.c++ node/data/restore-source.c++ node/data/node-restore.c++
  node/data/restore-copy.c++ node/data/restore.c++ node/data/restore-destination.c++
  node/data/shard-state.c++ node/data/leaving.c++ node/data/alarm-hints.c++ node/data/keys.c++
  node/catalog/namespace-owner.c++ node/catalog/tenant-catalog.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
add_test(NAME data-node-port COMMAND coworkerd-durable-channel-test data-port)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/partner-grant-test.c++)
add_test(NAME data-partner-grant COMMAND coworkerd-durable-channel-test partner-grant)
add_test(NAME data-partner-fence COMMAND coworkerd-durable-channel-test partner-fence)
add_test(NAME data-startup-hooks COMMAND coworkerd-durable-channel-test startup-hooks)
add_test(NAME data-startup-hooks-record COMMAND coworkerd-durable-channel-test startup-hooks-record)
set_tests_properties(data-startup-hooks-record PROPERTIES ENVIRONMENT "COWORKERD_RECORD_CLEANUP_FOR_TEST=1")
add_test(NAME data-serving-opens COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/node/data/serving-opens.test.mjs" $<TARGET_FILE:coworkerd-durable-channel-test>)
