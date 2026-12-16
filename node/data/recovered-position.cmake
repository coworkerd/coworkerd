add_executable(coworkerd-data-recovered-position-test EXCLUDE_FROM_ALL
  node/data/recovered-position-test.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-recovered-position-test PRIVATE common)
add_test(NAME data-recovered-position COMMAND coworkerd-data-recovered-position-test)
add_dependencies(check coworkerd-data-recovered-position-test)

target_sources(coworkerd-node PRIVATE node/data/recovered-position.c++)

add_executable(coworkerd-data-ox-replay-test EXCLUDE_FROM_ALL
  node/data/ox-replay-test.c++ node/data/recovered-position.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-ox-replay-test PRIVATE coworkerd-data-bucket-history-tests coworkerd-ltx)
add_test(NAME data-ox-replay COMMAND coworkerd-data-ox-replay-test "${CMAKE_CURRENT_LIST_DIR}/ltx-v0.5.2")
add_dependencies(check coworkerd-data-ox-replay-test)
