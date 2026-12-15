target_sources(coworkerd-node PRIVATE node/data/partner-round.c++)

add_executable(coworkerd-data-partner-round-test EXCLUDE_FROM_ALL
  node/data/partner-round-test.c++ node/data/partner-round.c++ node/data/terms.c++ node/data/keys.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-partner-round-test PRIVATE common)
add_test(NAME data-partner-round COMMAND coworkerd-data-partner-round-test)
add_dependencies(check coworkerd-data-partner-round-test)
