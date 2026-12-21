target_sources(coworkerd-node PRIVATE node/data/partner-log.c++)

add_executable(coworkerd-data-partner-log-test EXCLUDE_FROM_ALL
  node/data/keys.c++ node/data/partner-log-test.c++ node/data/partner-log.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-partner-log-test PRIVATE coworkerd-ltx common)
add_test(NAME data-partner-log COMMAND coworkerd-data-partner-log-test)
add_dependencies(check coworkerd-data-partner-log-test)
