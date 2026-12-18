add_executable(coworkerd-data-partner-publication-test EXCLUDE_FROM_ALL
  node/data/partner-publication-test.c++ node/data/alarm-hints.c++ node/data/keys.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-partner-publication-test PRIVATE common)
add_test(NAME data-partner-publication COMMAND coworkerd-data-partner-publication-test)
add_dependencies(check coworkerd-data-partner-publication-test)
