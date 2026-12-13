add_executable(coworkerd-data-recovered-position-test EXCLUDE_FROM_ALL
  node/data/recovered-position-test.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-recovered-position-test PRIVATE common)
add_test(NAME data-recovered-position COMMAND coworkerd-data-recovered-position-test)
add_dependencies(check coworkerd-data-recovered-position-test)
