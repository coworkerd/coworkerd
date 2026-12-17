add_executable(coworkerd-data-cached-position-test EXCLUDE_FROM_ALL
  node/data/cached-position-test.c++ node/data/cached-position.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-cached-position-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-cached-position COMMAND coworkerd-data-cached-position-test)
add_dependencies(check coworkerd-data-cached-position-test)
