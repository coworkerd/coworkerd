target_sources(coworkerd-node PRIVATE node/data/terms.c++)

add_executable(coworkerd-data-terms-test EXCLUDE_FROM_ALL
  node/data/terms-test.c++ node/data/terms.c++ node/data/keys.c++ node/data/shard-state.c++)
target_link_libraries(coworkerd-data-terms-test PRIVATE common)
add_test(NAME data-terms COMMAND coworkerd-data-terms-test)
add_dependencies(check coworkerd-data-terms-test)

add_executable(coworkerd-data-ownership-test EXCLUDE_FROM_ALL
  node/data/ownership-test.c++ node/data/terms.c++ node/data/keys.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-ownership-test PRIVATE common)
add_test(NAME data-ownership COMMAND coworkerd-data-ownership-test)
add_dependencies(check coworkerd-data-ownership-test)
