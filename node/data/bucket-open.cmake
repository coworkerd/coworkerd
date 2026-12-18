add_executable(coworkerd-data-bucket-open-test EXCLUDE_FROM_ALL
  node/data/bucket-open-test.c++ node/data/open-boundary.c++
  node/data/cached-position.c++ node/data/commit-guard.c++ node/data/facet-registry.c++
  node/data/upload-pruning.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-bucket-open-test PRIVATE coworkerd-data-bucket-history-tests)
add_test(NAME data-bucket-open COMMAND coworkerd-data-bucket-open-test)
add_dependencies(check coworkerd-data-bucket-open-test)
