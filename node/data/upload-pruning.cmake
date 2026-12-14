target_sources(coworkerd-node PRIVATE node/data/upload-pruning.c++)

add_executable(coworkerd-data-upload-pruning-test EXCLUDE_FROM_ALL
  node/data/upload-pruning-test.c++ node/data/upload-pruning.c++ node/data/keys.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-upload-pruning-test PRIVATE common)
add_test(NAME data-upload-pruning COMMAND coworkerd-data-upload-pruning-test)
add_dependencies(check coworkerd-data-upload-pruning-test)
