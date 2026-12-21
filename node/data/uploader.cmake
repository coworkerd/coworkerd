target_sources(coworkerd-node PRIVATE node/data/uploader.c++)

add_executable(coworkerd-data-uploader-test EXCLUDE_FROM_ALL
  node/data/uploader-test.c++ node/data/uploader.c++ node/data/keys.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-uploader-test PRIVATE coworkerd-ltx common)
add_test(NAME data-uploader COMMAND coworkerd-data-uploader-test)
add_dependencies(check coworkerd-data-uploader-test)

# Keep the isolated test and also check replay and deletion decisions with
# the same reader and pruning implementation as the node.
add_executable(coworkerd-data-uploader-replay-test EXCLUDE_FROM_ALL
  node/data/uploader-test.c++ node/data/uploader.c++ node/data/keys.c++
  node/data/read-rules.c++ node/data/upload-pruning.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_compile_definitions(coworkerd-data-uploader-replay-test PRIVATE UPLOADER_REPLAY_TEST)
target_link_libraries(coworkerd-data-uploader-replay-test PRIVATE coworkerd-ltx common)
add_test(NAME data-uploader-replay COMMAND coworkerd-data-uploader-replay-test)
add_dependencies(check coworkerd-data-uploader-replay-test)
