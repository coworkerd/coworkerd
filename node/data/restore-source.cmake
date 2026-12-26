target_sources(coworkerd-node PRIVATE node/data/restore-source.c++ node/data/restore-destination.c++)

add_executable(coworkerd-data-restore-source-test EXCLUDE_FROM_ALL
  node/data/restore-source-test.c++ node/data/restore-source.c++ node/data/restore-destination.c++
  node/data/uploader.c++ node/data/upload-pruning.c++
  node/data/node-restore.c++ node/data/restore-copy.c++ node/data/restore.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-restore-source-test PRIVATE
  coworkerd-data-bucket-history-tests coworkerd-ltx)
add_test(NAME data-restore-source COMMAND coworkerd-data-restore-source-test)
add_dependencies(check coworkerd-data-restore-source-test)
