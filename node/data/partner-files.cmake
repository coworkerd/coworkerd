target_sources(coworkerd-node PRIVATE node/data/partner-files.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/partner-files.c++)

add_executable(coworkerd-data-partner-files-test EXCLUDE_FROM_ALL
  node/data/partner-files-test.c++ node/data/partner-files.c++ node/data/partner-disk.c++ node/data/journal-entry.c++
  node/data/keys.c++ node/data/partner-log.c++ "${GENERATED_DIR}/peer-messages.capnp.c++"
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-partner-files-test PRIVATE common coworkerd-ltx)
add_test(NAME data-partner-files COMMAND coworkerd-data-partner-files-test)
add_dependencies(check coworkerd-data-partner-files-test)
