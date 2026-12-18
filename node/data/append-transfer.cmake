target_sources(coworkerd-node PRIVATE node/data/append-transfer.c++)

add_executable(coworkerd-data-append-transfer-test EXCLUDE_FROM_ALL
  node/data/append-transfer-test.c++ node/data/append-transfer.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-append-transfer-test PRIVATE common)
add_test(NAME data-append-transfer COMMAND coworkerd-data-append-transfer-test)
add_dependencies(check coworkerd-data-append-transfer-test)
