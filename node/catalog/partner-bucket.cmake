add_executable(coworkerd-partner-bucket-test EXCLUDE_FROM_ALL
  node/catalog/partner-bucket-test.c++ node/data/keys.c++ node/data/read-rules.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-partner-bucket-test PRIVATE common coworkerd-ltx)
add_test(NAME catalog-partner-bucket COMMAND coworkerd-partner-bucket-test)
add_dependencies(check coworkerd-partner-bucket-test)
