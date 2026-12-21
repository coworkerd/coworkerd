target_sources(coworkerd-node PRIVATE node/data/lazy-open.c++)

add_executable(coworkerd-data-lazy-open-test EXCLUDE_FROM_ALL
  node/data/lazy-open-test.c++ node/data/lazy-open.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-lazy-open-test PRIVATE coworkerd-ltx common)
add_test(NAME data-lazy-open COMMAND coworkerd-data-lazy-open-test)
add_dependencies(check coworkerd-data-lazy-open-test)
add_test(NAME data-lazy-open-large COMMAND coworkerd-data-lazy-open-test --large)
