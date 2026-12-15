target_sources(coworkerd-node PRIVATE node/data/leaving.c++)

set_source_files_properties(
  "${GENERATED_DIR}/peer-messages.capnp.h"
  "${GENERATED_DIR}/peer-messages.capnp.c++"
  PROPERTIES GENERATED TRUE)

add_executable(coworkerd-data-leaving-test EXCLUDE_FROM_ALL
  node/data/leaving-test.c++ node/data/leaving.c++ node/data/terms.c++ node/data/keys.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++" "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-leaving-test PRIVATE common)
add_test(NAME data-leaving COMMAND coworkerd-data-leaving-test)
add_dependencies(check coworkerd-data-leaving-test)
