file(GLOB fault_tests CONFIGURE_DEPENDS LIST_DIRECTORIES false "${CMAKE_CURRENT_LIST_DIR}/*.test.mjs")
foreach(test IN LISTS fault_tests)
  get_filename_component(name "${test}" NAME_WLE)
  string(REGEX REPLACE "\\.test$" "" name "${name}")
  add_test(NAME "cluster-fault-${name}" COMMAND "${COWORKERD_TEST_NODE}" --test "${test}")
endforeach()

add_executable(coworkerd-fault-bucket-client EXCLUDE_FROM_ALL tests/cluster/faults/bucket-client.c++)
target_link_libraries(coworkerd-fault-bucket-client PRIVATE common)
add_dependencies(check coworkerd-fault-bucket-client)
add_test(NAME cluster-fault-bucket-client COMMAND "${COWORKERD_TEST_NODE}"
    "${CMAKE_CURRENT_LIST_DIR}/bucket-client.mjs" $<TARGET_FILE:coworkerd-fault-bucket-client>)
set_tests_properties(cluster-fault-bucket-client PROPERTIES TIMEOUT 60)
