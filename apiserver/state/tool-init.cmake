target_sources(coworkerd-control PRIVATE apiserver/state/tool-init.c++)
add_executable(coworkerd-tool-init-test EXCLUDE_FROM_ALL apiserver/state/tool-init-test.c++)
target_link_libraries(coworkerd-tool-init-test PRIVATE coworkerd-control)
add_test(NAME state-tool-init COMMAND coworkerd-tool-init-test)
add_dependencies(check coworkerd-tool-init-test)

add_test(NAME state-tool-init-entry COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/apiserver/state/tool-init.test.mjs"
  "$<TARGET_FILE:coworkerd-apiserver>" "$<TARGET_FILE:coworkerd>"
  "${CMAKE_CURRENT_SOURCE_DIR}/cli/bin/cowctl.mjs")
set_tests_properties(state-tool-init-entry PROPERTIES TIMEOUT 40)
