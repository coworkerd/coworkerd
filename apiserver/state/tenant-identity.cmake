target_sources(coworkerd-control PRIVATE apiserver/state/tenant-identity.c++)

add_test(NAME tenant-cli-api COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/apiserver/state/tenant-cli-test.mjs"
  "$<TARGET_FILE:coworkerd-tenant-inventory-test>")
set_tests_properties(tenant-cli-api PROPERTIES TIMEOUT 45)
