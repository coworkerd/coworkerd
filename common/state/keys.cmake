target_sources(common PRIVATE common/state/keys.c++)

add_executable(coworkerd-state-keys-test EXCLUDE_FROM_ALL common/state/keys-test.c++)
target_link_libraries(coworkerd-state-keys-test PRIVATE common)
add_test(NAME state-keys COMMAND coworkerd-state-keys-test
  "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/bucket-fill-keys.txt")
add_dependencies(check coworkerd-state-keys-test)
