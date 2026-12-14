target_sources(coworkerd-control PRIVATE apiserver/state/route-edit.c++)

add_executable(coworkerd-route-edit-test EXCLUDE_FROM_ALL
  apiserver/state/route-edit-test.c++ apiserver/state/route-edit.c++)
if(NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/common/state/hostname-claims.c++")
  target_compile_definitions(coworkerd-route-edit-test PRIVATE COWORKERD_TEST_FAKE_CLAIM_OWNER)
endif()
target_link_libraries(coworkerd-route-edit-test PRIVATE common)
add_test(NAME state-route-edit COMMAND coworkerd-route-edit-test)
add_dependencies(check coworkerd-route-edit-test)
