target_sources(coworkerd-control PRIVATE apiserver/state/route-edit.c++)

add_executable(coworkerd-route-edit-test EXCLUDE_FROM_ALL
  apiserver/state/route-edit-test.c++ apiserver/state/route-edit.c++)
target_link_libraries(coworkerd-route-edit-test PRIVATE common)
add_test(NAME state-route-edit COMMAND coworkerd-route-edit-test)
add_dependencies(check coworkerd-route-edit-test)
