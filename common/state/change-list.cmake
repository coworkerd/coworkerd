target_sources(common PRIVATE common/state/change-list.c++)

add_executable(coworkerd-change-list-test EXCLUDE_FROM_ALL common/state/change-list-test.c++)
target_link_libraries(coworkerd-change-list-test PRIVATE common)
add_test(NAME state-change-list COMMAND coworkerd-change-list-test)
add_dependencies(check coworkerd-change-list-test)
