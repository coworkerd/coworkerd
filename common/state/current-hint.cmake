target_sources(common PRIVATE common/state/current-hint.c++)

add_executable(coworkerd-current-hint-test EXCLUDE_FROM_ALL common/state/current-hint-test.c++)
target_link_libraries(coworkerd-current-hint-test PRIVATE common)
add_test(NAME state-current-hint COMMAND coworkerd-current-hint-test)
add_dependencies(check coworkerd-current-hint-test)
