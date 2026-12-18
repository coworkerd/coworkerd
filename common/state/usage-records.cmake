target_sources(common PRIVATE common/state/usage-records.c++)

add_executable(coworkerd-usage-records-test EXCLUDE_FROM_ALL common/state/usage-records-test.c++)
target_link_libraries(coworkerd-usage-records-test PRIVATE common)
add_test(NAME state-usage-records COMMAND coworkerd-usage-records-test)
add_dependencies(check coworkerd-usage-records-test)
