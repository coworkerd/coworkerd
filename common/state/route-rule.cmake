target_sources(common PRIVATE common/state/route-rule.c++)

add_executable(coworkerd-state-route-rule-test EXCLUDE_FROM_ALL common/state/route-rule-test.c++)
target_link_libraries(coworkerd-state-route-rule-test PRIVATE common)
add_test(NAME state-route-rule COMMAND coworkerd-state-route-rule-test)
add_dependencies(check coworkerd-state-route-rule-test)
