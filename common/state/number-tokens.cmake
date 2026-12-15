target_sources(common PRIVATE common/state/number-tokens.c++)

add_executable(coworkerd-number-tokens-test EXCLUDE_FROM_ALL common/state/number-tokens-test.c++)
target_link_libraries(coworkerd-number-tokens-test PRIVATE common)
add_test(NAME state-number-tokens COMMAND coworkerd-number-tokens-test)
add_dependencies(check coworkerd-number-tokens-test)
