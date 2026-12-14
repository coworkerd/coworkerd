target_sources(common PRIVATE common/state/hostname-claims.c++)

add_executable(coworkerd-hostname-claims-test EXCLUDE_FROM_ALL common/state/hostname-claims-test.c++)
target_link_libraries(coworkerd-hostname-claims-test PRIVATE common)
add_test(NAME hostname-claims COMMAND coworkerd-hostname-claims-test)
add_dependencies(check coworkerd-hostname-claims-test)
