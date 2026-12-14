target_sources(common PRIVATE common/state/manifest.c++)

add_executable(coworkerd-state-manifest-test EXCLUDE_FROM_ALL common/state/manifest-test.c++)
target_link_libraries(coworkerd-state-manifest-test PRIVATE common)
add_test(NAME state-manifest COMMAND coworkerd-state-manifest-test)
add_dependencies(check coworkerd-state-manifest-test)
