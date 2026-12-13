target_sources(common PRIVATE common/state/namespaces.c++)

add_executable(coworkerd-state-namespaces-test EXCLUDE_FROM_ALL common/state/namespaces-test.c++)
target_link_libraries(coworkerd-state-namespaces-test PRIVATE common)
add_test(NAME state-namespaces COMMAND coworkerd-state-namespaces-test)
add_dependencies(check coworkerd-state-namespaces-test)
