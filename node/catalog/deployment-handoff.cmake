target_sources(common PRIVATE node/catalog/deployment-handoff.c++)

add_executable(coworkerd-deployment-handoff-test EXCLUDE_FROM_ALL node/catalog/deployment-handoff-test.c++)
target_link_libraries(coworkerd-deployment-handoff-test PRIVATE common)
add_test(NAME catalog-deployment-handoff COMMAND coworkerd-deployment-handoff-test)
add_dependencies(check coworkerd-deployment-handoff-test)
