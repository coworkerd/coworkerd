target_sources(common PRIVATE node/catalog/deployment-progress.c++)

add_executable(coworkerd-deployment-progress-test EXCLUDE_FROM_ALL node/catalog/deployment-progress-test.c++)
target_link_libraries(coworkerd-deployment-progress-test PRIVATE common)
add_test(NAME deployment-progress COMMAND coworkerd-deployment-progress-test)
add_dependencies(check coworkerd-deployment-progress-test)
