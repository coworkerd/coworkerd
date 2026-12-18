add_executable(coworkerd-data-commit-publication-test EXCLUDE_FROM_ALL
  node/data/commit-publication-test.c++)
target_link_libraries(coworkerd-data-commit-publication-test PRIVATE common)
add_test(NAME data-commit-publication COMMAND coworkerd-data-commit-publication-test)
add_dependencies(check coworkerd-data-commit-publication-test)
