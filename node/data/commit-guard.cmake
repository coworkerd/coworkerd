target_sources(coworkerd-node PRIVATE node/data/commit-guard.c++)

add_executable(coworkerd-data-commit-guard-test EXCLUDE_FROM_ALL
  node/data/commit-guard-test.c++ node/data/commit-guard.c++)
target_link_libraries(coworkerd-data-commit-guard-test PRIVATE common)
add_test(NAME data-commit-guard COMMAND coworkerd-data-commit-guard-test)
add_dependencies(check coworkerd-data-commit-guard-test)
