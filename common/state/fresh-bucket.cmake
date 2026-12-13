target_sources(common PRIVATE common/state/fresh-bucket.c++)

add_executable(coworkerd-fresh-bucket-test EXCLUDE_FROM_ALL
  common/state/fresh-bucket-test.c++ common/state/fresh-bucket-fakes.c++)
target_link_libraries(coworkerd-fresh-bucket-test PRIVATE common)
add_test(NAME state-fresh-bucket COMMAND coworkerd-fresh-bucket-test)
add_dependencies(check coworkerd-fresh-bucket-test)
