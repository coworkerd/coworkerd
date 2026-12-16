add_executable(coworkerd-bucket-tenants-test EXCLUDE_FROM_ALL
  apiserver/state/bucket-tenants-test.c++ apiserver/state/credentials.c++)
target_link_libraries(coworkerd-bucket-tenants-test PRIVATE common)
add_test(NAME state-bucket-tenants COMMAND coworkerd-bucket-tenants-test)
add_dependencies(check coworkerd-bucket-tenants-test)
