target_sources(coworkerd-control PRIVATE apiserver/state/credentials.c++)

add_executable(coworkerd-credentials-test EXCLUDE_FROM_ALL
  apiserver/state/credentials.c++ apiserver/state/credentials-test.c++)
target_link_libraries(coworkerd-credentials-test PRIVATE common)
add_test(NAME state-credentials COMMAND coworkerd-credentials-test)
add_dependencies(check coworkerd-credentials-test)
