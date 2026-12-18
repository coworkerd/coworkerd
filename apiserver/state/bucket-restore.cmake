target_sources(coworkerd-control PRIVATE apiserver/state/bucket-restore.c++)

add_executable(coworkerd-bucket-restore-test EXCLUDE_FROM_ALL
  apiserver/state/bucket-restore-test.c++
  node/data/restore-copy.c++ node/data/restore.c++ node/data/keys.c++)
target_link_libraries(coworkerd-bucket-restore-test PRIVATE coworkerd-control)
add_test(NAME state-bucket-restore COMMAND coworkerd-bucket-restore-test)
add_dependencies(check coworkerd-bucket-restore-test)
