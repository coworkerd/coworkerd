target_sources(coworkerd-control PRIVATE apiserver/state/restore-reservation.c++)

add_executable(coworkerd-restore-reservation-test EXCLUDE_FROM_ALL
  apiserver/state/restore-reservation-test.c++
  node/data/restore.c++ node/data/read-rules.c++ node/data/keys.c++)
target_link_libraries(coworkerd-restore-reservation-test PRIVATE coworkerd-control)
add_test(NAME restore-reservation COMMAND coworkerd-restore-reservation-test)
add_dependencies(check coworkerd-restore-reservation-test)
