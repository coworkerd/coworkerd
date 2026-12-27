target_sources(coworkerd-node PRIVATE node/data/alarm-hints.c++)

add_executable(coworkerd-data-alarm-hints-test EXCLUDE_FROM_ALL
  node/data/alarm-hints-test.c++ node/data/alarm-hints.c++ node/data/keys.c++)
target_link_libraries(coworkerd-data-alarm-hints-test PRIVATE common)
add_test(NAME data-alarm-hints COMMAND coworkerd-data-alarm-hints-test)
add_dependencies(check coworkerd-data-alarm-hints-test)
