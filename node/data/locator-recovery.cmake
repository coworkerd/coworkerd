add_executable(coworkerd-data-locator-recovery-test EXCLUDE_FROM_ALL
  node/data/locator-recovery-test.c++ node/data/keys.c++ node/data/alarm-hints.c++
  node/catalog/namespace-owner.c++ node/catalog/tenant-catalog.c++ node/durable-shards.c++)
target_link_libraries(coworkerd-data-locator-recovery-test PRIVATE common)
add_test(NAME data-locator-recovery COMMAND coworkerd-data-locator-recovery-test)
add_dependencies(check coworkerd-data-locator-recovery-test)
