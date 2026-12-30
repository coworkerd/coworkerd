add_executable(coworkerd-bucket-source-test EXCLUDE_FROM_ALL
  node/catalog/bucket-source-test.c++ node/catalog/routed-source.c++ node/catalog/tenant-catalog.c++
  node/catalog/availability.c++ node/catalog/dependencies.c++ node/bundle-cache.c++
  node/catalog/namespace-owner.c++ node/data/keys.c++ node/data/alarm-hints.c++ node/durable-shards.c++)
target_link_libraries(coworkerd-bucket-source-test PRIVATE common)
add_test(NAME catalog-bucket-source COMMAND coworkerd-bucket-source-test)
add_test(NAME catalog-http-errors COMMAND coworkerd-bucket-source-test
  "${CMAKE_CURRENT_SOURCE_DIR}/docs/guide/errors.md")
if(NOT COWORKERD_TEST_WORKERD_PATH STREQUAL "")
  add_test(NAME catalog-cold-restart COMMAND "${COWORKERD_TEST_NODE}"
    "${CMAKE_CURRENT_SOURCE_DIR}/node/catalog/cold-restart.mjs"
    "$<TARGET_FILE:coworkerd-bucket-source-test>" "${COWORKERD_TEST_WORKERD_PATH}")
endif()
add_dependencies(check coworkerd-bucket-source-test)
