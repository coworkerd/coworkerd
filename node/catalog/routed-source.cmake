target_sources(coworkerd-node PRIVATE node/catalog/routed-source.c++)

add_executable(coworkerd-routed-source-test EXCLUDE_FROM_ALL
  node/catalog/routed-source-test.c++ node/catalog/routed-source.c++)
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/node/catalog/tenant-catalog.c++")
  target_compile_definitions(coworkerd-routed-source-test PRIVATE COWORKERD_TEST_REAL_CATALOG)
endif()
target_link_libraries(coworkerd-routed-source-test PRIVATE common)
add_test(NAME catalog-routed-source COMMAND coworkerd-routed-source-test)
add_dependencies(check coworkerd-routed-source-test)
