target_sources(common PRIVATE node/catalog/usage-sampler.c++ node/catalog/usage-driver.c++)
add_executable(coworkerd-usage-sampler-test EXCLUDE_FROM_ALL
  node/catalog/usage-sampler-test.c++ node/worker-history.c++)
target_link_libraries(coworkerd-usage-sampler-test PRIVATE common)
add_test(NAME catalog-usage-sampler COMMAND coworkerd-usage-sampler-test)
add_dependencies(check coworkerd-usage-sampler-test)
