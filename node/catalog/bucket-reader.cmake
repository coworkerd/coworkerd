add_executable(coworkerd-bucket-reader-test EXCLUDE_FROM_ALL node/catalog/bucket-reader-test.c++)
target_link_libraries(coworkerd-bucket-reader-test PRIVATE common)
add_test(NAME catalog-bucket-reader COMMAND coworkerd-bucket-reader-test)
add_dependencies(check coworkerd-bucket-reader-test)
