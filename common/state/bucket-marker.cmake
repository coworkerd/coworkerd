target_sources(common PRIVATE common/state/bucket-marker.c++)

add_executable(coworkerd-bucket-marker-test EXCLUDE_FROM_ALL common/state/bucket-marker-test.c++)
target_link_libraries(coworkerd-bucket-marker-test PRIVATE common)
add_test(NAME state-bucket-marker COMMAND coworkerd-bucket-marker-test)
add_dependencies(check coworkerd-bucket-marker-test)
