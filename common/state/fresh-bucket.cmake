target_sources(common PRIVATE common/state/fresh-bucket.c++)

add_executable(coworkerd-fresh-bucket-test EXCLUDE_FROM_ALL
  common/state/fresh-bucket-test.c++ common/state/fresh-bucket-fakes.c++)
target_link_libraries(coworkerd-fresh-bucket-test PRIVATE common)
add_test(NAME state-fresh-bucket COMMAND coworkerd-fresh-bucket-test)
add_dependencies(check coworkerd-fresh-bucket-test)

# Exercise the same adapter and races with the marker implementation as
# soon as it is present. The isolated executable above always uses fakes.
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/common/state/bucket-marker.c++")
  add_executable(coworkerd-fresh-bucket-marker-test EXCLUDE_FROM_ALL common/state/fresh-bucket-test.c++)
  target_compile_definitions(coworkerd-fresh-bucket-marker-test PRIVATE COWORKERD_TEST_REAL_MARKER)
  target_link_libraries(coworkerd-fresh-bucket-marker-test PRIVATE common)
  add_test(NAME state-fresh-bucket-marker COMMAND coworkerd-fresh-bucket-marker-test)
  add_dependencies(check coworkerd-fresh-bucket-marker-test)
endif()
