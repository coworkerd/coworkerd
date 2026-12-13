# Only this compile test sees all three layers together.
add_executable(coworkerd-module-headers-test EXCLUDE_FROM_ALL tests/module-headers-test.c++)
target_include_directories(coworkerd-module-headers-test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(coworkerd-module-headers-test PRIVATE common)
add_test(NAME module-headers COMMAND coworkerd-module-headers-test)
add_dependencies(check coworkerd-module-headers-test)
