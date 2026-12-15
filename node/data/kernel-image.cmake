add_executable(coworkerd-data-kernel-image-test EXCLUDE_FROM_ALL node/data/kernel-image-test.c++)
target_link_libraries(coworkerd-data-kernel-image-test PRIVATE coworkerd-ltx)
add_test(NAME data-kernel-image COMMAND coworkerd-data-kernel-image-test)
add_dependencies(check coworkerd-data-kernel-image-test)
