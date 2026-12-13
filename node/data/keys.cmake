target_sources(coworkerd-node PRIVATE node/data/keys.c++)

add_executable(coworkerd-data-keys-test EXCLUDE_FROM_ALL node/data/keys-test.c++ node/data/keys.c++)
target_compile_features(coworkerd-data-keys-test PRIVATE cxx_std_23)
add_test(NAME data-keys COMMAND coworkerd-data-keys-test)
add_dependencies(check coworkerd-data-keys-test)
