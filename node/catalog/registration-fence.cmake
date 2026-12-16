target_sources(coworkerd-node PRIVATE node/catalog/registration-fence.c++)
target_sources(coworkerd-membership-test PRIVATE node/catalog/registration-fence.c++)

foreach(case IN ITEMS registration-restart registration-lost-reply registration-competition
    registration-damage registration-cancellation registration-ownership gated-read-back gated-replay gated-candidate)
  add_test(NAME node-membership-${case} COMMAND coworkerd-membership-test ${case})
  set_tests_properties(node-membership-${case} PROPERTIES TIMEOUT 30)
endforeach()
