target_sources(coworkerd-node PRIVATE node/restart.c++)
target_sources(coworkerd-membership-test PRIVATE node/restart.c++)
target_sources(coworkerd-node PRIVATE node/catalog/registration-fence.c++)
target_sources(coworkerd-membership-test PRIVATE node/catalog/registration-fence.c++)

foreach(case IN ITEMS protected-restart registration-restart registration-lost-reply registration-competition
    registration-delayed registration-request registration-damage registration-cancellation
    registration-ownership registration-limits gated-authority gated-read-back gated-replay gated-candidate)
  add_test(NAME node-membership-${case} COMMAND coworkerd-membership-test ${case})
  set_tests_properties(node-membership-${case} PROPERTIES TIMEOUT 30)
endforeach()
