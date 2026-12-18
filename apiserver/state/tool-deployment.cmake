add_executable(coworkerd-tool-deployment-test EXCLUDE_FROM_ALL apiserver/state/tool-deployment-test.c++)
target_link_libraries(coworkerd-tool-deployment-test PRIVATE coworkerd-control)
add_test(NAME state-tool-deployment COMMAND coworkerd-tool-deployment-test)
add_dependencies(check coworkerd-tool-deployment-test)
