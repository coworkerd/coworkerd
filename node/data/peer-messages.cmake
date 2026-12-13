# Keep this schema's source prefix and imports local to the fragment.
function(add_data_peer_messages)
  set(CAPNPC_SRC_PREFIX "${CMAKE_CURRENT_LIST_DIR}")
  list(APPEND CAPNPC_IMPORT_DIRS "${CMAKE_CURRENT_SOURCE_DIR}/common/schema")
  capnp_generate_cpp(peer_sources peer_headers "${CMAKE_CURRENT_LIST_DIR}/peer-messages.capnp")
  target_sources(coworkerd-node PRIVATE ${peer_sources} ${peer_headers})

  add_executable(coworkerd-data-peer-messages-test EXCLUDE_FROM_ALL
    node/data/peer-messages-test.c++ ${peer_sources} ${peer_headers})
  target_link_libraries(coworkerd-data-peer-messages-test PRIVATE common)
  add_test(NAME data-peer-messages COMMAND coworkerd-data-peer-messages-test)
  add_dependencies(check coworkerd-data-peer-messages-test)
  target_sources(coworkerd-module-headers-test PRIVATE ${peer_headers})
endfunction()
add_data_peer_messages()
