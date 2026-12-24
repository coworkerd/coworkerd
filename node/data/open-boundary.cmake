target_sources(coworkerd-node PRIVATE node/data/open-boundary.c++ node/data/open-image.c++
  node/data/shard-routes.c++ node/data/replay-job.c++ node/data/cached-position.c++ node/data/node-opening.c++ node/data/writer-admission.c++ node/data/writer-frames.c++ node/data/process-writers.c++ node/data/writer-host.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/lazy-open.c++
  node/data/open-boundary.c++ node/data/open-image.c++
  node/data/shard-routes.c++ node/data/node-opening.c++ node/data/data-state.c++ node/data/facet-registry.c++ node/data/writer-admission.c++ node/data/writer-frames.c++ node/data/process-writers.c++ node/data/writer-host.c++
  node/data/owner-log.c++ node/data/commit-guard.c++ node/data/uploader.c++ node/data/append-transfer.c++
  node/data/replay-job.c++ node/data/cached-position.c++ node/data/recovered-position.c++ node/data/read-rules.c++
  node/data/bucket-history.c++ node/data/upload-pruning.c++)
target_link_libraries(coworkerd-durable-channel-test PRIVATE coworkerd-ltx)

# Only the disposable-bucket fixture launches this worker.
add_executable(coworkerd-data-ox-open EXCLUDE_FROM_ALL node/data/ox-open-probe.c++
  node/data/facet-registry.c++ node/data/owner-publication.c++ node/data/owner-recovery.c++
  node/data/open-boundary.c++ node/data/open-image.c++ node/data/cached-position.c++ node/data/upload-pruning.c++
  node/data/owner-log.c++ node/data/commit-guard.c++ node/data/recovered-position.c++
  node/data/node-transfer.c++ node/data/owner-delivery.c++
  node/data/partner-files.c++ node/data/journal-entry.c++ node/data/alarm-hints.c++
  node/peer-auth.c++ node/data/data-peer.c++ node/data/append-transfer.c++ node/data/partner-log.c++
  "${GENERATED_DIR}/peer-messages.capnp.c++"
  node/data/uploader.c++ node/data/terms.c++ "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-ox-open PRIVATE coworkerd-data-bucket-history-tests coworkerd-ltx)
add_dependencies(check coworkerd-data-ox-open)

add_executable(coworkerd-data-opening-image-test EXCLUDE_FROM_ALL
  node/data/opening-image-test.c++ node/data/lazy-open.c++ node/data/replay-job.c++ node/data/cached-position.c++
  node/data/open-image.c++ node/data/open-boundary.c++
  node/data/recovered-position.c++ node/data/upload-pruning.c++
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_link_libraries(coworkerd-data-opening-image-test PRIVATE coworkerd-data-bucket-history-tests coworkerd-ltx)
add_test(NAME data-opening-image COMMAND coworkerd-data-opening-image-test)
set_tests_properties(data-opening-image PROPERTIES TIMEOUT 60)
add_dependencies(check coworkerd-data-opening-image-test)
