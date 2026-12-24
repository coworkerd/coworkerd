target_sources(coworkerd-node PRIVATE node/data/owner-publication.c++)
target_sources(coworkerd-durable-channel-test PRIVATE node/data/owner-publication.c++)

add_executable(coworkerd-data-owner-publication-test EXCLUDE_FROM_ALL
  node/data/lazy-open.c++ node/data/open-boundary.c++
  node/data/owner-publication-test.c++ node/data/owner-publication.c++ node/data/facet-registry.c++
  node/data/owner-recovery.c++ node/data/writer-admission.c++ node/data/owner-log.c++ node/data/commit-guard.c++
  node/data/uploader.c++ node/data/upload-pruning.c++ node/data/owner-delivery.c++
  node/data/append-transfer.c++ "${GENERATED_DIR}/peer-messages.capnp.c++"
  "${GENERATED_DIR}/peer-messages.capnp.h")
target_compile_definitions(coworkerd-data-owner-publication-test PRIVATE MEASURE_UPLOAD_PAGES)
target_link_libraries(coworkerd-data-owner-publication-test PRIVATE
  coworkerd-data-bucket-history-tests coworkerd-ltx)
add_test(NAME data-owner-publication COMMAND coworkerd-data-owner-publication-test)
add_test(NAME data-owner-pressure COMMAND coworkerd-data-owner-publication-test pressure)
foreach(kind root facet d1)
  add_test(NAME data-owner-renewed-${kind} COMMAND coworkerd-data-owner-publication-test ${kind})
endforeach()
foreach(case mixed-version cleanup-snapshot cleanup-stop cleanup-record opening-snapshot opening-tiny opening-reader
    opening-deadline opening-slots opening-slow opening-decoded opening-encoded opening-count opening-run
    opening-stream merge-limit merge-stop merge-crossing-live merge-crossing-successor
    merge-crossing-open merge-crossing-partner merge-changed-inputs
    merge-stop-output merge-stop-started replay-stop)
  add_test(NAME data-owner-${case} COMMAND coworkerd-data-owner-publication-test ${case})
endforeach()
set_tests_properties(data-owner-cleanup-record PROPERTIES ENVIRONMENT "COWORKERD_RECORD_CLEANUP_FOR_TEST=1")
add_dependencies(check coworkerd-data-owner-publication-test)
add_test(NAME data-owner-periodic-peak COMMAND coworkerd-data-owner-publication-test peak)
