cmake_minimum_required(VERSION 3.24)
project(coworkerd_v1 LANGUAGES CXX)

include(FetchContent)
find_package(OpenSSL REQUIRED)

set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(WITH_OPENSSL OFF CACHE STRING "" FORCE)
set(WITH_ZLIB OFF CACHE STRING "" FORCE)
set(WITH_FIBERS OFF CACHE BOOL "" FORCE)

# Keep Cap'n Proto aligned with workerd v1.20260827.1.
FetchContent_Declare(
  capnproto
  GIT_REPOSITORY https://github.com/capnproto/capnproto.git
  GIT_TAG 59cc025fa0c04d083aafb57604a28e72eb506037
  SOURCE_SUBDIR c++
)
FetchContent_MakeAvailable(capnproto)

# Let KJ print module-relative addresses in crash stack traces.
target_compile_definitions(kj PRIVATE KJ_HAS_LIBDL=1)
if(CMAKE_DL_LIBS)
  target_link_libraries(kj PRIVATE ${CMAKE_DL_LIBS})
endif()

# Patch HTTP disconnect handling, ownership through upload acknowledgment,
# and the Cap'n Proto response completion hook used by durable admission.
find_package(Git REQUIRED)
# The patches extend one another, including their context lines. Detect the
# latest patch first when reusing an already configured dependency tree.
set(capnp_http_patches capnp-http-upload.diff capnp-http-response-end.diff capnp-http-retain-websocket.diff)
execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check
  "${CMAKE_CURRENT_SOURCE_DIR}/patches/capnp-http-ingress-events.diff"
  WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE capnp_ingress_events_patch
  OUTPUT_QUIET ERROR_QUIET)
execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check
  "${CMAKE_CURRENT_SOURCE_DIR}/patches/capnp-http-native-websocket.diff"
  WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE capnp_native_socket_patch
  OUTPUT_QUIET ERROR_QUIET)
execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check
  "${CMAKE_CURRENT_SOURCE_DIR}/patches/capnp-http-websocket-call.diff"
  WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE capnp_call_patch
  OUTPUT_QUIET ERROR_QUIET)
execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check
  "${CMAKE_CURRENT_SOURCE_DIR}/patches/capnp-http-retain-websocket.diff"
  WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE capnp_websocket_patch
  OUTPUT_QUIET ERROR_QUIET)
if(capnp_ingress_events_patch EQUAL 0 OR capnp_native_socket_patch EQUAL 0 OR capnp_call_patch EQUAL 0 OR capnp_websocket_patch EQUAL 0)
  set(capnp_http_patches)
else()
  execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check
    "${CMAKE_CURRENT_SOURCE_DIR}/patches/capnp-http-response-end.diff"
    WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE capnp_response_patch
    OUTPUT_QUIET ERROR_QUIET)
  if(capnp_response_patch EQUAL 0)
    set(capnp_http_patches capnp-http-retain-websocket.diff)
  endif()
endif()
# The native endpoint also extends the receive allocator's pumpTo() guard.
if(NOT capnp_ingress_events_patch EQUAL 0 AND NOT capnp_native_socket_patch EQUAL 0)
  set(kj_receive_patch kj-websocket-receive-allocation.diff)
  list(APPEND capnp_http_patches capnp-http-websocket-call.diff capnp-http-native-websocket.diff)
endif()
# Each reader extension edits its predecessor. Check the latest first so an
# existing dependency tree can be upgraded without reapplying overlapping hunks.
execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check
  "${CMAKE_CURRENT_SOURCE_DIR}/patches/kj-websocket-read-event.diff"
  WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE kj_read_event_patch
  OUTPUT_QUIET ERROR_QUIET)
set(kj_upgrade_patches kj-http-websocket-detach.diff kj-websocket-read-on-demand.diff)
execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check
  "${CMAKE_CURRENT_SOURCE_DIR}/patches/kj-websocket-read-on-demand.diff"
  WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE kj_read_patch
  OUTPUT_QUIET ERROR_QUIET)
execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check
  "${CMAKE_CURRENT_SOURCE_DIR}/patches/kj-websocket-control-read.diff"
  WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE kj_control_read_patch
  OUTPUT_QUIET ERROR_QUIET)
if(kj_control_read_patch EQUAL 0)
  set(kj_upgrade_patches)
else()
  if(kj_read_event_patch EQUAL 0)
    set(kj_upgrade_patches)
  elseif(kj_read_patch EQUAL 0)
    set(kj_upgrade_patches kj-websocket-read-event.diff)
  else()
    list(APPEND kj_upgrade_patches kj-websocket-read-event.diff)
  endif()
  list(APPEND kj_upgrade_patches kj-websocket-control-read.diff)
endif()
foreach(patch IN ITEMS kj-http-abort.diff kj-peer-half-close.diff kj-epoll-stream-disconnect.diff kj-tsan-refcount.diff kj-unix-listen-addresses.diff
    capnp-rpc-result-lifetime.diff ${kj_receive_patch} ${kj_upgrade_patches}
    ${capnp_http_patches} capnp-http-ingress-events.diff capnp-http-inline-response.diff kj-http-small-response.diff)
  set(patch_file "${CMAKE_CURRENT_SOURCE_DIR}/patches/${patch}")
  execute_process(COMMAND "${GIT_EXECUTABLE}" apply --reverse --check "${patch_file}"
    WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" RESULT_VARIABLE patch_check
    OUTPUT_QUIET ERROR_QUIET)
  if(NOT patch_check EQUAL 0)
    execute_process(COMMAND "${GIT_EXECUTABLE}" apply --check "${patch_file}"
      WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" COMMAND_ERROR_IS_FATAL ANY)
    execute_process(COMMAND "${GIT_EXECUTABLE}" apply "${patch_file}"
      WORKING_DIRECTORY "${capnproto_SOURCE_DIR}" COMMAND_ERROR_IS_FATAL ANY)
  endif()
endforeach()

set(GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${GENERATED_DIR}")
# Keep the header in the compiler's dependency list even for a development build.
# scripts/release.sh replaces it with release metadata before building.
if(NOT EXISTS "${GENERATED_DIR}/coworkerd-version.h")
  file(WRITE "${GENERATED_DIR}/coworkerd-version.h" "")
endif()

set(CAPNPC_OUTPUT_DIR "${GENERATED_DIR}")
set(CAPNPC_SRC_PREFIX "${capnproto_SOURCE_DIR}/c++/src")
capnp_generate_cpp(
  HTTP_CAPNP_SOURCES
  HTTP_CAPNP_HEADERS
  "${capnproto_SOURCE_DIR}/c++/src/capnp/compat/byte-stream.capnp"
  "${capnproto_SOURCE_DIR}/c++/src/capnp/compat/http-over-capnp.capnp"
)

add_library(capnp-http-over
  ${HTTP_CAPNP_SOURCES}
  ${HTTP_CAPNP_HEADERS}
  "${capnproto_SOURCE_DIR}/c++/src/capnp/compat/byte-stream.c++"
  "${capnproto_SOURCE_DIR}/c++/src/capnp/compat/http-over-capnp.c++"
)
target_include_directories(capnp-http-over PUBLIC
  "${GENERATED_DIR}"
  "${capnproto_SOURCE_DIR}/c++/src"
)
target_link_libraries(capnp-http-over PUBLIC capnp-rpc capnp-json kj-http)

set(CAPNPC_OUTPUT_DIR "${GENERATED_DIR}")
set(CAPNPC_SRC_PREFIX "${CMAKE_CURRENT_SOURCE_DIR}/common/schema")
set(CAPNPC_IMPORT_DIRS "${capnproto_SOURCE_DIR}/c++/src")
capnp_generate_cpp(
  COWORKERD_SOURCES
  COWORKERD_HEADERS
  "${CMAKE_CURRENT_SOURCE_DIR}/common/schema/coworkerd.capnp"
)

# The node's outbound TLS (its egress service connects to tenants' destinations itself): KJ's TLS layer, compiled
# from the same Cap'n Proto sources against the system's OpenSSL; Cap'n Proto itself stays built without OpenSSL.
add_library(kj-tls-local STATIC
  "${capnproto_SOURCE_DIR}/c++/src/kj/compat/tls.c++"
  "${capnproto_SOURCE_DIR}/c++/src/kj/compat/readiness-io.c++"
)
target_compile_definitions(kj-tls-local PRIVATE KJ_HAS_OPENSSL=1)
target_include_directories(kj-tls-local PUBLIC "${capnproto_SOURCE_DIR}/c++/src")
target_link_libraries(kj-tls-local PUBLIC kj-async OpenSSL::SSL OpenSSL::Crypto)

# One binary per role (docs/components.md). `common` is what both daemons share -- the object store client and
# the state on it, the JSON helpers, the deployment state model, the configuration, the cleaning of reasons and the
# log sink, the schema. The node daemon `coworkerd` sees common/ and node/, the control plane `coworkerd-apiserver` common/
# and apiserver/: neither has the other's directory on its include path or links its sources.
add_library(common STATIC
  common/json.c++
  common/object-store.c++
  common/object-state.c++
  common/tenant-manifest.c++
  common/code-package.c++
  common/deployment.c++
  common/tenancy.c++
  common/config.c++
  common/cpu-capacity.c++
  common/support.c++
  common/log-cleaning.c++
  common/log-sink.c++
  ${COWORKERD_SOURCES}
  ${COWORKERD_HEADERS}
)
target_compile_features(common PUBLIC cxx_std_23)
target_include_directories(common PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/common" "${GENERATED_DIR}")
target_link_libraries(common PUBLIC capnp-http-over OpenSSL::Crypto)

set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "runtime/platform.js" "runtime/sql-database.js")
file(READ "${CMAKE_CURRENT_SOURCE_DIR}/runtime/platform.js" COWORKERD_PLATFORM_SOURCE)
file(READ "${CMAKE_CURRENT_SOURCE_DIR}/runtime/sql-database.js" COWORKERD_SQL_DATABASE_SOURCE)
configure_file(node/platform-source.h.in "${GENERATED_DIR}/platform-source.h" @ONLY)

add_library(coworkerd-node OBJECT
  node/main.c++
  node/forwarding-loop.c++
  node/process-pool.c++
  node/native-execution-transport.c++
  node/secret-dictionary.c++
  node/async-log.c++ node/worker-history.c++
  node/memory-watermark.c++
  node/host-check.c++
  node/suspects.c++
  node/membership.c++
  node/durable-shards.c++
  node/durable-log.c++
  node/durable-transaction.c++
  node/durable-log-peers.c++
  node/durable-log-port.c++
  node/alarm-schedule.c++
  node/root-objects.c++
  node/platform-definition.c++
  node/bundle-cache.c++
  node/desired-state.c++
  node/tenants.c++
  node/storage-probe.c++
  node/storage-format-probe.c++
  node/egress.c++
  node/egress-destination.c++
  node/egress-records.c++
  node/egress-tunnel.c++
  node/egress-tcp.c++
  node/egress-roots.c++
  node/peer-auth.c++
  node/blob-store.c++
  node/v8-sandbox.c++
)
target_include_directories(coworkerd-node PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/node")
target_link_libraries(coworkerd-node PUBLIC common kj-tls-local)

add_executable(coworkerd node/platform-fixture.c++)
target_link_libraries(coworkerd PRIVATE coworkerd-node)

add_executable(coworkerd-platform-test EXCLUDE_FROM_ALL node/platform-fixture.c++)
target_compile_definitions(coworkerd-platform-test PRIVATE COWORKERD_PLATFORM_FIXTURE)
target_link_libraries(coworkerd-platform-test PRIVATE coworkerd-node)

add_executable(coworkerd-platform-definition-test EXCLUDE_FROM_ALL
  node/platform-definition-test.c++ node/platform-definition.c++ node/platform-fixture.c++)
target_link_libraries(coworkerd-platform-definition-test PRIVATE common)
add_test(NAME node-platform-definition COMMAND coworkerd-platform-definition-test)
add_executable(coworkerd-resident-http-test EXCLUDE_FROM_ALL node/resident-http-test.c++)
target_link_libraries(coworkerd-resident-http-test PRIVATE kj-async)
target_compile_features(coworkerd-resident-http-test PRIVATE cxx_std_23)
add_test(NAME node-resident-http COMMAND coworkerd-resident-http-test)
set_tests_properties(node-resident-http PROPERTIES TIMEOUT 15)

add_executable(coworkerd-kj-http-small-response-test EXCLUDE_FROM_ALL node/kj-http-small-response-test.c++)
target_link_libraries(coworkerd-kj-http-small-response-test PRIVATE kj-http)
target_compile_features(coworkerd-kj-http-small-response-test PRIVATE cxx_std_23)
add_test(NAME node-kj-http-small-response COMMAND coworkerd-kj-http-small-response-test)
set_tests_properties(node-kj-http-small-response PROPERTIES TIMEOUT 15)

add_executable(coworkerd-kj-http-websocket-detach-test EXCLUDE_FROM_ALL node/kj-http-websocket-detach-test.c++)
target_link_libraries(coworkerd-kj-http-websocket-detach-test PRIVATE kj-http)
target_compile_features(coworkerd-kj-http-websocket-detach-test PRIVATE cxx_std_23)
add_test(NAME node-kj-http-websocket-detach COMMAND coworkerd-kj-http-websocket-detach-test)
set_tests_properties(node-kj-http-websocket-detach PROPERTIES TIMEOUT 15)
add_executable(coworkerd-websocket-transport-test EXCLUDE_FROM_ALL node/websocket-transport-test.c++)
target_link_libraries(coworkerd-websocket-transport-test PRIVATE common)
foreach(case writer peer-transfer handoff-read managed-handoff-read detach relay-duplex relay-close relay-handoff-terminal relay-handoff-pause relay-coalesced-observation relay-receive-budget relay-native-pipe-budget relay-failure relay-remote-limit)
  add_test(NAME node-websocket-transport-${case} COMMAND coworkerd-websocket-transport-test ${case})
  set_tests_properties(node-websocket-transport-${case} PROPERTIES TIMEOUT 10)
endforeach()
add_executable(coworkerd-websocket-call-test EXCLUDE_FROM_ALL node/websocket-call-test.c++)
target_link_libraries(coworkerd-websocket-call-test PRIVATE common)
target_compile_features(coworkerd-websocket-call-test PRIVATE cxx_std_23)
add_test(NAME node-websocket-call COMMAND coworkerd-websocket-call-test)
set_tests_properties(node-websocket-call PROPERTIES TIMEOUT 15)

add_executable(coworkerd-http-relay-test EXCLUDE_FROM_ALL node/http-relay-test.c++)
target_link_libraries(coworkerd-http-relay-test PRIVATE common)
foreach(case known unknown duplex-cancel duplex-unknown-length early-response
    client-upload-disconnect backend-upload-disconnect execution-lifecycle)
  add_test(NAME node-http-relay-${case} COMMAND coworkerd-http-relay-test ${case})
  set_tests_properties(node-http-relay-${case} PROPERTIES TIMEOUT 10)
endforeach()

add_library(coworkerd-control
  apiserver/deployment-tool.c++
  apiserver/tenants.c++
)
target_link_libraries(coworkerd-control PUBLIC common)
add_executable(coworkerd-apiserver
  apiserver/main.c++
)
target_include_directories(coworkerd-apiserver PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/apiserver")
target_link_libraries(coworkerd-apiserver PRIVATE coworkerd-control)
add_executable(coworkerd-deployment-limits-test EXCLUDE_FROM_ALL apiserver/deployment-limits-test.c++)
target_link_libraries(coworkerd-deployment-limits-test PRIVATE coworkerd-control)
add_test(NAME deployment-manifest-limits COMMAND coworkerd-deployment-limits-test manifest)
add_test(NAME deployment-activation-limits COMMAND coworkerd-deployment-limits-test activation)
add_executable(coworkerd-activation-deletion-test EXCLUDE_FROM_ALL apiserver/activation-deletion-test.c++)
target_link_libraries(coworkerd-activation-deletion-test PRIVATE coworkerd-control)
add_test(NAME deployment-activation-deletion COMMAND coworkerd-activation-deletion-test)
add_test(NAME deployment-limits-write COMMAND coworkerd-activation-deletion-test limits)
set_tests_properties(deployment-activation-deletion deployment-limits-write PROPERTIES TIMEOUT 20)

# The workerd processes' launcher: Linux only; the node starts workerd through it when the sandbox
# is on (launcher/PROTOCOL.md). It reads the release metadata from the same generated header.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  enable_language(C)
  add_executable(coworkerd-launcher launcher/launcher.c)
  target_include_directories(coworkerd-launcher PRIVATE "${GENERATED_DIR}")
  target_compile_options(coworkerd-launcher PRIVATE -O2 -Wall -Wextra)
  add_dependencies(coworkerd coworkerd-launcher)
endif()

# A component test against the actual durable log and reader, without running a cluster.
add_executable(coworkerd-durable-channel-test EXCLUDE_FROM_ALL
  node/durable-channel-test.c++
  node/durable-transaction-test.c++
  node/forwarding-loop.c++
  node/native-execution-transport.c++
  node/tenants.c++
  node/memory-watermark.c++
  node/durable-log.c++
  node/durable-transaction.c++
  node/durable-log-peers.c++
  node/durable-log-port.c++
  node/alarm-schedule.c++
  node/root-objects.c++
  node/durable-shards.c++
  node/membership.c++
  node/blob-store.c++
  node/peer-auth.c++
)
target_include_directories(coworkerd-durable-channel-test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/node")
target_link_libraries(coworkerd-durable-channel-test PRIVATE common kj-tls-local)

# This gate runs the already built unit/component tests without starting a cluster.
enable_testing()
add_executable(coworkerd-native-rpc-session-test EXCLUDE_FROM_ALL node/native-rpc-session-test.c++)
target_link_libraries(coworkerd-native-rpc-session-test PRIVATE common)
add_test(NAME node-native-rpc-session COMMAND coworkerd-native-rpc-session-test)
set_tests_properties(node-native-rpc-session PROPERTIES TIMEOUT 30)
add_executable(coworkerd-binding-rpc-test EXCLUDE_FROM_ALL node/binding-rpc-test.c++)
target_link_libraries(coworkerd-binding-rpc-test PRIVATE common)
add_test(NAME node-binding-rpc-lifetime COMMAND coworkerd-binding-rpc-test)
set_tests_properties(node-binding-rpc-lifetime PROPERTIES TIMEOUT 30)
add_executable(coworkerd-durable-parent-control-test EXCLUDE_FROM_ALL node/durable-parent-control-test.c++)
target_link_libraries(coworkerd-durable-parent-control-test PRIVATE common)
add_test(NAME node-durable-parent-control COMMAND coworkerd-durable-parent-control-test)
set_tests_properties(node-durable-parent-control PROPERTIES TIMEOUT 30)
add_executable(coworkerd-native-grant-test EXCLUDE_FROM_ALL
  node/native-grant-test.c++ node/native-execution-transport.c++ node/forwarding-loop.c++ node/tenants.c++)
target_link_libraries(coworkerd-native-grant-test PRIVATE common)
add_test(NAME node-native-grant-owner COMMAND coworkerd-native-grant-test)
add_test(NAME node-durable-sql-grant COMMAND coworkerd-native-grant-test durable-sql)
set_tests_properties(node-durable-sql-grant PROPERTIES TIMEOUT 30)
add_test(NAME node-durable-grant-owner COMMAND coworkerd-native-grant-test durable)
set_tests_properties(node-durable-grant-owner PROPERTIES TIMEOUT 30)
add_test(NAME node-durable-registration-deadline COMMAND coworkerd-native-grant-test durable-registration-deadline)
set_tests_properties(node-durable-registration-deadline PROPERTIES TIMEOUT 30)
add_test(NAME node-binding-open-drain COMMAND coworkerd-native-grant-test binding-drain)
add_test(NAME node-managed-websocket-input COMMAND coworkerd-native-grant-test socket-input)
set_tests_properties(node-managed-websocket-input PROPERTIES TIMEOUT 30)
add_test(NAME node-managed-websocket-grant COMMAND coworkerd-native-grant-test socket-frame)
set_tests_properties(node-managed-websocket-grant PROPERTIES TIMEOUT 30)
add_test(NAME node-binding-forward-memory-refusal COMMAND coworkerd-native-grant-test binding-memory)
set_tests_properties(node-binding-open-drain PROPERTIES TIMEOUT 30)
set_tests_properties(node-native-grant-owner PROPERTIES TIMEOUT 30)
add_executable(coworkerd-process-culprit-test EXCLUDE_FROM_ALL node/process-culprit-test.c++)
target_link_libraries(coworkerd-process-culprit-test PRIVATE common)
add_test(NAME node-threaded-cpu-culprit COMMAND coworkerd-process-culprit-test cpu)
add_test(NAME node-threaded-memory-culprit COMMAND coworkerd-process-culprit-test memory)
add_test(NAME node-threaded-fatal-culprit COMMAND coworkerd-process-culprit-test fatal)
add_executable(coworkerd-worker-history-test EXCLUDE_FROM_ALL node/worker-history-test.c++
  node/async-log.c++ node/worker-history.c++)
target_link_libraries(coworkerd-worker-history-test PRIVATE common)
add_test(NAME node-worker-history COMMAND coworkerd-worker-history-test)
add_test(NAME node-worker-history-process COMMAND coworkerd-worker-history-test process)
add_test(NAME node-worker-history-slow COMMAND coworkerd-worker-history-test slow)
set_tests_properties(node-worker-history node-worker-history-process node-worker-history-slow PROPERTIES TIMEOUT 60)
add_executable(coworkerd-log-cleaning-test EXCLUDE_FROM_ALL node/log-cleaning-test.c++ node/async-log.c++ node/worker-history.c++
  node/secret-dictionary.c++)
target_link_libraries(coworkerd-log-cleaning-test PRIVATE common)
set(COWORKERD_TEST_WORKERD "auto" CACHE STRING
  "Patched workerd for kernel component tests: auto detects a fetched Linux or in-tree binary; empty omits kernel tests")
# Resolve the cached choice on every configure: a kernel built later must enable
# its tests in this same build tree. Keep an explicitly empty choice empty.
set(COWORKERD_TEST_WORKERD_PATH "${COWORKERD_TEST_WORKERD}")
if(COWORKERD_TEST_WORKERD STREQUAL "auto")
  set(COWORKERD_TEST_WORKERD_PATH "")
  if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Linux" AND NOT CMAKE_CROSSCOMPILING AND
      CMAKE_HOST_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|aarch64|arm64)$" AND
      IS_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/build/kernel")
    find_package(Python3 COMPONENTS Interpreter REQUIRED)
    execute_process(COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/scripts/fetch-kernel.py" --installed
      OUTPUT_VARIABLE COWORKERD_INSTALLED_KERNEL OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
    if(COWORKERD_INSTALLED_KERNEL)
      set(COWORKERD_TEST_WORKERD_PATH "${COWORKERD_INSTALLED_KERNEL}/workerd")
    endif()
  endif()
  if(COWORKERD_TEST_WORKERD_PATH STREQUAL "")
    set(COWORKERD_TEST_WORKERD_PATH "${CMAKE_CURRENT_SOURCE_DIR}/workerd/bazel-bin/src/workerd/server/workerd")
  endif()
  if(NOT EXISTS "${COWORKERD_TEST_WORKERD_PATH}")
    set(COWORKERD_TEST_WORKERD_PATH "")
  endif()
endif()
add_test(NAME node-log-stream COMMAND coworkerd-log-cleaning-test streams)
add_test(NAME node-log-many-values COMMAND coworkerd-log-cleaning-test many-values)
add_test(NAME node-log-many-values-equivalence COMMAND coworkerd-log-cleaning-test many-values-equivalence)
add_test(NAME node-log-multi-line-values COMMAND coworkerd-log-cleaning-test multi-line-values)
add_test(NAME node-log-generations COMMAND coworkerd-log-cleaning-test generations)
add_test(NAME node-secret-rotations COMMAND coworkerd-log-cleaning-test secret-rotations)
add_test(NAME node-secret-limits COMMAND coworkerd-log-cleaning-test secret-limits)
add_test(NAME node-secret-share COMMAND coworkerd-log-cleaning-test secret-share)
add_test(NAME node-secret-pinned-recovery COMMAND coworkerd-log-cleaning-test secret-pinned-recovery)
add_test(NAME node-secret-recovery-cooldown COMMAND coworkerd-log-cleaning-test secret-recovery-cooldown)
add_test(NAME node-log-stale COMMAND coworkerd-log-cleaning-test stale-lines)
set_tests_properties(node-log-stream node-log-many-values PROPERTIES TIMEOUT 30)
set_tests_properties(node-log-generations node-secret-rotations node-secret-limits node-secret-share
  node-secret-pinned-recovery node-secret-recovery-cooldown node-log-stale PROPERTIES TIMEOUT 60)
add_executable(coworkerd-node-contract-test EXCLUDE_FROM_ALL
  node/node-contract-test.c++ node/memory-watermark.c++ node/bundle-cache.c++ node/tenants.c++
  node/desired-state.c++)
target_link_libraries(coworkerd-node-contract-test PRIVATE common)
add_test(NAME durable-parked-websocket COMMAND coworkerd-durable-channel-test parked-websocket)
add_test(NAME durable-websocket-handoff-progress COMMAND coworkerd-durable-channel-test websocket-handoff-progress)
add_test(NAME durable-websocket-handoff-position COMMAND coworkerd-durable-channel-test websocket-handoff-position)
add_test(NAME durable-websocket-frame-budget COMMAND coworkerd-durable-channel-test websocket-frame-budget)
add_test(NAME durable-websocket-upload-metadata COMMAND coworkerd-durable-channel-test websocket-upload-metadata)
add_test(NAME durable-websocket-delivery COMMAND coworkerd-durable-channel-test websocket-delivery)
add_test(NAME durable-websocket-upload-budget COMMAND coworkerd-durable-channel-test websocket-upload-budget)
add_test(NAME durable-threaded-alarms COMMAND coworkerd-durable-channel-test threaded-alarms)
add_test(NAME durable-shard-leaves COMMAND coworkerd-durable-channel-test shard-leaves)
add_test(NAME durable-epoch-command COMMAND coworkerd-durable-channel-test epoch-command)
add_test(NAME durable-bounded-stop COMMAND coworkerd-durable-channel-test bounded-stop)
add_test(NAME durable-object-news COMMAND coworkerd-durable-channel-test object-news)
add_test(NAME durable-object-boundary COMMAND coworkerd-durable-channel-test object-boundary)
add_test(NAME durable-process-end COMMAND coworkerd-durable-channel-test process-end)
add_test(NAME durable-peer-sessions COMMAND coworkerd-durable-channel-test peer-sessions)
add_test(NAME durable-peer-inbox COMMAND coworkerd-durable-channel-test peer-inbox)
add_test(NAME durable-peer-sessions-end COMMAND coworkerd-durable-channel-test peer-sessions-end)
add_test(NAME durable-log-ends-in-flight COMMAND coworkerd-durable-channel-test log-ends-in-flight)
add_test(NAME durable-log-cannot-go-on COMMAND coworkerd-durable-channel-test log-cannot-go-on)
add_test(NAME durable-log-short-silences COMMAND coworkerd-durable-channel-test log-short-silences)
add_test(NAME durable-log-stands-still COMMAND coworkerd-durable-channel-test log-stands-still)
add_test(NAME durable-log-loop-trace COMMAND coworkerd-durable-channel-test log-loop-trace)
add_test(NAME durable-peer-connect-capabilities COMMAND coworkerd-durable-channel-test peer-connect-capabilities)
add_test(NAME durable-transaction-boundaries COMMAND coworkerd-durable-channel-test transaction-boundaries)
add_test(NAME durable-lease-tracker COMMAND coworkerd-durable-channel-test lease-tracker)
foreach(case caller-lease-transitions binding-parent control-execution-cancellation control-execution-direct control-execution-mailbox execution-grant-handoff execution-http-reports native-session-idle-budget request-release-reports response-end-reports native-refusal-reports execution-incarnation-publication execution-client-state native-open-reports native-start-reports execution-progress-snapshots execution-destination-retirement execution-budget-return-lifecycle execution-completion-reservations request-counters admission-finish-order execution-grant-ownership native-config cpu-affinity-and-process-heat deadlines event-loop shutdown-signals once-per-turn memory-events durable-not-sent tenant-line-truncation trial-verdicts leases tree-lease budget identity placement cpu-saturation package module-types cache
    cache-unavailable cache-deadline cache-capacity cache-single-flight cpu-culprit-current-behavior memory-culprit)
  add_test(NAME node-${case} COMMAND coworkerd-node-contract-test ${case})
endforeach()
set_tests_properties(node-execution-http-reports node-native-session-idle-budget node-request-release-reports node-response-end-reports node-native-refusal-reports node-execution-incarnation-publication node-execution-client-state node-native-open-reports node-native-start-reports node-execution-progress-snapshots node-execution-destination-retirement node-execution-budget-return-lifecycle node-execution-completion-reservations
  PROPERTIES TIMEOUT 20)
add_test(NAME node-durable-home-plan COMMAND coworkerd-node-contract-test durable-home-plan)
add_test(NAME node-durable-admission-budget COMMAND coworkerd-node-contract-test durable-admission-budget)
add_test(NAME node-alarm-answer-classification COMMAND coworkerd-node-contract-test alarm-answer-classification)
add_test(NAME node-ordinary-resource-admission COMMAND coworkerd-node-contract-test ordinary-resource-admission)
add_test(NAME node-cgroup-memory COMMAND coworkerd-node-contract-test cgroup-memory)
add_test(NAME node-process-rss-warning COMMAND coworkerd-node-contract-test process-rss-warning)
add_test(NAME node-ingress-descriptor-plan COMMAND coworkerd-node-contract-test ingress-descriptor-plan)
add_test(NAME node-runtime-root-format COMMAND coworkerd-node-contract-test runtime-root-format)
foreach(asset_test route-target route-worker-first route-navigation resolve-html resolve-not-found package-owner package-startup package-owner-exit package-capacity package-code-capacity)
  add_test(NAME node-asset-${asset_test} COMMAND coworkerd-node-contract-test asset-${asset_test})
endforeach()
set_tests_properties(node-asset-package-owner node-asset-package-startup
  node-asset-package-owner-exit node-asset-package-capacity node-asset-package-code-capacity PROPERTIES TIMEOUT 30)
add_test(NAME node-ingress-routing-view COMMAND coworkerd-node-contract-test ingress-routing-view)
add_test(NAME node-ingress-routing-publication COMMAND coworkerd-node-contract-test ingress-routing-publication)
add_test(NAME node-ingress-routing-store-publication COMMAND coworkerd-node-contract-test ingress-routing-store-publication)
add_test(NAME node-ingress-routing-incremental-reader COMMAND coworkerd-node-contract-test ingress-routing-incremental-reader)
set_tests_properties(node-ingress-routing-incremental-reader PROPERTIES TIMEOUT 60)
add_test(NAME node-ingress-routing-differential COMMAND coworkerd-node-contract-test ingress-routing-differential)
add_executable(coworkerd-forwarding-loop-test EXCLUDE_FROM_ALL node/forwarding-loop-test.c++ node/forwarding-loop.c++ node/native-execution-transport.c++ node/tenants.c++)
target_link_libraries(coworkerd-forwarding-loop-test PRIVATE common)
add_executable(coworkerd-ingress-control-test EXCLUDE_FROM_ALL
  node/ingress-control-test.c++ node/forwarding-loop.c++ node/native-execution-transport.c++ node/tenants.c++)
target_link_libraries(coworkerd-ingress-control-test PRIVATE common)
add_test(NAME node-binding-upgrade-handoff COMMAND coworkerd-ingress-control-test upgrade)
add_test(NAME node-binding-rpc-counts COMMAND coworkerd-ingress-control-test rpc-counts)
add_test(NAME node-binding-memory-refusals COMMAND coworkerd-ingress-control-test binding-memory)
add_test(NAME node-websocket-binding-refill COMMAND coworkerd-ingress-control-test websocket-binding-refill)
set_tests_properties(node-websocket-binding-refill PROPERTIES TIMEOUT 10)
set_tests_properties(node-binding-memory-refusals PROPERTIES TIMEOUT 30)
set_tests_properties(node-binding-rpc-counts PROPERTIES TIMEOUT 30)
add_test(NAME node-ingress-execution-control COMMAND coworkerd-ingress-control-test)
add_test(NAME node-ingress-execution-http COMMAND coworkerd-ingress-control-test http)
add_test(NAME node-native-upgrade-response COMMAND coworkerd-ingress-control-test native-upgrade-response)
set_tests_properties(node-ingress-execution-http node-native-upgrade-response PROPERTIES TIMEOUT 30)
set_tests_properties(node-ingress-execution-control PROPERTIES TIMEOUT 30)
add_test(NAME node-ingress-preparation COMMAND coworkerd-forwarding-loop-test prepare)
add_test(NAME node-binding-preparation COMMAND coworkerd-forwarding-loop-test binding)
foreach(asset_test reacquire drain)
  add_test(NAME node-forwarding-loop-asset-${asset_test} COMMAND coworkerd-forwarding-loop-test asset-${asset_test})
  set_tests_properties(node-forwarding-loop-asset-${asset_test} PROPERTIES TIMEOUT 15)
endforeach()
set_tests_properties(node-binding-preparation PROPERTIES TIMEOUT 30)
set_tests_properties(node-ingress-preparation PROPERTIES TIMEOUT 30)
function(add_forwarding_loop_case label count)
  add_test(NAME node-forwarding-loop-${label} COMMAND "${CMAKE_COMMAND}"
    "-DPROGRAM=$<TARGET_FILE:coworkerd-forwarding-loop-test>" "-DCOUNT=${count}"
    -P "${CMAKE_CURRENT_SOURCE_DIR}/node/forwarding-loop-test.cmake")
  set_tests_properties(node-forwarding-loop-${label} PROPERTIES TIMEOUT 30)
endfunction()
add_forwarding_loop_case(one 1)
add_forwarding_loop_case(two 2)
add_forwarding_loop_case(four 4)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_test(NAME node-forwarding-loop-port-reservation COMMAND coworkerd-forwarding-loop-test port-reservation)
  set_tests_properties(node-forwarding-loop-port-reservation PROPERTIES TIMEOUT 10)
endif()
add_executable(coworkerd-peer-sessions-test EXCLUDE_FROM_ALL
  node/peer-sessions-test.c++ node/forwarding-loop.c++ node/native-execution-transport.c++ node/peer-auth.c++ node/tenants.c++)
target_link_libraries(coworkerd-peer-sessions-test PRIVATE common)
foreach(case nonce-replay key-retirement peer-replacement loss-and-avoidance purpose-and-budget ingress-peer-forward lease-and-rpc
    binding-peer-attempt-races peer-object-dispatch-races published-peer-metrics)
  add_test(NAME node-peer-sessions-${case} COMMAND coworkerd-peer-sessions-test ${case})
  set_tests_properties(node-peer-sessions-${case} PROPERTIES TIMEOUT 30)
endforeach()
add_executable(coworkerd-loop-mailbox-test EXCLUDE_FROM_ALL node/loop-mailbox-test.c++)
target_link_libraries(coworkerd-loop-mailbox-test PRIVATE common)
foreach(case order turns closed signal value question question-closed second-asker ended object in-flight caller-lease)
  add_test(NAME node-loop-mailbox-${case} COMMAND coworkerd-loop-mailbox-test ${case})
  set_tests_properties(node-loop-mailbox-${case} PROPERTIES TIMEOUT 10)
endforeach()
add_executable(coworkerd-egress-outbound-test EXCLUDE_FROM_ALL
  node/egress-outbound-test.c++ node/egress.c++ node/egress-destination.c++
  node/egress-records.c++ node/egress-tunnel.c++ node/egress-tcp.c++)
target_link_libraries(coworkerd-egress-outbound-test PRIVATE common kj-tls-local)
foreach(case response unavailable thrown off stalled reservation background-reservation private-grant without-private-grant
    timeout untagged-timeout tagged-overloaded depth head no-content not-modified
    head-wire no-content-wire not-modified-wire source-ownership expired-event actor-budget held-socket deadlines
    addresses addresses-without-grant node-ports cluster-entries unresolved-name one-refresh local-nat64 lookup-places changed-name short-forms)
  add_test(NAME node-outbound-egress-${case} COMMAND coworkerd-egress-outbound-test ${case})
  set_tests_properties(node-outbound-egress-${case} PROPERTIES TIMEOUT 10)
endforeach()
# The bodies fetch() carries: the target's answer, the script's upload and an outbound Worker's answer.
set(relayed_body_cases whole whole-length empty empty-length pause pause-length)
foreach(path response response-tls refused-upgrade upload upload-tls outbound outbound-rpc)
  set(cases ${relayed_body_cases})
  if(path MATCHES "^outbound")
    list(APPEND cases call-fails call-fails-after-stream call-fails-length call-ends-after-stream)
  else()
    list(APPEND cases cut-inside-chunk cut-between-chunks cut-length)
  endif()
  if(NOT path MATCHES "upgrade|rpc|tls")
    list(APPEND cases cancelled)
  endif()
  if(path STREQUAL "upload")
    list(APPEND cases cut-connection)
  elseif(path STREQUAL "response-tls")
    list(APPEND cases cut-without-notice)
  elseif(path STREQUAL "outbound")
    list(APPEND cases call-never-ends)
  endif()
  foreach(case ${cases})
    add_test(NAME node-relayed-body-${path}-${case} COMMAND coworkerd-egress-outbound-test ${path}:${case})
    set_tests_properties(node-relayed-body-${path}-${case} PROPERTIES TIMEOUT 10)
  endforeach()
endforeach()
add_executable(coworkerd-egress-tcp-test EXCLUDE_FROM_ALL
  node/egress-tcp-test.c++ node/egress.c++ node/egress-destination.c++
  node/egress-records.c++ node/egress-tunnel.c++ node/egress-tcp.c++)
target_link_libraries(coworkerd-egress-tcp-test PRIVATE common kj-tls-local)
foreach(case addresses addresses-without-grant authorities ports node-ports refusals bytes ends target-sees answers reset-pause limits withdrawn leaving killed failures tenants members
    joined-while-dialling unresolved-name lookup-places)
  add_test(NAME node-egress-tcp-${case} COMMAND coworkerd-egress-tcp-test ${case})
  set_tests_properties(node-egress-tcp-${case} PROPERTIES TIMEOUT 60)
endforeach()
add_executable(coworkerd-egress-roots-test EXCLUDE_FROM_ALL node/egress-roots-test.c++ node/egress-roots.c++)
target_link_libraries(coworkerd-egress-roots-test PRIVATE common)
foreach(case set sealed)
  add_test(NAME node-egress-roots-${case} COMMAND coworkerd-egress-roots-test ${case})
  set_tests_properties(node-egress-roots-${case} PROPERTIES TIMEOUT 10)
endforeach()
add_executable(coworkerd-egress-records-test EXCLUDE_FROM_ALL node/egress-records-test.c++ node/egress-records.c++)
target_link_libraries(coworkerd-egress-records-test PRIVATE common)
foreach(case written torn end-waits read)
  add_test(NAME node-egress-records-${case} COMMAND coworkerd-egress-records-test ${case})
  set_tests_properties(node-egress-records-${case} PROPERTIES TIMEOUT 10)
endforeach()
add_test(NAME node-outbound-attachment-lifetime COMMAND coworkerd-node-contract-test outbound-attachment-lifetime)
add_test(NAME node-published-catalog COMMAND coworkerd-node-contract-test published-catalog)
add_test(NAME node-outbound-invocation-identity COMMAND coworkerd-node-contract-test outbound-invocation-identity)
add_test(NAME node-admission-credit-lifetime COMMAND coworkerd-node-contract-test admission-credit-lifetime)
add_test(NAME node-peer-half-close COMMAND coworkerd-node-contract-test peer-half-close)
add_test(NAME node-peer-session-liveness COMMAND coworkerd-node-contract-test peer-session-liveness)
add_test(NAME node-live-request-lease COMMAND coworkerd-node-contract-test live-request-lease)
add_test(NAME node-invocation-lease-lifecycle COMMAND coworkerd-node-contract-test invocation-lease-lifecycle)
add_test(NAME node-invocation-lease-websocket-log-event COMMAND coworkerd-node-contract-test invocation-lease-websocket-log-event)
foreach(case budget discard socket expiry)
  add_test(NAME node-invocation-lease-generation-${case}
    COMMAND coworkerd-node-contract-test invocation-lease-generation-${case})
endforeach()
# The object store client's kept-alive connections, against a loopback store of the test's own.
add_executable(coworkerd-object-store-test EXCLUDE_FROM_ALL common/object-store-test.c++)
target_link_libraries(coworkerd-object-store-test PRIVATE common)
foreach(case reuse broken retry-rules backoff backoff-safety backoff-deadline slow-upload legacy-budgets
    delete-replacement timeout create-failure limits heartbeat extra-answer control-plane-addresses
    node-summary summary-publisher store-time)
  add_test(NAME object-store-${case} COMMAND coworkerd-object-store-test ${case})
  set_tests_properties(object-store-${case} PROPERTIES TIMEOUT 60)
endforeach()
add_executable(coworkerd-membership-test EXCLUDE_FROM_ALL node/membership-test.c++ node/membership.c++)
target_include_directories(coworkerd-membership-test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/node")
target_link_libraries(coworkerd-membership-test PRIVATE common)
foreach(case control-plane-member-order control-plane-startup-retry lease-ended-event lease-closed-before-removal
    lease-judged-by-two-threads lease-clock-store-time heartbeat-withheld control-rounds kept-owners generation-record generation-wait generation-late generation-unreadable)
  add_test(NAME node-membership-${case} COMMAND coworkerd-membership-test ${case})
  set_tests_properties(node-membership-${case} PROPERTIES TIMEOUT 30)
endforeach()
add_executable(coworkerd-config-test EXCLUDE_FROM_ALL common/config-test.c++)
target_link_libraries(coworkerd-config-test PRIVATE common)
add_executable(coworkerd-tenancy-test EXCLUDE_FROM_ALL common/tenancy-test.c++)
target_link_libraries(coworkerd-tenancy-test PRIVATE common)
foreach(case records fields bounds collisions)
  add_test(NAME tenant-outbound-${case} COMMAND coworkerd-tenancy-test ${case})
endforeach()
add_test(NAME node-config-idle COMMAND coworkerd-config-test idle)
add_test(NAME node-config-call-admission COMMAND coworkerd-config-test admission)
add_test(NAME node-config-placement COMMAND coworkerd-config-test placement)
add_test(NAME node-config-memory COMMAND coworkerd-config-test memory)
add_test(NAME node-config-rotation COMMAND coworkerd-config-test rotation)
add_test(NAME node-config-websocket COMMAND coworkerd-config-test websocket)
add_test(NAME node-config-durable COMMAND coworkerd-config-test durable)
add_test(NAME node-config-egress COMMAND coworkerd-config-test egress)
add_test(NAME node-config-liveness-grace COMMAND coworkerd-config-test liveness-grace)
add_test(NAME node-config-storage-retries COMMAND coworkerd-config-test storage-retries)
add_executable(coworkerd-v8-sandbox-test EXCLUDE_FROM_ALL node/v8-sandbox-test.c++ node/v8-sandbox.c++)
target_include_directories(coworkerd-v8-sandbox-test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/node")
target_link_libraries(coworkerd-v8-sandbox-test PRIVATE common)
foreach(case guard-regions scale lowered off-build insecure-build required unknown machine-gaps map-count-first parse probe)
  add_test(NAME node-v8-sandbox-${case} COMMAND coworkerd-v8-sandbox-test ${case})
endforeach()
set(COWORKERD_TEST_JUNIT "" CACHE FILEPATH "Optional JUnit result path for the check target")
set(COWORKERD_TEST_REPORT_ARGS)
if(COWORKERD_TEST_JUNIT)
  list(APPEND COWORKERD_TEST_REPORT_ARGS --output-junit "${COWORKERD_TEST_JUNIT}")
endif()
add_custom_target(check
  COMMAND "${CMAKE_CTEST_COMMAND}" --output-on-failure --no-tests=error -C $<CONFIG> ${COWORKERD_TEST_REPORT_ARGS}
  DEPENDS coworkerd-egress-outbound-test coworkerd-egress-records-test coworkerd-egress-tcp-test coworkerd-egress-roots-test coworkerd-activation-deletion-test coworkerd-deployment-limits-test coworkerd-durable-channel-test coworkerd-node-contract-test coworkerd-process-culprit-test coworkerd-log-cleaning-test coworkerd-worker-history-test coworkerd-config-test
    coworkerd-resident-http-test coworkerd-kj-http-small-response-test coworkerd-kj-http-websocket-detach-test
    coworkerd-websocket-call-test coworkerd-websocket-transport-test coworkerd-http-relay-test coworkerd-object-store-test coworkerd-membership-test coworkerd-v8-sandbox-test coworkerd-platform-definition-test coworkerd-platform-test coworkerd-tenancy-test
    coworkerd coworkerd-apiserver coworkerd-forwarding-loop-test coworkerd-loop-mailbox-test coworkerd-ingress-control-test coworkerd-peer-sessions-test coworkerd-native-rpc-session-test coworkerd-binding-rpc-test coworkerd-native-grant-test coworkerd-durable-parent-control-test
  USES_TERMINAL)

# The CLI tests use the Wrangler and Miniflare versions pinned in cli/package-lock.json.
find_program(COWORKERD_TEST_NODE NAMES node)
if(NOT COWORKERD_TEST_NODE)
  set(COWORKERD_TEST_NODE node)
endif()

add_test(NAME example-outbound-allowlist COMMAND "${COWORKERD_TEST_NODE}" --test
  "${CMAKE_CURRENT_SOURCE_DIR}/examples/outbound-allowlist/policy.test.mjs")
set_tests_properties(example-outbound-allowlist PROPERTIES TIMEOUT 10)

add_test(NAME docker-healthcheck COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/docker/healthcheck.test.mjs")
set_tests_properties(docker-healthcheck PROPERTIES TIMEOUT 20)

foreach(case clean non-atomic http disconnect partial-http read-back recovered retried-winner retried-conflict
    committed-503 committed-503-read-back 503-read-back init init-retried literal-cleanup bucket)
  add_test(NAME node-storage-check-${case} COMMAND "${COWORKERD_TEST_NODE}"
    "${CMAKE_CURRENT_SOURCE_DIR}/node/storage-probe.test.mjs" "$<TARGET_FILE:coworkerd>" "${case}"
    "$<TARGET_FILE:coworkerd-apiserver>")
  set_tests_properties(node-storage-check-${case} PROPERTIES TIMEOUT 30)
endforeach()
add_test(NAME apiserver-deployment-outcome COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/apiserver/deployment-outcome.test.mjs" "$<TARGET_FILE:coworkerd-apiserver>")
set_tests_properties(apiserver-deployment-outcome PROPERTIES TIMEOUT 65)
add_test(NAME apiserver-control-plane-registration COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/apiserver/control-plane-registration.test.mjs" "$<TARGET_FILE:coworkerd-apiserver>")
set_tests_properties(apiserver-control-plane-registration PROPERTIES TIMEOUT 45)
add_test(NAME apiserver-node-state-summary COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/apiserver/node-state-summary.test.mjs" "$<TARGET_FILE:coworkerd-apiserver>")
set_tests_properties(apiserver-node-state-summary PROPERTIES TIMEOUT 45)
add_test(NAME apiserver-tenant-outbound COMMAND "${COWORKERD_TEST_NODE}"
  "${CMAKE_CURRENT_SOURCE_DIR}/apiserver/tenant-outbound.test.mjs" "$<TARGET_FILE:coworkerd-apiserver>")
set_tests_properties(apiserver-tenant-outbound PROPERTIES TIMEOUT 40)

# A configured patched Workerd is external to the CMake targets. This component
# starts a single process on a loopback port, with no node, control plane, or storage.
if(NOT COWORKERD_TEST_WORKERD_PATH STREQUAL "")
  if(NOT EXISTS "${COWORKERD_TEST_WORKERD_PATH}")
    message(FATAL_ERROR "COWORKERD_TEST_WORKERD does not exist: ${COWORKERD_TEST_WORKERD_PATH}")
  endif()
  add_test(NAME node-log-redaction COMMAND coworkerd-log-cleaning-test "${COWORKERD_TEST_WORKERD_PATH}")
  set_tests_properties(node-log-redaction PROPERTIES TIMEOUT 30)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    get_filename_component(TEST_KERNEL_DIRECTORY "${COWORKERD_TEST_WORKERD_PATH}" DIRECTORY)
    set(COWORKERD_TEST_THREADED_PATH "${TEST_KERNEL_DIRECTORY}/coworkerd-threaded")
    if(NOT EXISTS "${COWORKERD_TEST_THREADED_PATH}")
      message(FATAL_ERROR "The threaded test kernel does not exist: ${COWORKERD_TEST_THREADED_PATH}")
    endif()
    add_test(NAME node-forwarding-listener-startup COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/forwarding-listener-startup.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-forwarding-listener-startup PROPERTIES TIMEOUT 40)
    add_test(NAME node-child-memory COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/node-child-memory.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-child-memory PROPERTIES TIMEOUT 15)
    add_test(NAME node-control-plane-addresses COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/apiserver/control-plane-registration.test.mjs" "$<TARGET_FILE:coworkerd-apiserver>"
      "$<TARGET_FILE:coworkerd>" "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-control-plane-addresses PROPERTIES TIMEOUT 45)
    add_test(NAME node-state-summary COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/apiserver/node-state-summary.test.mjs" "$<TARGET_FILE:coworkerd-apiserver>"
      "$<TARGET_FILE:coworkerd>" "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-state-summary PROPERTIES TIMEOUT 45)
    add_test(NAME node-ordinary-websocket-endpoint COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/ordinary-endpoint.test.mjs" "$<TARGET_FILE:coworkerd-platform-test>"
      "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-ordinary-websocket-endpoint PROPERTIES TIMEOUT 100)
    add_test(NAME node-ordinary-admission-after-load COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/ordinary-endpoint.test.mjs" "$<TARGET_FILE:coworkerd-platform-test>"
      "${COWORKERD_TEST_THREADED_PATH}" --admission)
    set_tests_properties(node-ordinary-admission-after-load PROPERTIES TIMEOUT 30)
    add_test(NAME node-memory-pressure-bands COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/ordinary-endpoint.test.mjs" "$<TARGET_FILE:coworkerd-platform-test>"
      "${COWORKERD_TEST_THREADED_PATH}" --pressure)
    set_tests_properties(node-memory-pressure-bands PROPERTIES TIMEOUT 45)
    add_test(NAME node-ordinary-binding-during-drain COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/ordinary-endpoint.test.mjs" "$<TARGET_FILE:coworkerd-platform-test>"
      "${COWORKERD_TEST_THREADED_PATH}" --drain)
    set_tests_properties(node-ordinary-binding-during-drain PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-storage-lifecycle COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-storage-lifecycle.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-threaded-durable-storage-lifecycle PROPERTIES TIMEOUT 35)
    add_test(NAME node-threaded-durable-process-memory COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-process-memory.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-threaded-durable-process-memory PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-process-heap COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-process-memory.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" heap)
    set_tests_properties(node-threaded-durable-process-heap PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-reset-progress COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-reset-progress.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-threaded-durable-reset-progress PROPERTIES TIMEOUT 25)
    add_test(NAME node-threaded-durable-cpu-events COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" cpu-events)
    set_tests_properties(node-threaded-durable-cpu-events PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-launch COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}")
    set_tests_properties(node-threaded-durable-launch PROPERTIES TIMEOUT 20)
    add_test(NAME node-process-supervision COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/process-supervision.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" "$<TARGET_FILE:coworkerd-apiserver>")
    set_tests_properties(node-process-supervision PROPERTIES TIMEOUT 45)
    add_test(NAME node-thread-start-recovery COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/process-supervision.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" "$<TARGET_FILE:coworkerd-apiserver>" thread-starts)
    set_tests_properties(node-thread-start-recovery PROPERTIES TIMEOUT 60)
    add_test(NAME node-shared-application-cold-placement COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" shared-application-cold-placement)
    set_tests_properties(node-shared-application-cold-placement PROPERTIES TIMEOUT 30)
    add_test(NAME node-native-cold-registration-expiry COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" session-registration-cold-abandon)
    set_tests_properties(node-native-cold-registration-expiry PROPERTIES TIMEOUT 20)
    add_test(NAME node-threaded-durable-home-reservation COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" home-reservation)
    set_tests_properties(node-threaded-durable-home-reservation PROPERTIES TIMEOUT 20)
    add_test(NAME node-threaded-durable-home-resource COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" home-resource)
    set_tests_properties(node-threaded-durable-home-resource PROPERTIES TIMEOUT 20)
    add_test(NAME node-threaded-durable-warm-copies COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" warm-copies)
    set_tests_properties(node-threaded-durable-warm-copies PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-load-cancel COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" load-cancel)
    set_tests_properties(node-threaded-durable-load-cancel PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-open-refusals COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" open-refusals)
    set_tests_properties(node-threaded-durable-open-refusals PROPERTIES TIMEOUT 25)
    add_test(NAME node-shared-application-durable-exit COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" shared-application-durable-exit)
    set_tests_properties(node-shared-application-durable-exit PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-rpc-events COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" events)
    set_tests_properties(node-threaded-durable-rpc-events PROPERTIES TIMEOUT 40)
    add_test(NAME node-threaded-durable-rpc-output-gate COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" rpc-output-gate)
    set_tests_properties(node-threaded-durable-rpc-output-gate PROPERTIES TIMEOUT 20)
    add_test(NAME node-threaded-durable-rpc-cpu COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" rpc-cpu-events)
    set_tests_properties(node-threaded-durable-rpc-cpu PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-http-isolation COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" http-isolation)
    set_tests_properties(node-threaded-durable-http-isolation PROPERTIES TIMEOUT 45)
    add_test(NAME node-threaded-durable-http-output-gate COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" http-output-gate)
    set_tests_properties(node-threaded-durable-http-output-gate PROPERTIES TIMEOUT 20)
    add_test(NAME node-threaded-durable-http-overlap COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" http-overlap)
    set_tests_properties(node-threaded-durable-http-overlap PROPERTIES TIMEOUT 20)
    add_test(NAME node-threaded-durable-group-refusal COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" group-refusal)
    set_tests_properties(node-threaded-durable-group-refusal PROPERTIES TIMEOUT 20)
    add_test(NAME node-threaded-durable-http-memory COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" http-memory 4 64 64)
    set_tests_properties(node-threaded-durable-http-memory PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-http COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" http 4 64)
    set_tests_properties(node-threaded-durable-http PROPERTIES TIMEOUT 75)
    add_test(NAME node-threaded-durable-placement COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" placement 4 64 3000)
    set_tests_properties(node-threaded-durable-placement PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-queues COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" queues 4 64)
    add_test(NAME node-threaded-durable-fd-limit COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" queue-limit 4 64)
    set_tests_properties(node-threaded-durable-queues node-threaded-durable-fd-limit PROPERTIES TIMEOUT 30)
    add_test(NAME node-threaded-durable-memory-reservation COMMAND "${COWORKERD_TEST_NODE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/node/threaded-durable-launch.test.mjs" "$<TARGET_FILE:coworkerd>"
      "${COWORKERD_TEST_THREADED_PATH}" queue-memory 4 256)
    set_tests_properties(node-threaded-durable-memory-reservation PROPERTIES TIMEOUT 30)
    add_dependencies(check coworkerd)
  endif()
else()
  message(STATUS "Kernel tests omitted (no COWORKERD_TEST_WORKERD): node-log-redaction, node-child-memory, node-threaded-durable-launch, node-threaded-durable-rpc-events, node-threaded-durable-rpc-output-gate, node-threaded-durable-rpc-cpu, node-threaded-durable-http-isolation, node-threaded-durable-http-output-gate, node-threaded-durable-http-memory, node-threaded-durable-http-overlap, node-threaded-durable-group-refusal, node-threaded-durable-http, node-threaded-durable-placement, node-threaded-durable-queues, node-threaded-durable-fd-limit and node-threaded-durable-memory-reservation (Linux only)")
endif()
foreach(case export import migrations project-config wrangler-environment deployment-outcome version-deletion tenant-outbound status-nodes)
  add_test(NAME cli-${case} COMMAND "${COWORKERD_TEST_NODE}" --test "${CMAKE_CURRENT_SOURCE_DIR}/cli/test/${case}.test.mjs")
endforeach()
add_test(NAME node-error-contract COMMAND "${COWORKERD_TEST_NODE}" --test "${CMAKE_CURRENT_SOURCE_DIR}/node/error-contract.test.mjs")
add_test(NAME node-native-receipt-checks COMMAND "${COWORKERD_TEST_NODE}" --test
  "${CMAKE_CURRENT_SOURCE_DIR}/node/native-receipt-checks.test.mjs")
set_tests_properties(node-native-receipt-checks PROPERTIES TIMEOUT 10)
include(tests/cluster/faults/tests.cmake)
add_test(NAME cluster-ownership-chain COMMAND "${COWORKERD_TEST_NODE}" --test
  "${CMAKE_CURRENT_SOURCE_DIR}/tests/cluster/ownership-chain.test.mjs")
add_test(NAME cluster-project-selection COMMAND "${COWORKERD_TEST_NODE}" --test
  "${CMAKE_CURRENT_SOURCE_DIR}/tests/cluster/run.test.mjs")
add_test(NAME accepting-http-cpu-profile COMMAND "${COWORKERD_TEST_NODE}" --test
  "${CMAKE_CURRENT_SOURCE_DIR}/tests/cluster/main-thread-profile/accepting-perf.test.mjs")
add_test(NAME node-compact-invocation-json COMMAND coworkerd-node-contract-test compact-invocation-json)

add_executable(coworkerd-bench-http-forwarder EXCLUDE_FROM_ALL
  tests/cluster/main-thread-profile/http-forwarder.c++)
target_link_libraries(coworkerd-bench-http-forwarder PRIVATE kj-http)
target_compile_features(coworkerd-bench-http-forwarder PRIVATE cxx_std_20)

add_executable(coworkerd-bench-routing-apply EXCLUDE_FROM_ALL
  tests/cluster/main-thread-profile/routing-apply.c++)
target_include_directories(coworkerd-bench-routing-apply PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/node")
target_link_libraries(coworkerd-bench-routing-apply PRIVATE common)

set(COWORKERD_NATIVE_TEST_LOG "" CACHE FILEPATH "Output of the native KJ contract test")
set(COWORKERD_NATIVE_TEST_RECEIPT "" CACHE FILEPATH "Native test source and result receipt")
set(COWORKERD_NATIVE_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/workerd" CACHE PATH "Native source tested by the receipt")
if(COWORKERD_NATIVE_TEST_LOG AND COWORKERD_NATIVE_TEST_RECEIPT)
  find_package(Python3 COMPONENTS Interpreter REQUIRED)
  add_test(NAME native-error-contract COMMAND "${Python3_EXECUTABLE}"
    "${CMAKE_CURRENT_SOURCE_DIR}/scripts/test-native-error-contract.py"
    --native-source "${COWORKERD_NATIVE_SOURCE_DIR}" --receipt "${COWORKERD_NATIVE_TEST_RECEIPT}"
    --log "${COWORKERD_NATIVE_TEST_LOG}" --errors "${CMAKE_CURRENT_SOURCE_DIR}/docs/guide/errors.md")
else()
  message(STATUS "Native kernel test omitted (no log/receipt): native-error-contract")
endif()

# A module adds its sources to common, coworkerd-control or coworkerd-node. Its
# fragment registers its own CTest cases and adds their executables to check.
file(GLOB module_fragments CONFIGURE_DEPENDS LIST_DIRECTORIES false
  "node/data/*.cmake" "common/state/*.cmake" "apiserver/state/*.cmake" "node/catalog/*.cmake")
list(SORT module_fragments)
foreach(fragment IN LISTS module_fragments)
  include("${fragment}")
endforeach()

include(node/short-http.cmake)
