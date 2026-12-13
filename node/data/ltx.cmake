# Only the BSD-2-Clause block codec from lz4/lz4 v1.10.0. The library notice
# is in ltx-v0.5.2/LZ4-LICENSE. No frame, command-line or install targets.
enable_language(C)
FetchContent_Declare(coworkerd_lz4
  URL https://codeload.github.com/lz4/lz4/tar.gz/ebb370ca83af193212df4dcbadcc5d87bc0de2f0
  URL_HASH SHA256=eb1a93e934d4fd29df6e2061ba0bf447568561764d758f4a5662c0e29370ffa9
  DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
FetchContent_MakeAvailable(coworkerd_lz4)

add_library(coworkerd-ltx STATIC node/data/ltx.c++ "${coworkerd_lz4_SOURCE_DIR}/lib/lz4.c")
target_include_directories(coworkerd-ltx PRIVATE "${coworkerd_lz4_SOURCE_DIR}/lib")
target_compile_features(coworkerd-ltx PUBLIC cxx_std_23)
target_link_libraries(coworkerd-node PRIVATE coworkerd-ltx)

add_executable(coworkerd-data-ltx-test EXCLUDE_FROM_ALL node/data/ltx-test.c++)
target_link_libraries(coworkerd-data-ltx-test PRIVATE coworkerd-ltx)
add_test(NAME data-ltx COMMAND coworkerd-data-ltx-test
  "${CMAKE_CURRENT_LIST_DIR}/ltx-v0.5.2" "${CMAKE_CURRENT_BINARY_DIR}/ltx-output")
add_test(NAME data-ltx-lock COMMAND coworkerd-data-ltx-test lock)
add_dependencies(check coworkerd-data-ltx-test)
