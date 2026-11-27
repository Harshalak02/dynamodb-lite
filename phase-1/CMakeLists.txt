cmake_minimum_required(VERSION 3.16)
project(dynamodb_lite_phase1 CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra)

find_package(Threads REQUIRED)

# Storage engine, carried over unchanged from Phase 0.
add_library(dlstore
  src/crc32.cpp
  src/record.cpp
  src/wal.cpp
  src/store.cpp
)
target_include_directories(dlstore PUBLIC include)

# Everything new in Phase 1: partitioning, metadata, routing.
add_library(dlcluster
  src/partition_map.cpp
  src/partition.cpp
  src/node.cpp
  src/router.cpp
  src/cluster.cpp
)
target_include_directories(dlcluster PUBLIC include)
target_link_libraries(dlcluster PUBLIC dlstore)

add_executable(dlcli src/main.cpp)
target_link_libraries(dlcli PRIVATE dlcluster Threads::Threads)

add_executable(dltest tests/test_partition.cpp)
target_link_libraries(dltest PRIVATE dlcluster Threads::Threads)

enable_testing()
add_test(NAME partition_tests COMMAND dltest)
