cmake_minimum_required(VERSION 3.16)
project(dynamodb_lite_phase4 CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra)

find_package(Threads REQUIRED)

# Storage engine — unchanged since Phase 0.
add_library(dlstore
  src/crc32.cpp
  src/record.cpp
  src/wal.cpp
  src/store.cpp
)
target_include_directories(dlstore PUBLIC include)

# Consensus — Phase 2's Raft, now with snapshotting and log compaction.
add_library(dlraft
  src/raft_log.cpp
  src/snapshot.cpp
  src/raft.cpp
  src/network.cpp
  src/replicated_store.cpp
)
target_include_directories(dlraft PUBLIC include)
target_link_libraries(dlraft PUBLIC dlstore Threads::Threads)

# Phase 3 + 4 — per-partition Raft groups, the replicated cluster, and
# splitting under replication (the split coordinator lives in replicated_cluster).
add_library(dlcluster
  src/group_network.cpp
  src/replica_node.cpp
  src/replicated_cluster.cpp
)
target_include_directories(dlcluster PUBLIC include)
target_link_libraries(dlcluster PUBLIC dlraft)

add_executable(dldemo src/main.cpp)
target_link_libraries(dldemo PRIVATE dlcluster)

# Tests
add_executable(dltest_snapshot tests/test_snapshot.cpp)
target_link_libraries(dltest_snapshot PRIVATE dlraft)

add_executable(dltest_raft tests/test_raft.cpp)
target_link_libraries(dltest_raft PRIVATE dlraft)

add_executable(dltest_cluster tests/test_cluster.cpp)
target_link_libraries(dltest_cluster PRIVATE dlcluster)

add_executable(dltest_split tests/test_split.cpp)
target_link_libraries(dltest_split PRIVATE dlcluster)

enable_testing()
add_test(NAME snapshot_tests COMMAND dltest_snapshot)
add_test(NAME raft_tests     COMMAND dltest_raft)
add_test(NAME cluster_tests  COMMAND dltest_cluster)
add_test(NAME split_tests    COMMAND dltest_split)
