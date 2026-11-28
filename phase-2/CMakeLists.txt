cmake_minimum_required(VERSION 3.16)
project(dynamodb_lite_phase2 CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra)

find_package(Threads REQUIRED)

# Storage engine, unchanged since Phase 0.
add_library(dlstore
  src/crc32.cpp
  src/record.cpp
  src/wal.cpp
  src/store.cpp
)
target_include_directories(dlstore PUBLIC include)

# Consensus: the Raft log, the algorithm, the network, and the replicated store.
add_library(dlraft
  src/raft_log.cpp
  src/raft.cpp
  src/network.cpp
  src/replicated_store.cpp
)
target_include_directories(dlraft PUBLIC include)
target_link_libraries(dlraft PUBLIC dlstore Threads::Threads)

add_executable(dldemo src/main.cpp)
target_link_libraries(dldemo PRIVATE dlraft)

add_executable(dltest tests/test_raft.cpp)
target_link_libraries(dltest PRIVATE dlraft)

enable_testing()
add_test(NAME raft_tests COMMAND dltest)
