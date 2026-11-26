cmake_minimum_required(VERSION 3.16)
project(dynamo_lite CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra)

# Core library. Everything in later phases links against this.
add_library(dlcore
  src/crc32.cpp
  src/record.cpp
  src/wal.cpp
  src/store.cpp
)
target_include_directories(dlcore PUBLIC include)

# Interactive CLI
add_executable(dlcli src/main.cpp)
target_link_libraries(dlcli PRIVATE dlcore)

# Test suite
add_executable(dltest tests/test_store.cpp)
target_link_libraries(dltest PRIVATE dlcore)
find_package(Threads REQUIRED)
target_link_libraries(dltest PRIVATE Threads::Threads)

# Crash / durability test (forks and SIGKILLs itself)
add_executable(dlcrash tests/crash_test.cpp)
target_link_libraries(dlcrash PRIVATE dlcore)

enable_testing()
add_test(NAME store_tests COMMAND dltest)
add_test(NAME crash_test COMMAND dlcrash 300)
