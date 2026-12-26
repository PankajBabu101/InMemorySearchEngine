cmake_minimum_required(VERSION 3.16)
project(InMemorySearchEngine LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ENABLE_TSAN "Build with ThreadSanitizer (-fsanitize=thread -g)" OFF)

add_library(search_compile_options INTERFACE)
target_include_directories(search_compile_options INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_options(search_compile_options INTERFACE
    -Wall
    -Wextra
    -Wpedantic
    -pthread
)
target_link_options(search_compile_options INTERFACE -pthread)

if(ENABLE_TSAN)
    target_compile_options(search_compile_options INTERFACE
        -fsanitize=thread
        -g
        -O1
        -fno-omit-frame-pointer
    )
    target_link_options(search_compile_options INTERFACE
        -fsanitize=thread
        -g
    )
endif()

enable_testing()

add_executable(search_server src/server.cpp)
target_link_libraries(search_server PRIVATE search_compile_options)

add_executable(benchmark src/benchmark.cpp)
target_link_libraries(benchmark PRIVATE search_compile_options)

add_executable(tcp_benchmark src/tcp_benchmark.cpp)
target_link_libraries(tcp_benchmark PRIVATE search_compile_options)

add_executable(test_unit tests/test_unit.cpp)
target_link_libraries(test_unit PRIVATE search_compile_options)
add_test(NAME milestone_1_unit COMMAND test_unit)

add_executable(test_lru tests/test_lru.cpp)
target_link_libraries(test_lru PRIVATE search_compile_options)
add_test(NAME milestone_2_lru COMMAND test_lru)

add_executable(test_milestone_2 tests/test_milestone_2.cpp)
target_link_libraries(test_milestone_2 PRIVATE search_compile_options)
add_test(NAME milestone_2_unit COMMAND test_milestone_2)

add_executable(test_milestone_3 tests/test_milestone_3.cpp)
target_link_libraries(test_milestone_3 PRIVATE search_compile_options)
add_test(NAME milestone_3_unit COMMAND test_milestone_3)

add_executable(test_milestone_4 tests/test_milestone_4.cpp)
target_link_libraries(test_milestone_4 PRIVATE search_compile_options)
add_test(NAME milestone_4_unit COMMAND test_milestone_4)
