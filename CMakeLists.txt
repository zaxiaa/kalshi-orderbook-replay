cmake_minimum_required(VERSION 3.20)
project(kalshi_orderbook_replay VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(ZLIB REQUIRED)
find_package(Threads REQUIRED)

option(REPLAY_ENABLE_ASAN "Enable ASan + UBSan" OFF)
option(REPLAY_ENABLE_TSAN "Enable ThreadSanitizer" OFF)

add_library(replay_warnings INTERFACE)
if(MSVC)
    target_compile_options(replay_warnings INTERFACE /W4 /WX)
else()
    target_compile_options(replay_warnings INTERFACE -Wall -Wextra -Wpedantic -Werror)
    if(REPLAY_ENABLE_ASAN)
        target_compile_options(replay_warnings INTERFACE -g -O1 -fno-omit-frame-pointer -fsanitize=address,undefined)
        target_link_options(replay_warnings INTERFACE -fsanitize=address,undefined)
    elseif(REPLAY_ENABLE_TSAN)
        target_compile_options(replay_warnings INTERFACE -g -O2 -fno-omit-frame-pointer -fsanitize=thread)
        target_link_options(replay_warnings INTERFACE -fsanitize=thread)
    endif()
endif()

add_library(replay_core INTERFACE)
target_include_directories(replay_core INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(replay_core INTERFACE replay_warnings ZLIB::ZLIB Threads::Threads)

add_executable(kalshi_replay src/main.cpp)
target_link_libraries(kalshi_replay PRIVATE replay_core)

add_executable(kalshi_bench src/bench.cpp)
target_link_libraries(kalshi_bench PRIVATE replay_core)

enable_testing()
add_executable(replay_tests tests/test_order_book.cpp)
target_link_libraries(replay_tests PRIVATE replay_core)
add_test(NAME replay_tests COMMAND replay_tests)
