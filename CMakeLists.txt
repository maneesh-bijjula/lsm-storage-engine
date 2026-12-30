cmake_minimum_required(VERSION 3.16)
project(lsm_storage_engine VERSION 3.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(LSM_ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(LSM_ENABLE_TSAN "Enable ThreadSanitizer" OFF)

find_package(Threads REQUIRED)

add_library(lsm_core STATIC
    src/wal.cpp
    src/sstable.cpp
    src/db.cpp
)

target_include_directories(lsm_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(lsm_core PUBLIC Threads::Threads)

target_compile_options(lsm_core PUBLIC
    -Wall
    -Wextra
    -Wpedantic
    -Wshadow
)

if(LSM_ENABLE_SANITIZERS AND LSM_ENABLE_TSAN)
    message(FATAL_ERROR "Cannot enable ASan/UBSan and TSan at the same time.")
endif()

if(LSM_ENABLE_SANITIZERS)
    target_compile_options(lsm_core PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
    target_link_options(lsm_core PUBLIC -fsanitize=address,undefined)
elseif(LSM_ENABLE_TSAN)
    target_compile_options(lsm_core PUBLIC -fsanitize=thread -fno-omit-frame-pointer)
    target_link_options(lsm_core PUBLIC -fsanitize=thread)
endif()

add_executable(lsm_cli src/main.cpp)
target_link_libraries(lsm_cli PRIVATE lsm_core)

add_executable(lsm_bench bench/lsm_bench.cpp)
target_link_libraries(lsm_bench PRIVATE lsm_core)

enable_testing()
add_executable(lsm_tests tests/lsm_tests.cpp)
target_link_libraries(lsm_tests PRIVATE lsm_core)
add_test(NAME lsm_tests COMMAND lsm_tests)

add_executable(lsm_crash_test tests/crash_test.cpp)
target_link_libraries(lsm_crash_test PRIVATE lsm_core)
add_test(NAME lsm_crash_test COMMAND lsm_crash_test)

add_executable(lsm_model_check_test tests/model_check_test.cpp)
target_link_libraries(lsm_model_check_test PRIVATE lsm_core)
add_test(NAME lsm_model_check_test COMMAND lsm_model_check_test)
