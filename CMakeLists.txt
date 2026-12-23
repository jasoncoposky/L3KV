cmake_minimum_required(VERSION 3.20)
project(L3KV VERSION 1.0 LANGUAGES CXX C)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Choose the type of build." FORCE)
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

option(L3KV_ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(L3KV_ENABLE_TSAN "Enable ThreadSanitizer" OFF)

# Dependencies
find_package(Threads REQUIRED)
enable_testing()

set(LITE3CPP_DISABLE_OBSERVABILITY ON CACHE BOOL "" FORCE)
if(LITE3CPP_DISABLE_OBSERVABILITY)
    add_compile_definitions(LITE3CPP_DISABLE_OBSERVABILITY)
endif()
add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/../lib/lite3-cpp ${CMAKE_CURRENT_BINARY_DIR}/lite3-cpp)
if(LITE3CPP_DISABLE_OBSERVABILITY AND TARGET lite3-cpp)
    target_compile_definitions(lite3-cpp PUBLIC LITE3CPP_DISABLE_OBSERVABILITY)
endif()


add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/../lib/liblite3client ${CMAKE_CURRENT_BINARY_DIR}/liblite3client)

include(FetchContent)
FetchContent_Declare(
  zstd
  GIT_REPOSITORY https://github.com/facebook/zstd.git
  GIT_TAG        v1.5.5
  SOURCE_SUBDIR  build/cmake
)
set(ZSTD_BUILD_PROGRAMS OFF CACHE BOOL "" FORCE)
set(ZSTD_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(ZSTD_BUILD_SHARED OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(zstd)
include_directories(${zstd_SOURCE_DIR}/lib)

FetchContent_Declare(
  xxhash
  GIT_REPOSITORY https://github.com/Cyan4973/xxHash.git
  GIT_TAG        v0.8.2
  SOURCE_SUBDIR  cmake_unofficial
)
set(XXHASH_BUILD_ALIASES ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(xxhash)
include_directories(${xxhash_SOURCE_DIR})
FetchContent_Declare(
  concurrentqueue
  GIT_REPOSITORY https://github.com/cameron314/concurrentqueue.git
  GIT_TAG        master
)
FetchContent_MakeAvailable(concurrentqueue)
include_directories(${concurrentqueue_SOURCE_DIR})

# ZeroMQ & cppzmq
find_package(PkgConfig REQUIRED)
pkg_check_modules(ZMQ REQUIRED libzmq)
if(ZMQ_FOUND AND NOT TARGET libzmq)
    add_library(libzmq INTERFACE)
    target_include_directories(libzmq INTERFACE ${ZMQ_INCLUDE_DIRS})
    target_link_libraries(libzmq INTERFACE ${ZMQ_LIBRARIES})
endif()

# Force FetchContent for cppzmq to avoid system target issues
include(FetchContent)
FetchContent_Declare(
  cppzmq
  GIT_REPOSITORY https://github.com/zeromq/cppzmq.git
  GIT_TAG        v4.10.0
)
set(CPPZMQ_BUILD_TESTS OFF CACHE BOOL "" FORCE)
FetchContent_GetProperties(cppzmq)
if(NOT cppzmq_POPULATED)
    FetchContent_Populate(cppzmq)
    if(NOT TARGET cppzmq)
        add_library(cppzmq INTERFACE)
        target_include_directories(cppzmq INTERFACE ${cppzmq_SOURCE_DIR}/include)
        target_link_libraries(cppzmq INTERFACE libzmq)
    endif()
endif()

include_directories(${CMAKE_CURRENT_SOURCE_DIR}/src)

add_library(l3kv_engine STATIC
    src/engine/cdc_bus.cpp
    src/engine/clock.cpp
    src/engine/mesh.cpp
    src/engine/store.cpp
    src/observability/simple_metrics.cpp
)
add_library(morphekv_engine ALIAS l3kv_engine)
add_library(morphekv::engine ALIAS l3kv_engine)

target_include_directories(l3kv_engine PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/../lib/lite3-cpp/include
    ${concurrentqueue_SOURCE_DIR}
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/boost_1_89_0"
    ${zstd_SOURCE_DIR}/lib
    ${xxhash_SOURCE_DIR}
)
target_link_libraries(l3kv_engine PUBLIC
    lite3-cpp
    libzstd_static
    xxhash
    libzmq
    cppzmq
)
if(NOT MSVC)
    target_compile_options(l3kv_engine PUBLIC $<$<CONFIG:Release,RelWithDebInfo>:-O3>)
    target_compile_options(l3kv_engine PRIVATE -Wall -Wextra)
    if(L3KV_ENABLE_SANITIZERS)
        target_compile_options(l3kv_engine PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
        target_link_options(l3kv_engine PUBLIC -fsanitize=address,undefined)
    elseif(L3KV_ENABLE_TSAN)
        target_compile_options(l3kv_engine PUBLIC -fsanitize=thread -fno-omit-frame-pointer)
        target_link_options(l3kv_engine PUBLIC -fsanitize=thread)
    endif()
endif()

add_executable(l3svc
    src/main.cpp
    src/zmq/zmq_server.cpp
)

target_include_directories(l3svc PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/../lib/lite3-cpp/include
    ${CMAKE_CURRENT_SOURCE_DIR}/../lib/liblite3client/external
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/boost_1_89_0"
)

target_link_libraries(l3svc PRIVATE
    Threads::Threads
    $<$<BOOL:${WIN32}>:ws2_32>
    $<$<BOOL:${WIN32}>:bcrypt>
    $<$<BOOL:${WIN32}>:iphlpapi>
    lite3-cpp
    libzstd_static
    xxhash
    l3kv_engine
    libzmq
    cppzmq
)




if(MSVC)
    add_definitions(-D_WIN32_WINNT=0x0A00 -DNOMINMAX -DBOOST_ASIO_HAS_IOCP)
    target_compile_options(l3svc PRIVATE /bigobj)
endif()

if(NOT MSVC)
    target_compile_options(l3svc PRIVATE -O3 -march=native)
    # add_definitions(-DBOOST_ASIO_HAS_IO_URING -DBOOST_ASIO_DISABLE_EPOLL)
endif()

add_executable(test_clock src/tests_cpp/test_clock.cpp src/engine/clock.cpp)
target_include_directories(test_clock PRIVATE src)
target_link_libraries(test_clock PRIVATE Threads::Threads)
add_test(NAME test_clock COMMAND test_clock)

add_executable(test_wal src/tests_cpp/test_wal.cpp)
target_include_directories(test_wal PRIVATE src)
target_link_libraries(test_wal PRIVATE Threads::Threads l3kv_engine)
add_test(NAME test_wal COMMAND test_wal)

add_executable(test_store src/tests_cpp/test_store.cpp)
target_include_directories(test_store PRIVATE src)
target_link_libraries(test_store PRIVATE Threads::Threads l3kv_engine)
add_test(NAME test_store COMMAND test_store)

add_executable(test_cas_ttl src/tests_cpp/test_cas_ttl.cpp)
target_include_directories(test_cas_ttl PRIVATE src)
target_link_libraries(test_cas_ttl PRIVATE Threads::Threads l3kv_engine)
add_test(NAME test_cas_ttl COMMAND test_cas_ttl)
if(MSVC)
    add_definitions(-D_WIN32_WINNT=0x0A00 -DNOMINMAX)
endif()

add_executable(test_clock_simple src/tests_cpp/test_clock_simple.cpp src/engine/clock.cpp)
target_include_directories(test_clock_simple PRIVATE src)
target_link_libraries(test_clock_simple PRIVATE Threads::Threads)
add_test(NAME test_clock_simple COMMAND test_clock_simple)

add_executable(test_phase2 src/tests_cpp/test_phase2.cpp)
target_include_directories(test_phase2 PRIVATE
    src
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/boost_1_89_0"
)
target_link_libraries(test_phase2 PRIVATE
    Threads::Threads
    $<$<BOOL:${WIN32}>:ws2_32>
    lite3-cpp
    l3kv_engine
)
add_test(NAME test_phase2 COMMAND test_phase2)

add_executable(test_merkle src/tests_cpp/test_merkle.cpp)
target_include_directories(test_merkle PRIVATE src ${xxhash_SOURCE_DIR})
target_link_libraries(test_merkle PRIVATE Threads::Threads xxhash)
add_test(NAME test_merkle COMMAND test_merkle)

add_executable(check_curve src/tests_cpp/check_curve.cpp)
target_link_libraries(check_curve PRIVATE libzmq)

add_executable(test_credentials src/tests_cpp/test_credentials.cpp)
target_include_directories(test_credentials PRIVATE src)
target_link_libraries(test_credentials PRIVATE Threads::Threads)
add_test(NAME test_credentials COMMAND test_credentials)

add_executable(test_cdc_bus src/tests_cpp/test_cdc_bus.cpp)
target_include_directories(test_cdc_bus PRIVATE src)
target_link_libraries(test_cdc_bus PRIVATE l3kv_engine Threads::Threads)
add_test(NAME test_cdc_bus COMMAND test_cdc_bus)

add_executable(test_mesh_stress src/tests_cpp/test_mesh_stress.cpp)
target_include_directories(test_mesh_stress PRIVATE
    src
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/boost_1_89_0"
)
target_link_libraries(test_mesh_stress PRIVATE
    Threads::Threads
    $<$<BOOL:${WIN32}>:ws2_32>
    lite3-cpp
    l3kv_engine
)
add_test(NAME test_mesh_stress COMMAND test_mesh_stress)

add_executable(test_sync_simulation src/tests_cpp/test_sync_simulation.cpp)
target_include_directories(test_sync_simulation PRIVATE
    src
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/boost_1_89_0"
)
target_link_libraries(test_sync_simulation PRIVATE
    Threads::Threads
    $<$<BOOL:${WIN32}>:ws2_32>
    lite3-cpp
    l3kv_engine
)
add_test(NAME test_sync_simulation COMMAND test_sync_simulation)

add_executable(test_sync_latency src/tests_cpp/test_sync_latency.cpp)
target_include_directories(test_sync_latency PRIVATE
    src
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/boost_1_89_0"
)
target_link_libraries(test_sync_latency PRIVATE
    Threads::Threads
    $<$<BOOL:${WIN32}>:ws2_32>
    lite3-cpp
    l3kv_engine
)
add_test(NAME test_sync_latency COMMAND test_sync_latency)

set_tests_properties(
    test_phase2
    test_mesh_stress
    test_sync_simulation
    test_sync_latency
    PROPERTIES RESOURCE_LOCK l3kv_net_ports
)

add_executable(bench_twitter src/tests_cpp/bench_twitter.cpp)
target_include_directories(bench_twitter PRIVATE
    src
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/liblite3client/include"
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/liblite3client/external"
)
target_link_libraries(bench_twitter PRIVATE
    lite3client
)

add_executable(bench_ycsb src/tests_cpp/bench_ycsb.cpp)
target_include_directories(bench_ycsb PRIVATE
    src
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/liblite3client/include"
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/liblite3client/external"
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/lite3-cpp/include"
    "${CMAKE_CURRENT_SOURCE_DIR}/../lib/boost_1_89_0"
)
target_link_libraries(bench_ycsb PRIVATE
    lite3client
    lite3-cpp
)

add_executable(engine_bench src/tests_cpp/engine_bench.cpp)
target_include_directories(engine_bench PRIVATE src)
target_link_libraries(engine_bench PRIVATE Threads::Threads l3kv_engine)

add_executable(bench_engine_threaded src/tests_cpp/bench_engine_threaded.cpp)
target_include_directories(bench_engine_threaded PRIVATE src)
target_link_libraries(bench_engine_threaded PRIVATE Threads::Threads l3kv_engine)

add_executable(bench_lite3_paths src/tests_cpp/bench_lite3_paths.cpp)
target_include_directories(bench_lite3_paths PRIVATE src)
target_link_libraries(bench_lite3_paths PRIVATE Threads::Threads l3kv_engine)

if(MSVC)
    add_definitions(-D_WIN32_WINNT=0x0A00 -DNOMINMAX)
endif()

add_executable(hello src/tests_cpp/hello.cpp)