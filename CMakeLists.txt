cmake_minimum_required(VERSION 3.25)
project(exec-conduit VERSION 0.2.1 LANGUAGES CXX)

include(CMakePackageConfigHelpers)
include(GNUInstallDirs)

option(EXEC_CONDUIT_USE_STD_EXECUTION
    "Use C++26 <execution> + <stop_token> instead of NVIDIA stdexec" OFF)
option(EXEC_CONDUIT_ENABLE_BRIDGE
    "Enable callback bridge headers (requires boost-smart-ptr)" ON)
option(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE
    "Enable mpsc::lockfree_unbounded backed by moodycamel::ConcurrentQueue" OFF)
option(EXEC_CONDUIT_BUILD_TESTS
    "Build exec-conduit unit tests" ${PROJECT_IS_TOP_LEVEL})
option(EXEC_CONDUIT_BUILD_EXAMPLES
    "Build exec-conduit examples" OFF)

if(NOT EXEC_CONDUIT_USE_STD_EXECUTION)
    find_package(stdexec CONFIG REQUIRED)
endif()

if(EXEC_CONDUIT_ENABLE_BRIDGE)
    find_package(boost_smart_ptr CONFIG REQUIRED)
endif()

if(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE)
    find_package(unofficial-concurrentqueue CONFIG REQUIRED)
endif()

set(EXEC_CONDUIT_USE_STD_EXECUTION_VALUE 0)
if(EXEC_CONDUIT_USE_STD_EXECUTION)
    set(EXEC_CONDUIT_USE_STD_EXECUTION_VALUE 1)
endif()

set(EXEC_CONDUIT_ENABLE_BRIDGE_VALUE 0)
if(EXEC_CONDUIT_ENABLE_BRIDGE)
    set(EXEC_CONDUIT_ENABLE_BRIDGE_VALUE 1)
endif()

set(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE_VALUE 0)
if(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE)
    set(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE_VALUE 1)
endif()

configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/config.hpp.in"
    "${CMAKE_CURRENT_BINARY_DIR}/include/exec_conduit/config.hpp"
    @ONLY
)

add_library(exec_conduit INTERFACE)
add_library(exec_conduit::exec_conduit ALIAS exec_conduit)

target_include_directories(exec_conduit
    INTERFACE
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

if(EXEC_CONDUIT_USE_STD_EXECUTION)
    target_compile_features(exec_conduit INTERFACE cxx_std_26)
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_USE_STD_EXECUTION=1)
else()
    target_compile_features(exec_conduit INTERFACE cxx_std_23)
    target_link_libraries(exec_conduit INTERFACE STDEXEC::stdexec)
endif()

if(EXEC_CONDUIT_ENABLE_BRIDGE)
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_ENABLE_BRIDGE=1)
    target_link_libraries(exec_conduit INTERFACE Boost::smart_ptr)
else()
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_ENABLE_BRIDGE=0)
endif()

if(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE)
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE=1)
    target_link_libraries(exec_conduit INTERFACE unofficial::concurrentqueue::concurrentqueue)
else()
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE=0)
endif()

if(WIN32)
    target_compile_definitions(exec_conduit INTERFACE NOMINMAX WIN32_LEAN_AND_MEAN)
endif()

install(TARGETS exec_conduit
    EXPORT exec-conduit-targets
)

install(DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/include/"
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
)

install(FILES "${CMAKE_CURRENT_BINARY_DIR}/include/exec_conduit/config.hpp"
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/exec_conduit"
)

install(EXPORT exec-conduit-targets
    FILE exec-conduit-targets.cmake
    NAMESPACE exec_conduit::
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/exec-conduit"
)

configure_package_config_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/exec-conduit-config.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/exec-conduit-config.cmake"
    INSTALL_DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/exec-conduit"
)

write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/exec-conduit-config-version.cmake"
    VERSION "${PROJECT_VERSION}"
    COMPATIBILITY SameMinorVersion
)

install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/exec-conduit-config.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/exec-conduit-config-version.cmake"
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/exec-conduit"
)

if(EXEC_CONDUIT_BUILD_TESTS)
    enable_testing()
    find_package(Catch2 3 CONFIG REQUIRED)

    set(EXEC_CONDUIT_TEST_SOURCES
        tests/test_channels.cpp
        tests/test_streams.cpp
    )
    if(EXEC_CONDUIT_ENABLE_BRIDGE)
        list(APPEND EXEC_CONDUIT_TEST_SOURCES tests/test_bridge.cpp)
    endif()
    if(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE)
        list(APPEND EXEC_CONDUIT_TEST_SOURCES tests/test_lockfree.cpp)
    endif()

    add_executable(exec_conduit_tests ${EXEC_CONDUIT_TEST_SOURCES})
    target_link_libraries(exec_conduit_tests PRIVATE
        exec_conduit::exec_conduit
        Catch2::Catch2WithMain
    )
    if(MSVC AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_compile_options(exec_conduit_tests PRIVATE /utf-8 /Zc:preprocessor)
    endif()
    add_test(NAME exec_conduit_tests COMMAND exec_conduit_tests)
endif()

if(EXEC_CONDUIT_BUILD_EXAMPLES)
    add_executable(exec_conduit_quickstart examples/quickstart.cpp)
    target_link_libraries(exec_conduit_quickstart PRIVATE exec_conduit::exec_conduit)
    if(MSVC AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_compile_options(exec_conduit_quickstart PRIVATE /utf-8 /Zc:preprocessor)
    endif()
endif()
