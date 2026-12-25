cmake_minimum_required(VERSION 3.25)
project(exec-conduit VERSION 0.2.3 LANGUAGES CXX)

include(CMakePackageConfigHelpers)
include(GNUInstallDirs)

option(EXEC_CONDUIT_USE_STD_EXECUTION
    "Use C++26 <execution> + <stop_token> instead of NVIDIA stdexec" OFF)
option(EXEC_CONDUIT_ENABLE_BRIDGE
    "Enable callback bridge headers (requires boost-smart-ptr)" ON)
option(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE
    "Enable mpsc::lockfree_unbounded backed by moodycamel::ConcurrentQueue" OFF)
option(EXEC_CONDUIT_INSTALL
    "Generate install rules for exec-conduit" ${PROJECT_IS_TOP_LEVEL})
option(EXEC_CONDUIT_INSTALL_CPS
    "Install CPS package metadata (requires CMake >= 4.3)" OFF)
option(EXEC_CONDUIT_BUILD_TESTS
    "Build exec-conduit unit tests" ${PROJECT_IS_TOP_LEVEL})
option(EXEC_CONDUIT_BUILD_EXAMPLES
    "Build exec-conduit examples" OFF)

if(NOT EXEC_CONDUIT_USE_STD_EXECUTION)
    find_package(stdexec CONFIG REQUIRED)
endif()

set(EXEC_CONDUIT_BOOST_PACKAGE "")
set(EXEC_CONDUIT_BOOST_TARGET "")
if(EXEC_CONDUIT_ENABLE_BRIDGE)
    find_package(boost_smart_ptr CONFIG QUIET)
    if(boost_smart_ptr_FOUND AND TARGET Boost::smart_ptr)
        set(EXEC_CONDUIT_BOOST_PACKAGE "boost_smart_ptr")
        set(EXEC_CONDUIT_BOOST_TARGET Boost::smart_ptr)
    else()
        find_package(Boost REQUIRED)
        set(EXEC_CONDUIT_BOOST_PACKAGE "Boost")
        if(TARGET Boost::headers)
            set(EXEC_CONDUIT_BOOST_TARGET Boost::headers)
        else()
            set(EXEC_CONDUIT_BOOST_TARGET Boost::boost)
        endif()
    endif()
endif()

set(EXEC_CONDUIT_CONCURRENTQUEUE_PACKAGE "")
set(EXEC_CONDUIT_CONCURRENTQUEUE_TARGET "")
if(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE)
    find_package(unofficial-concurrentqueue CONFIG QUIET)
    if(unofficial-concurrentqueue_FOUND AND TARGET unofficial::concurrentqueue::concurrentqueue)
        set(EXEC_CONDUIT_CONCURRENTQUEUE_PACKAGE "unofficial-concurrentqueue")
        set(EXEC_CONDUIT_CONCURRENTQUEUE_TARGET unofficial::concurrentqueue::concurrentqueue)
    else()
        find_package(concurrentqueue REQUIRED)
        set(EXEC_CONDUIT_CONCURRENTQUEUE_PACKAGE "concurrentqueue")
        set(EXEC_CONDUIT_CONCURRENTQUEUE_TARGET concurrentqueue::concurrentqueue)
    endif()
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
    target_compile_features(exec_conduit INTERFACE cxx_std_20)
    if(TARGET STDEXEC::stdexec)
        target_link_libraries(exec_conduit INTERFACE STDEXEC::stdexec)
    else()
        target_link_libraries(exec_conduit INTERFACE stdexec::stdexec)
    endif()
endif()

if(EXEC_CONDUIT_ENABLE_BRIDGE)
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_ENABLE_BRIDGE=1)
    target_link_libraries(exec_conduit INTERFACE ${EXEC_CONDUIT_BOOST_TARGET})
else()
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_ENABLE_BRIDGE=0)
endif()

if(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE)
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE=1)
    target_link_libraries(exec_conduit INTERFACE ${EXEC_CONDUIT_CONCURRENTQUEUE_TARGET})
else()
    target_compile_definitions(exec_conduit INTERFACE EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE=0)
endif()

if(EXEC_CONDUIT_INSTALL)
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

    if(EXEC_CONDUIT_INSTALL_CPS)
        if(CMAKE_VERSION VERSION_LESS 4.3)
            message(FATAL_ERROR
                "EXEC_CONDUIT_INSTALL_CPS requires CMake 4.3 or newer (found ${CMAKE_VERSION}).")
        endif()
        install(PACKAGE_INFO exec-conduit
            EXPORT exec-conduit-targets
            VERSION "${PROJECT_VERSION}"
            VERSION_SCHEMA simple
            COMPAT_VERSION "0.2.0"
            LICENSE "MIT"
            DESCRIPTION "Tokio-inspired sender/receiver-native async channels, composable streams, and callback bridges for stdexec and C++26 std::execution"
            HOMEPAGE_URL "https://github.com/deretame/exec-conduit"
            DEFAULT_TARGETS exec_conduit
        )
    endif()
endif()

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
