# Header-only library
set(VCPKG_BUILD_TYPE release)

vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO deretame/exec-conduit
    REF "v${VERSION}"
    SHA512 629b0186f99b32e293c8737bebc1a4459270941b8c0887312ae696edfc72563f22d5ae888cca028402bbd0ec748c5183dfb6c8b0140a48bc7647d23efdbdc9cd
    HEAD_REF main
)

if("stdexec" IN_LIST FEATURES AND "std-execution" IN_LIST FEATURES)
    message(FATAL_ERROR "Features 'stdexec' and 'std-execution' are mutually exclusive.")
endif()
if(NOT "stdexec" IN_LIST FEATURES AND NOT "std-execution" IN_LIST FEATURES)
    message(FATAL_ERROR "Enable either 'stdexec' or 'std-execution' feature.")
endif()

vcpkg_check_features(OUT_FEATURE_OPTIONS FEATURE_OPTIONS
    FEATURES
        "std-execution"   EXEC_CONDUIT_USE_STD_EXECUTION
        "bridge"          EXEC_CONDUIT_ENABLE_BRIDGE
        "concurrentqueue" EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE
)

vcpkg_cmake_configure(
    SOURCE_PATH "${SOURCE_PATH}"
    OPTIONS
        ${FEATURE_OPTIONS}
        -DEXEC_CONDUIT_BUILD_TESTS=OFF
)

vcpkg_cmake_install()
vcpkg_cmake_config_fixup(CONFIG_PATH "lib/cmake/exec-conduit")

file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug" "${CURRENT_PACKAGES_DIR}/lib")

vcpkg_install_copyright(FILE_LIST "${SOURCE_PATH}/LICENSE")
