# libfuse has no CMake build; upstream requires meson + ninja. Vendored as a
# submodule like the other third-party libraries, then built out-of-tree here.
include(ExternalProject)

set(LIBFUSE_SOURCE_DIR "${PROJECT_SOURCE_DIR}/third_party/libfuse")
if(NOT EXISTS "${LIBFUSE_SOURCE_DIR}/meson.build")
  message(FATAL_ERROR "libfuse submodule missing; run git submodule update --init")
endif()

find_program(MESON_EXECUTABLE meson REQUIRED)
find_program(NINJA_EXECUTABLE ninja REQUIRED)

if(CMAKE_BUILD_TYPE STREQUAL "Debug")
  set(_libfuse_build_type debug)
elseif(CMAKE_BUILD_TYPE STREQUAL "RelWithDebInfo")
  set(_libfuse_build_type debugoptimized)
elseif(CMAKE_BUILD_TYPE STREQUAL "Release")
  set(_libfuse_build_type release)
elseif(CMAKE_BUILD_TYPE STREQUAL "MinSizeRel")
  set(_libfuse_build_type minsize)
else()
  set(_libfuse_build_type plain)
endif()

# Meson --wipe deletes the whole build dir. Keep ExternalProject stamps and
# staged headers beside it, not inside it.
set(LIBFUSE_ROOT "${CMAKE_CURRENT_BINARY_DIR}/third_party/libfuse")
set(LIBFUSE_BINARY_DIR "${LIBFUSE_ROOT}/build")
set(LIBFUSE_INSTALL_DIR "${LIBFUSE_ROOT}/install")
set(LIBFUSE_STATIC_LIB "${LIBFUSE_BINARY_DIR}/lib/libfuse3.a")
# Installed layout is <includedir>/fuse3/*.h; stage that so #include <fuse3/fuse.h> works.
set(LIBFUSE_HEADER_DIR "${LIBFUSE_ROOT}/include")
set(_libfuse_public_headers fuse.h fuse_common.h fuse_lowlevel.h fuse_opt.h cuse_lowlevel.h fuse_log.h)

file(MAKE_DIRECTORY "${LIBFUSE_HEADER_DIR}/fuse3")
foreach(_h ${_libfuse_public_headers})
  file(CREATE_LINK "${LIBFUSE_SOURCE_DIR}/include/${_h}" "${LIBFUSE_HEADER_DIR}/fuse3/${_h}" SYMBOLIC)
endforeach()

ExternalProject_Add(libfuse_project
  PREFIX "${LIBFUSE_ROOT}/ep"
  SOURCE_DIR "${LIBFUSE_SOURCE_DIR}"
  BINARY_DIR "${LIBFUSE_BINARY_DIR}"
  INSTALL_DIR "${LIBFUSE_INSTALL_DIR}"
  DOWNLOAD_COMMAND ""
  UPDATE_COMMAND ""
  CONFIGURE_COMMAND
    "${CMAKE_COMMAND}" "-DMESON=${MESON_EXECUTABLE}" "-DC_COMPILER=${CMAKE_C_COMPILER}"
    "-DBINARY_DIR=${LIBFUSE_BINARY_DIR}" "-DSOURCE_DIR=${LIBFUSE_SOURCE_DIR}"
    "-DINSTALL_DIR=${LIBFUSE_INSTALL_DIR}" "-DBUILD_TYPE=${_libfuse_build_type}"
    -P "${CMAKE_CURRENT_LIST_DIR}/ConfigureLibFuse.cmake"
  BUILD_COMMAND
    "${CMAKE_COMMAND}" -E env --unset=MAKEFLAGS --unset=MFLAGS --unset=MAKELEVEL
    "${NINJA_EXECUTABLE}" -C "${LIBFUSE_BINARY_DIR}"
  BUILD_BYPRODUCTS "${LIBFUSE_STATIC_LIB}" "${LIBFUSE_BINARY_DIR}/libfuse_config.h"
  INSTALL_COMMAND ""
  # Nested ninja decides whether libfuse sources changed; ExternalProject cannot see them.
  BUILD_ALWAYS ON)
ExternalProject_Add_StepDependencies(libfuse_project configure "${CMAKE_CURRENT_LIST_DIR}/ConfigureLibFuse.cmake")

# fuse_common.h includes "libfuse_config.h"; meson writes that into the build dir.
add_custom_command(
  OUTPUT "${LIBFUSE_HEADER_DIR}/fuse3/libfuse_config.h"
  COMMAND "${CMAKE_COMMAND}" -E copy_if_different
          "${LIBFUSE_BINARY_DIR}/libfuse_config.h"
          "${LIBFUSE_HEADER_DIR}/fuse3/libfuse_config.h"
  DEPENDS libfuse_project "${LIBFUSE_BINARY_DIR}/libfuse_config.h"
  VERBATIM)
add_custom_target(libfuse_headers ALL DEPENDS "${LIBFUSE_HEADER_DIR}/fuse3/libfuse_config.h")

add_library(libfuse INTERFACE)
add_dependencies(libfuse libfuse_project libfuse_headers)
target_include_directories(libfuse INTERFACE
  "$<BUILD_INTERFACE:${LIBFUSE_HEADER_DIR}>"
  "$<BUILD_INTERFACE:${LIBFUSE_SOURCE_DIR}/include>"
  "$<BUILD_INTERFACE:${LIBFUSE_BINARY_DIR}>")
target_link_libraries(libfuse INTERFACE "${LIBFUSE_STATIC_LIB}" Threads::Threads ${CMAKE_DL_LIBS})

unset(_libfuse_build_type)
unset(_libfuse_public_headers)
unset(_h)
