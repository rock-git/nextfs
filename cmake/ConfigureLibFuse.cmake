# Invoked by ExternalProject at build time. Variables are passed with -D.
if(NOT BUILD_TYPE)
  message(FATAL_ERROR "BUILD_TYPE is required")
endif()

unset(ENV{MAKEFLAGS})
unset(ENV{MFLAGS})
unset(ENV{MAKELEVEL})
set(ENV{CC} "${C_COMPILER}")
set(args setup)
if(EXISTS "${BINARY_DIR}/meson-private/coredata.dat")
  list(APPEND args --wipe)
endif()
# Static library only: nextfs links in-tree deps as static archives. Tests and
# examples are upstream's, not ours. io-uring is optional and would add liburing
# and libnuma to every consumer of the static archive.
list(APPEND args "${BINARY_DIR}" "${SOURCE_DIR}" "--prefix=${INSTALL_DIR}"
     "--buildtype=${BUILD_TYPE}" --default-library=static
     -Dtests=false -Dexamples=false -Denable-io-uring=false)
execute_process(COMMAND "${MESON}" ${args} COMMAND_ERROR_IS_FATAL ANY)
