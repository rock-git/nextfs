# Raft consensus, imported from easyraft (see README.md). Depends only on the standard library and POSIX.
# The RPC transport lives in rpc/ and is built as nextfs-raft-rpc after nextfs-rpc exists.
find_package(Threads REQUIRED)
add_library(nextfs-raft STATIC Engine.cc File.cc LogWriter.cc Node.cc)
target_link_libraries(nextfs-raft PUBLIC Threads::Threads)
target_include_directories(nextfs-raft PUBLIC ${PROJECT_SOURCE_DIR}/src)
target_compile_features(nextfs-raft PUBLIC cxx_std_20)
target_compile_options(nextfs-raft PRIVATE -Wall -Wextra -Werror -Wpedantic -Wshadow)
