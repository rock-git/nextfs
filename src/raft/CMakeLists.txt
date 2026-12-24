# Raft consensus, imported from easyraft (see README.md). Depends only on the standard library and POSIX.
add_library(nextfs-raft STATIC Engine.cc File.cc Node.cc)
target_include_directories(nextfs-raft PUBLIC ${PROJECT_SOURCE_DIR}/src)
target_compile_features(nextfs-raft PUBLIC cxx_std_20)
target_compile_options(nextfs-raft PRIVATE -Wall -Wextra -Werror -Wpedantic -Wshadow)
