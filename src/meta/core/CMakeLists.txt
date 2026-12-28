# In-memory metadata of one zone (docs/meta-namespace-design.md). Standard library only.
add_library(nextfs-meta-core STATIC Changelog.cc EdgeTable.cc InodeAllocator.cc Read.cc Session.cc Snapshot.cc Tree.cc Write.cc)
target_include_directories(nextfs-meta-core PUBLIC ${PROJECT_SOURCE_DIR}/src)
target_compile_features(nextfs-meta-core PUBLIC cxx_std_20)
target_compile_options(nextfs-meta-core PRIVATE -Wall -Wextra -Werror)
