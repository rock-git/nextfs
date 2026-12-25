# The metadata main loop: MetaCore driven by raft (docs/meta-raft-design.md). No network; M2 adds the RPC service.
add_library(nextfs-meta-server STATIC MetaLoop.cc MetaStateMachine.cc SnapshotSaver.cc)
target_link_libraries(nextfs-meta-server PUBLIC nextfs-meta-core nextfs-raft)
target_compile_features(nextfs-meta-server PUBLIC cxx_std_20)
target_compile_options(nextfs-meta-server PRIVATE -Wall -Wextra -Werror)
