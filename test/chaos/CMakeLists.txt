# Fault tests against whole replicas (docs/meta-server-design.md, section 13.2). ctest runs a few rounds;
# CHAOS_ROUNDS=100 ./chaos_meta is the full run.
nextfs_rpc_add_test(chaos_meta ChaosTest.cc)
target_link_libraries(chaos_meta PRIVATE nextfs-meta-rpc nextfs-meta-client)
target_compile_definitions(chaos_meta PRIVATE META_BINARY="$<TARGET_FILE:meta>")
add_dependencies(chaos_meta meta)
add_test(NAME chaos_meta COMMAND chaos_meta --logging=ERR)
