add_executable(echo echo.cc)
target_link_libraries(echo PRIVATE nextfs-rpc)
set_target_properties(echo PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/examples")

add_executable(http_server http_server.cc)
target_link_libraries(http_server PRIVATE nextfs-rpc)
set_target_properties(http_server PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/examples")

add_executable(bench bench.cc)
target_link_libraries(bench PRIVATE nextfs-rpc)
set_target_properties(bench PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/examples")

add_executable(raft_cluster raft_cluster.cc)
target_link_libraries(raft_cluster PRIVATE nextfs-raft-rpc)
set_target_properties(raft_cluster PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/examples")
