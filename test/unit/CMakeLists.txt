add_library(test_main STATIC main/TestMain.cc)
target_link_libraries(test_main PUBLIC nextfs-rpc gtest gmock)

# `test/unit/GtestHelpers.h` is included as "test/unit/GtestHelpers.h"
function(nextfs_rpc_add_test NAME)
  add_executable(${NAME} ${ARGN})
  target_link_libraries(${NAME} PRIVATE test_main)
  target_include_directories(${NAME} PRIVATE ${PROJECT_SOURCE_DIR})
endfunction()

file(GLOB NET_TESTS CONFIGURE_DEPENDS common/net/*.cc)
file(GLOB SERDE_TESTS CONFIGURE_DEPENDS common/serde/*.cc)
file(GLOB IB_TESTS CONFIGURE_DEPENDS common/net/ib/*.cc)

nextfs_rpc_add_test(unit_test_rpc ${NET_TESTS} ${SERDE_TESTS})
add_test(NAME unit_test_rpc COMMAND unit_test_rpc)

# Needs an RDMA NIC; only registered with -DNEXTFS_RPC_RUN_IB_TESTS=ON.
nextfs_rpc_add_test(unit_test_rpc_ib ${IB_TESTS})
option(NEXTFS_RPC_RUN_IB_TESTS "Register the RDMA tests with ctest" OFF)
if(NEXTFS_RPC_RUN_IB_TESTS)
  add_test(NAME unit_test_rpc_ib COMMAND unit_test_rpc_ib)
endif()

file(GLOB RAFT_TESTS CONFIGURE_DEPENDS raft/*.cc)
add_executable(unit_test_raft ${RAFT_TESTS})
target_link_libraries(unit_test_raft PRIVATE nextfs-raft gtest_main)
target_include_directories(unit_test_raft PRIVATE ${PROJECT_SOURCE_DIR})
target_compile_options(unit_test_raft PRIVATE -Wall -Wextra -Werror -Wpedantic -Wshadow)
add_test(NAME unit_test_raft COMMAND unit_test_raft)

add_executable(unit_test_raft_rpc raft_rpc/TestRpcCluster.cc raft_rpc/TestMetaLoopRpc.cc)
target_link_libraries(unit_test_raft_rpc PRIVATE test_main nextfs-raft-rpc nextfs-meta-server)
target_include_directories(unit_test_raft_rpc PRIVATE ${PROJECT_SOURCE_DIR})
add_test(NAME unit_test_raft_rpc COMMAND unit_test_raft_rpc)

file(GLOB META_TESTS CONFIGURE_DEPENDS meta/*.cc)
add_executable(unit_test_meta ${META_TESTS})
target_link_libraries(unit_test_meta PRIVATE nextfs-meta-core gtest_main)
target_include_directories(unit_test_meta PRIVATE ${PROJECT_SOURCE_DIR})
target_compile_options(unit_test_meta PRIVATE -Wall -Wextra -Werror)
add_test(NAME unit_test_meta COMMAND unit_test_meta)

file(GLOB META_SERVER_TESTS CONFIGURE_DEPENDS meta_server/*.cc)
add_executable(unit_test_meta_server ${META_SERVER_TESTS})
target_link_libraries(unit_test_meta_server PRIVATE nextfs-meta-server gtest_main)
target_include_directories(unit_test_meta_server PRIVATE ${PROJECT_SOURCE_DIR})
target_compile_options(unit_test_meta_server PRIVATE -Wall -Wextra -Werror)
add_test(NAME unit_test_meta_server COMMAND unit_test_meta_server)

file(GLOB META_RPC_TESTS CONFIGURE_DEPENDS meta_rpc/*.cc)
nextfs_rpc_add_test(unit_test_meta_rpc ${META_RPC_TESTS})
target_link_libraries(unit_test_meta_rpc PRIVATE nextfs-meta-rpc nextfs-meta-client)
add_test(NAME unit_test_meta_rpc COMMAND unit_test_meta_rpc)
