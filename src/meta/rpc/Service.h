#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "common/serde/Service.h"
#include "meta/core/Session.h"

// Requests are printed as JSON when a handler fails; SetAttr is copied byte for byte and needs a form of its own.
template <>
struct nextfs::serde::SerdeMethod<nextfs::meta::SetAttr> {
  static std::string serdeToReadable(const nextfs::meta::SetAttr &set) { return fmt::format("mask {}", set.mask); }
};

// The protocol between MetaClient, meta_admin and the meta server (section 4 of docs/meta-server-design.md).
// The RPC result only says whether the message got through; every outcome, "not the leader" included, is in
// the status.
namespace nextfs::meta::rpc {

// Prefer the RPC layer's Result and Void over those of the enclosing namespaces.
using nextfs::Result;
using nextfs::Void;

struct RequestHeader {
  SERDE_STRUCT_FIELD(cluster, std::uint64_t{0});
  SERDE_STRUCT_FIELD(session, std::uint32_t{0});
  SERDE_STRUCT_FIELD(msgid, std::uint64_t{0});  // writes count from 1; reads send 0
  SERDE_STRUCT_FIELD(ack, std::uint64_t{0});
  SERDE_STRUCT_FIELD(uid, std::uint32_t{0});
  SERDE_STRUCT_FIELD(gids, std::vector<std::uint32_t>{});  // gids[0] is the primary group
};

struct ReplyHeader {
  SERDE_STRUCT_FIELD(status, std::uint8_t{0});  // meta::Status
  SERDE_STRUCT_FIELD(leader, std::uint32_t{0});  // with kNotLeader: the leader, 0 when unknown
};

struct InfoReq {
  SERDE_STRUCT_FIELD(unused, false);
};
struct InfoRsp {
  SERDE_STRUCT_FIELD(node, std::uint64_t{0});
  SERDE_STRUCT_FIELD(role, std::uint8_t{0});  // raft::Role
  SERDE_STRUCT_FIELD(leader, std::uint32_t{0});
  SERDE_STRUCT_FIELD(cluster, std::uint64_t{0});
  SERDE_STRUCT_FIELD(voters, std::vector<std::uint64_t>{});  // raft::NodeId
  SERDE_STRUCT_FIELD(learners, std::vector<std::uint64_t>{});
};

struct OpenSessionReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});  // cluster 0 on the first call
  SERDE_STRUCT_FIELD(volume, std::string{});
  SERDE_STRUCT_FIELD(create, false);
  SERDE_STRUCT_FIELD(readonly, false);
  SERDE_STRUCT_FIELD(info, std::string{});
};
struct OpenSessionRsp {
  SERDE_STRUCT_FIELD(header, ReplyHeader{});
  SERDE_STRUCT_FIELD(session, std::uint32_t{0});
  SERDE_STRUCT_FIELD(cluster, std::uint64_t{0});
};

// closeSession and heartbeat.
struct SessionReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});
};
struct StatusRsp {
  SERDE_STRUCT_FIELD(header, ReplyHeader{});
};

// lookup, unlink and rmdir.
struct NameReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(parent, std::uint32_t{0});
  SERDE_STRUCT_FIELD(name, std::string{});
};
struct EntryRsp {  // lookup; getattr fills only the attributes
  SERDE_STRUCT_FIELD(header, ReplyHeader{});
  SERDE_STRUCT_FIELD(entry, Entry{});
};

struct InodeReq {  // getattr, readdir and readlink
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(inode, std::uint32_t{0});
  SERDE_STRUCT_FIELD(flag, false);  // getattr: the file is open; readdir: with attributes
};
struct AccessReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(inode, std::uint32_t{0});
  SERDE_STRUCT_FIELD(want, std::uint8_t{0});
};
struct WireDirEntry {
  SERDE_STRUCT_FIELD(name, std::string{});
  SERDE_STRUCT_FIELD(inode, std::uint32_t{0});
  SERDE_STRUCT_FIELD(attr, Attr{});
};
struct ReaddirRsp {
  SERDE_STRUCT_FIELD(header, ReplyHeader{});
  SERDE_STRUCT_FIELD(entries, std::vector<WireDirEntry>{});
};
struct ReadlinkRsp {
  SERDE_STRUCT_FIELD(header, ReplyHeader{});
  SERDE_STRUCT_FIELD(target, std::string{});
};

struct SetattrReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(inode, std::uint32_t{0});
  SERDE_STRUCT_FIELD(opened, false);
  SERDE_STRUCT_FIELD(set, SetAttr{});
};
struct CreateReq {  // create, mkdir and mknod
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(parent, std::uint32_t{0});
  SERDE_STRUCT_FIELD(name, std::string{});
  SERDE_STRUCT_FIELD(type, std::uint8_t{0});
  SERDE_STRUCT_FIELD(mode, std::uint16_t{0});
  SERDE_STRUCT_FIELD(cumask, std::uint16_t{0});
  SERDE_STRUCT_FIELD(rdev, std::uint32_t{0});
  SERDE_STRUCT_FIELD(copysgid, std::uint8_t{0});
};
struct SymlinkReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(parent, std::uint32_t{0});
  SERDE_STRUCT_FIELD(name, std::string{});
  SERDE_STRUCT_FIELD(target, std::string{});
};
struct LinkReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(inode, std::uint32_t{0});
  SERDE_STRUCT_FIELD(parent, std::uint32_t{0});
  SERDE_STRUCT_FIELD(name, std::string{});
};
struct RenameReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(srcParent, std::uint32_t{0});
  SERDE_STRUCT_FIELD(srcName, std::string{});
  SERDE_STRUCT_FIELD(dstParent, std::uint32_t{0});
  SERDE_STRUCT_FIELD(dstName, std::string{});
  SERDE_STRUCT_FIELD(flags, std::uint32_t{0});
  SERDE_STRUCT_FIELD(inode, std::uint32_t{0});  // the expected source, with kRenameCheckSrc
};
struct RmrReq {
  SERDE_STRUCT_FIELD(header, RequestHeader{});
  SERDE_STRUCT_FIELD(parent, std::uint32_t{0});
  SERDE_STRUCT_FIELD(name, std::string{});
  SERDE_STRUCT_FIELD(limit, std::uint32_t{0});
};
// Every write: the whole result, as the deduplication record keeps it.
struct WriteRsp {
  SERDE_STRUCT_FIELD(header, ReplyHeader{});
  SERDE_STRUCT_FIELD(result, OpResult{});
};

// Service ids 91 and 92; 90 is raft's.
SERDE_SERVICE(MetaRpc, 91) {
  SERDE_SERVICE_METHOD(info, 1, InfoReq, InfoRsp);
  SERDE_SERVICE_METHOD(openSession, 2, OpenSessionReq, OpenSessionRsp);
  SERDE_SERVICE_METHOD(closeSession, 3, SessionReq, StatusRsp);
  SERDE_SERVICE_METHOD(heartbeat, 4, SessionReq, StatusRsp);
  SERDE_SERVICE_METHOD(lookup, 5, NameReq, EntryRsp);
  SERDE_SERVICE_METHOD(getattr, 6, InodeReq, EntryRsp);
  SERDE_SERVICE_METHOD(access, 7, AccessReq, StatusRsp);
  SERDE_SERVICE_METHOD(readdir, 8, InodeReq, ReaddirRsp);
  SERDE_SERVICE_METHOD(readlink, 9, InodeReq, ReadlinkRsp);
  SERDE_SERVICE_METHOD(setattr, 10, SetattrReq, WriteRsp);
  SERDE_SERVICE_METHOD(create, 11, CreateReq, WriteRsp);
  SERDE_SERVICE_METHOD(symlink, 12, SymlinkReq, WriteRsp);
  SERDE_SERVICE_METHOD(link, 13, LinkReq, WriteRsp);
  SERDE_SERVICE_METHOD(unlink, 14, NameReq, WriteRsp);
  SERDE_SERVICE_METHOD(rmdir, 15, NameReq, WriteRsp);
  SERDE_SERVICE_METHOD(rename, 16, RenameReq, WriteRsp);
  SERDE_SERVICE_METHOD(rmr, 17, RmrReq, WriteRsp);
};

struct StatusReq {
  SERDE_STRUCT_FIELD(checksum, false);  // also the root checksum, which holds up the main loop
};
struct AdminStatusRsp {
  SERDE_STRUCT_FIELD(info, InfoRsp{});
  SERDE_STRUCT_FIELD(term, std::uint64_t{0});
  SERDE_STRUCT_FIELD(lastLog, std::uint64_t{0});
  SERDE_STRUCT_FIELD(commit, std::uint64_t{0});
  SERDE_STRUCT_FIELD(applied, std::uint64_t{0});
  SERDE_STRUCT_FIELD(joint, false);  // a membership change is under way
  SERDE_STRUCT_FIELD(sessions, std::uint64_t{0});
  SERDE_STRUCT_FIELD(checksum, std::uint32_t{0});
  SERDE_STRUCT_FIELD(transfer, std::uint8_t{0});  // raft::Error of the last leader transfer
};
struct NodeReq {
  SERDE_STRUCT_FIELD(node, std::uint64_t{0});
};
struct MembersReq {
  SERDE_STRUCT_FIELD(voters, std::vector<std::uint64_t>{});  // raft::NodeId
};
struct ActionRsp {
  SERDE_STRUCT_FIELD(error, std::uint8_t{0});  // raft::Error; 0 means accepted
  SERDE_STRUCT_FIELD(leader, std::uint32_t{0});
  SERDE_STRUCT_FIELD(index, std::uint64_t{0});  // of the membership entry
};

SERDE_SERVICE(MetaAdminRpc, 92) {
  SERDE_SERVICE_METHOD(status, 1, StatusReq, AdminStatusRsp);
  SERDE_SERVICE_METHOD(addLearner, 2, NodeReq, ActionRsp);
  SERDE_SERVICE_METHOD(changeMembers, 3, MembersReq, ActionRsp);
  SERDE_SERVICE_METHOD(transferLeader, 4, NodeReq, ActionRsp);
};

}  // namespace nextfs::meta::rpc
