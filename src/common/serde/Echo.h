#pragma once

#include "common/serde/CallContext.h"
#include "common/serde/Serde.h"
#include "common/serde/Service.h"

namespace nextfs::serde::echo {

struct Message {
  SERDE_STRUCT_FIELD(str, std::string{});
};

SERDE_SERVICE(Service, 10000) {
  // send back which received.
  SERDE_SERVICE_METHOD(echo, 1, Message, Message);
};

struct ServiceImpl : ServiceWrapper<ServiceImpl, Service> {
  CoTryTask<Message> echo(CallContext &, const Message &req) { co_return req; }
};

}  // namespace nextfs::serde::echo
