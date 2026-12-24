#pragma once

#include <cstdint>
#include <fmt/format.h>

namespace nextfs {

struct Varint32 {
  uint32_t value;

  Varint32() = default;
  Varint32(uint32_t value)
      : value(value) {}

  operator uint32_t &() { return value; }
  operator uint32_t() const { return value; }
};

}  // namespace nextfs

FMT_BEGIN_NAMESPACE

template <>
struct formatter<nextfs::Varint32> : formatter<uint32_t> {
  template <typename FormatContext>
  auto format(nextfs::Varint32 val, FormatContext &ctx) const {
    return formatter<uint32_t>::format(static_cast<uint32_t>(val), ctx);
  }
};

FMT_END_NAMESPACE
