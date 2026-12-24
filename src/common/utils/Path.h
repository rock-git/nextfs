#pragma once

#include <boost/filesystem.hpp>
#include <filesystem>
#include <fmt/format.h>

namespace nextfs {

using Path = boost::filesystem::path;

}  // namespace nextfs

template <>
struct std::hash<nextfs::Path> {
  size_t operator()(const nextfs::Path &path) const;
};

FMT_BEGIN_NAMESPACE

template <>
struct formatter<nextfs::Path> : formatter<std::string_view> {
  template <typename FormatContext>
  auto format(const nextfs::Path &path, FormatContext &ctx) const {
    return formatter<std::string_view>::format(path.string(), ctx);
  }
};

FMT_END_NAMESPACE
