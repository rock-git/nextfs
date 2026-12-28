#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace nextfs::meta {

// Names in log lines: control and non-ASCII bytes and ,%()"\ become %XX.
std::string escapeName(std::string_view name);

// The cluster number a CLUSTER line carries, 0 for any other line.
std::uint64_t clusterOfLine(std::string_view line);

}  // namespace nextfs::meta
