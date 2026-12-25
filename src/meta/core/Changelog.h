#pragma once

#include <string>
#include <string_view>

namespace nextfs::meta {

// Names in log lines: control and non-ASCII bytes and ,%()"\ become %XX.
std::string escapeName(std::string_view name);

}  // namespace nextfs::meta
