#include "Path.h"

#include "common/utils/RobinHood.h"

size_t std::hash<nextfs::Path>::operator()(const nextfs::Path &path) const {
  std::string_view sv = path.string();
  return robin_hood::hash_bytes(sv.data(), sv.size());
}
