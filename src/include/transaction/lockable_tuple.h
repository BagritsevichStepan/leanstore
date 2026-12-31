#pragma once

#include "common/typedefs.h"

#include <alloca.h>
#include <cstddef>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <span>
#include <stdexcept>
#include <unordered_map>

namespace leanstore::transaction {

static constexpr timestamp_t INVALID_TS = std::numeric_limits<timestamp_t>::max();

struct LockableTuple {
  leng_t tree_id;  // B-tree identifier
  u16 key_len;
  u8 key[];  // Key as byte array

  LockableTuple(std::span<u8> key_span, u64 tree_id) = delete;
};

/**
 * @brief Allocate LockableTuple() in the stack
 */
#define LOCKABLE_TUPLE_STACK(name, key_span, tree_id_val)                                             \
  size_t name##_total_size = sizeof(leanstore::transaction::LockableTuple) + (key_span).size();       \
  auto name = reinterpret_cast<leanstore::transaction::LockableTuple *>(::alloca(name##_total_size)); \
  name->tree_id = (tree_id_val);                                                                      \
  name->key_len = static_cast<u16>((key_span).size());                                                \
  std::memcpy(name->key, (key_span).data(), (key_span).size());

}  // namespace leanstore::transaction
