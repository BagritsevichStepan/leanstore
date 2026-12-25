#pragma once

#include "common/typedefs.h"
#include "transaction/lockable_tuple.h"

#include <algorithm>
#include <cstring>
#include <span>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief Hashes and compares the bytes of a key by whole words.
 */
class KeyBytes {
 public:
  static auto Hash(std::span<const u8> key) -> u64;
  static auto AreEqual(std::span<const u8> lhs, std::span<const u8> rhs) -> bool;

 private:
  /* The constants of wyhash */
  static constexpr u64 FIRST_SECRET = 0xa0761d6478bd642f;
  static constexpr u64 LAST_SECRET = 0xe7037ed1a0b428db;

  struct Block {
    static constexpr size_t BYTES_COUNT = 2 * sizeof(u64);

    auto operator==(const Block &) const -> bool = default;

    u64 first;
    u64 last;
  };

  static auto LoadLastBlock(std::span<const u8> key) -> Block;

  template <class Word>
  static auto LoadWord(const u8 *bytes) -> Word;

  static auto MixBlock(Block block, u64 hash) -> u64;
};

struct LockableTupleHash {
  auto operator()(const LockableTuple *tuple) const -> size_t;
};

struct LockableTupleEqual {
  auto operator()(const LockableTuple *lhs, const LockableTuple *rhs) const -> bool;
};

// Implementation
inline auto KeyBytes::Hash(std::span<const u8> key) -> u64 {
  const auto *bytes = key.data();
  u64 hash = LAST_SECRET ^ key.size();

  for (size_t offset = 0; offset + Block::BYTES_COUNT < key.size(); offset += Block::BYTES_COUNT) {
    hash = MixBlock({LoadWord<u64>(bytes + offset), LoadWord<u64>(bytes + offset + sizeof(u64))}, hash);
  }

  return MixBlock(LoadLastBlock(key), hash);
}

inline auto KeyBytes::AreEqual(std::span<const u8> lhs, std::span<const u8> rhs) -> bool {
  if (lhs.size() != rhs.size()) {
    return false;
  }

  const auto *lhs_bytes = lhs.data();
  const auto *rhs_bytes = rhs.data();

  for (size_t offset = 0; offset + Block::BYTES_COUNT < lhs.size(); offset += Block::BYTES_COUNT) {
    if (LoadWord<u64>(lhs_bytes + offset) != LoadWord<u64>(rhs_bytes + offset) ||
        LoadWord<u64>(lhs_bytes + offset + sizeof(u64)) != LoadWord<u64>(rhs_bytes + offset + sizeof(u64))) {
      return false;
    }
  }

  return LoadLastBlock(lhs) == LoadLastBlock(rhs);
}

inline auto KeyBytes::LoadLastBlock(std::span<const u8> key) -> Block {
  const auto *end = key.data() + key.size();

  if (key.size() >= sizeof(u64)) {
    const auto *begin = end - std::min(key.size(), Block::BYTES_COUNT);
    return {LoadWord<u64>(begin), LoadWord<u64>(end - sizeof(u64))};
  }

  if (key.size() >= sizeof(u32)) {
    return {LoadWord<u32>(key.data()), LoadWord<u32>(end - sizeof(u32))};
  }

  u64 word = 0;
  for (const auto byte : key) {
    word = (word << 8) | byte;
  }

  return {word, 0};
}

template <class Word>
auto KeyBytes::LoadWord(const u8 *bytes) -> Word {
  Word word;
  std::memcpy(&word, bytes, sizeof(word));
  return word;
}

inline auto KeyBytes::MixBlock(Block block, u64 hash) -> u64 {
  const auto product = static_cast<u128>(block.first ^ FIRST_SECRET) * (block.last ^ hash);
  return static_cast<u64>(product) ^ static_cast<u64>(product >> 64);
}

inline auto LockableTupleHash::operator()(const LockableTuple *tuple) const -> size_t {
  return KeyBytes::Hash({tuple->key, tuple->key_len}) ^ tuple->tree_id;
}

inline auto LockableTupleEqual::operator()(const LockableTuple *lhs, const LockableTuple *rhs) const -> bool {
  return lhs->tree_id == rhs->tree_id && KeyBytes::AreEqual({lhs->key, lhs->key_len}, {rhs->key, rhs->key_len});
}

}  // namespace leanstore::transaction::svcc::inpage::detail
