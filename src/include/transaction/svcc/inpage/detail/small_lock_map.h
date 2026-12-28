#pragma once

#include "common/typedefs.h"
#include "transaction/svcc/inpage/detail/lock_key.h"

#include "parallel_hashmap/phmap.h"

#include <cstddef>
#include <limits>
#include <memory>
#include <span>
#include <utility>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief The held locks by key: up to InlineCount are stored in place, more of them in a hash map.
 */
template <class LockState, size_t InlineCount>
class SmallLockMap {
 public:
  using LockStateType = LockState;

  SmallLockMap();
  ~SmallLockMap();

  SmallLockMap(const SmallLockMap &) = delete;
  auto operator=(const SmallLockMap &) -> SmallLockMap & = delete;

  /* key must be absent */
  void Insert(std::span<const u8> key, LockState lock);
  template <class Fn>
  auto UpdateIfExists(std::span<const u8> key, Fn &&fn) -> bool;
  template <class Fn>
  void UpdateOrInsert(std::span<const u8> key, Fn &&fn);

  auto Find(std::span<const u8> key) const -> const LockState *;

  /* Moves the locks for which must_move(key, lock) returns true */
  template <class Predicate>
  void MoveInto(SmallLockMap &other, Predicate &&must_move);

  template <class Fn>
  void ForEach(Fn &&fn) const;

  auto IsEmpty() const -> bool;
  void Clear();

 private:
  struct Entry {
    LockKey key;
    LockState lock;
  };

  using HashMap = phmap::flat_hash_map<LockKey, LockState, LockKey::Hash, LockKey::Equal>;

  static constexpr u8 IN_HASH_MAP = std::numeric_limits<u8>::max();
  static constexpr size_t FIRST_HASH_MAP_SIZE = 28;

  static_assert(InlineCount > 0 && InlineCount < IN_HASH_MAP);

  auto UsesHashMap() const -> bool;
  void SwitchToHashMap();

  /* Returns inline_count_ if key is absent */
  auto FindInline(std::span<const u8> key) const -> u8;
  void RemoveInline(u8 index);
  
  template <class Fn>
  void UpdateInline(u8 index, Fn &&fn);
  template <class Fn>
  void UpdateInHashMap(typename HashMap::iterator it, Fn &&fn);

  u8 inline_count_{0};
  union {
    Entry inline_entries_[InlineCount];
    HashMap map_;
  };
};

// Implementation
template <class LockState, size_t InlineCount>
SmallLockMap<LockState, InlineCount>::SmallLockMap() {}

template <class LockState, size_t InlineCount>
SmallLockMap<LockState, InlineCount>::~SmallLockMap() {
  Clear();
}

template <class LockState, size_t InlineCount>
void SmallLockMap<LockState, InlineCount>::Insert(std::span<const u8> key, LockState lock) {
  if (!UsesHashMap()) {
    if (inline_count_ < InlineCount) {
      std::construct_at(inline_entries_ + inline_count_, LockKey(key), std::move(lock));
      inline_count_++;
      return;
    }

    SwitchToHashMap();
  }

  map_.try_emplace(LockKey(key), std::move(lock));
}

template <class LockState, size_t InlineCount>
template <class Fn>
auto SmallLockMap<LockState, InlineCount>::UpdateIfExists(std::span<const u8> key, Fn &&fn) -> bool {
  if (!UsesHashMap()) {
    const auto index = FindInline(key);
    if (index == inline_count_) {
      return false;
    }

    UpdateInline(index, fn);
    return true;
  }

  const auto it = map_.find(key);
  if (it == map_.end()) {
    return false;
  }

  UpdateInHashMap(it, fn);
  return true;
}

template <class LockState, size_t InlineCount>
template <class Fn>
void SmallLockMap<LockState, InlineCount>::UpdateOrInsert(std::span<const u8> key, Fn &&fn) {
  if (!UsesHashMap()) {
    const auto index = FindInline(key);

    if (index < InlineCount) {
      if (index == inline_count_) {
        std::construct_at(inline_entries_ + index, LockKey(key), LockState());
        inline_count_++;
      }

      UpdateInline(index, fn);
      return;
    }

    SwitchToHashMap();
  }

  const auto it = map_.lazy_emplace(key, [&](const auto &construct) {
    construct(LockKey(key), LockState());
  });

  UpdateInHashMap(it, fn);
}

template <class LockState, size_t InlineCount>
auto SmallLockMap<LockState, InlineCount>::Find(std::span<const u8> key) const -> const LockState * {
  if (!UsesHashMap()) {
    const auto index = FindInline(key);
    return (index < inline_count_) ? &inline_entries_[index].lock : nullptr;
  }

  const auto it = map_.find(key);
  return (it != map_.end()) ? &it->second : nullptr;
}

template <class LockState, size_t InlineCount>
template <class Predicate>
void SmallLockMap<LockState, InlineCount>::MoveInto(SmallLockMap &other, Predicate &&must_move) {
  if (!UsesHashMap()) {
    for (u8 index = 0; index < inline_count_;) {
      auto &[key, lock] = inline_entries_[index];

      if (must_move(key.AsSpan(), lock)) {
        other.Insert(key.AsSpan(), std::move(lock));
        RemoveInline(index);
      } else {
        index++;
      }
    }
    return;
  }

  for (auto it = map_.begin(); it != map_.end();) {
    auto &[key, lock] = *it;

    if (must_move(key.AsSpan(), lock)) {
      other.Insert(key.AsSpan(), std::move(lock));
      it = map_.erase(it);
    } else {
      ++it;
    }
  }

  if (map_.empty()) {
    Clear();
  }
}

template <class LockState, size_t InlineCount>
template <class Fn>
void SmallLockMap<LockState, InlineCount>::ForEach(Fn &&fn) const {
  if (UsesHashMap()) {
    for (const auto &[key, lock] : map_) {
      fn(key.AsSpan(), lock);
    }
    return;
  }

  for (const auto &[key, lock] : std::span(inline_entries_, inline_count_)) {
    fn(key.AsSpan(), lock);
  }
}

template <class LockState, size_t InlineCount>
auto SmallLockMap<LockState, InlineCount>::IsEmpty() const -> bool {
  return !UsesHashMap() ? (inline_count_ == 0) : map_.empty();
}

template <class LockState, size_t InlineCount>
void SmallLockMap<LockState, InlineCount>::Clear() {
  if (!UsesHashMap()) {
    std::destroy_n(inline_entries_, inline_count_);
  } else {
    std::destroy_at(&map_);
  }

  inline_count_ = 0;
}

template <class LockState, size_t InlineCount>
auto SmallLockMap<LockState, InlineCount>::UsesHashMap() const -> bool {
  return inline_count_ == IN_HASH_MAP;
}

template <class LockState, size_t InlineCount>
void SmallLockMap<LockState, InlineCount>::SwitchToHashMap() {
  HashMap map;
  map.reserve(FIRST_HASH_MAP_SIZE);

  for (auto &[key, lock] : std::span(inline_entries_, inline_count_)) {
    map.try_emplace(std::move(key), std::move(lock));
  }

  std::destroy_n(inline_entries_, inline_count_);
  std::construct_at(&map_, std::move(map));
  inline_count_ = IN_HASH_MAP;
}

template <class LockState, size_t InlineCount>
auto SmallLockMap<LockState, InlineCount>::FindInline(std::span<const u8> key) const -> u8 {
  u8 index = 0;
  while (index < inline_count_ && !LockKey::Equal()(inline_entries_[index].key, key)) {
    index++;
  }

  return index;
}

template <class LockState, size_t InlineCount>
void SmallLockMap<LockState, InlineCount>::RemoveInline(u8 index) {
  inline_count_--;

  std::destroy_at(&inline_entries_[index]);
  if (index != inline_count_) {
    std::construct_at(&inline_entries_[index], std::move(inline_entries_[inline_count_]));
    std::destroy_at(&inline_entries_[inline_count_]);
  }
}

template <class LockState, size_t InlineCount>
template <class Fn>
void SmallLockMap<LockState, InlineCount>::UpdateInline(u8 index, Fn &&fn) {
  auto &lock = inline_entries_[index].lock;
  fn(lock);

  if (lock.IsFree()) {
    RemoveInline(index);
  }
}

template <class LockState, size_t InlineCount>
template <class Fn>
void SmallLockMap<LockState, InlineCount>::UpdateInHashMap(typename HashMap::iterator it, Fn &&fn) {
  auto &lock = it->second;
  fn(lock);

  if (!lock.IsFree()) {
    return;
  }

  map_.erase(it);
  if (map_.empty()) {
    Clear();
  }
}

}  // namespace leanstore::transaction::svcc::inpage::detail
