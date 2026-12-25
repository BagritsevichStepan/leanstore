#pragma once

#include "common/typedefs.h"
#include "transaction/svcc/inpage/detail/lock_key.h"

#include "parallel_hashmap/phmap.h"

#include <limits>
#include <memory>
#include <span>
#include <utility>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief The held locks by key: up to INLINE_CAPACITY are stored in place, more of them in a hash map.
 */
template <class LockState>
class SmallLockMap {
 public:
  using mapped_type = LockState;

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

  static constexpr size_t INLINE_BYTES = 80;
  static constexpr u8 INLINE_CAPACITY = INLINE_BYTES / sizeof(Entry);
  static constexpr u8 IN_HASH_MAP = std::numeric_limits<u8>::max();
  static constexpr size_t FIRST_HASH_MAP_SIZE = 28;

  static_assert(INLINE_CAPACITY > 0);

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
    Entry inline_entries_[INLINE_CAPACITY];
    HashMap map_;
  };
};

// Implementation
template <class LockState>
SmallLockMap<LockState>::SmallLockMap() {}

template <class LockState>
SmallLockMap<LockState>::~SmallLockMap() {
  Clear();
}

template <class LockState>
void SmallLockMap<LockState>::Insert(std::span<const u8> key, LockState lock) {
  if (!UsesHashMap()) {
    if (inline_count_ < INLINE_CAPACITY) {
      std::construct_at(inline_entries_ + inline_count_, LockKey(key), std::move(lock));
      inline_count_++;
      return;
    }

    SwitchToHashMap();
  }

  map_.try_emplace(LockKey(key), std::move(lock));
}

template <class LockState>
template <class Fn>
auto SmallLockMap<LockState>::UpdateIfExists(std::span<const u8> key, Fn &&fn) -> bool {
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

template <class LockState>
template <class Fn>
void SmallLockMap<LockState>::UpdateOrInsert(std::span<const u8> key, Fn &&fn) {
  if (!UsesHashMap()) {
    const auto index = FindInline(key);

    if (index < INLINE_CAPACITY) {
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

template <class LockState>
auto SmallLockMap<LockState>::Find(std::span<const u8> key) const -> const LockState * {
  if (!UsesHashMap()) {
    const auto index = FindInline(key);
    return (index < inline_count_) ? &inline_entries_[index].lock : nullptr;
  }

  const auto it = map_.find(key);
  return (it != map_.end()) ? &it->second : nullptr;
}

template <class LockState>
template <class Predicate>
void SmallLockMap<LockState>::MoveInto(SmallLockMap &other, Predicate &&must_move) {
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

template <class LockState>
template <class Fn>
void SmallLockMap<LockState>::ForEach(Fn &&fn) const {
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

template <class LockState>
auto SmallLockMap<LockState>::IsEmpty() const -> bool {
  return !UsesHashMap() ? (inline_count_ == 0) : map_.empty();
}

template <class LockState>
void SmallLockMap<LockState>::Clear() {
  if (!UsesHashMap()) {
    std::destroy_n(inline_entries_, inline_count_);
  } else {
    std::destroy_at(&map_);
  }

  inline_count_ = 0;
}

template <class LockState>
auto SmallLockMap<LockState>::UsesHashMap() const -> bool {
  return inline_count_ == IN_HASH_MAP;
}

template <class LockState>
void SmallLockMap<LockState>::SwitchToHashMap() {
  HashMap map;
  map.reserve(FIRST_HASH_MAP_SIZE);

  for (auto &[key, lock] : std::span(inline_entries_, inline_count_)) {
    map.try_emplace(std::move(key), std::move(lock));
  }

  std::destroy_n(inline_entries_, inline_count_);
  std::construct_at(&map_, std::move(map));
  inline_count_ = IN_HASH_MAP;
}

template <class LockState>
auto SmallLockMap<LockState>::FindInline(std::span<const u8> key) const -> u8 {
  u8 index = 0;
  while (index < inline_count_ && !LockKey::Equal()(inline_entries_[index].key, key)) {
    index++;
  }

  return index;
}

template <class LockState>
void SmallLockMap<LockState>::RemoveInline(u8 index) {
  inline_count_--;

  std::destroy_at(&inline_entries_[index]);
  if (index != inline_count_) {
    std::construct_at(&inline_entries_[index], std::move(inline_entries_[inline_count_]));
    std::destroy_at(&inline_entries_[inline_count_]);
  }
}

template <class LockState>
template <class Fn>
void SmallLockMap<LockState>::UpdateInline(u8 index, Fn &&fn) {
  auto &lock = inline_entries_[index].lock;
  fn(lock);

  if (lock.IsFree()) {
    RemoveInline(index);
  }
}

template <class LockState>
template <class Fn>
void SmallLockMap<LockState>::UpdateInHashMap(typename HashMap::iterator it, Fn &&fn) {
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
