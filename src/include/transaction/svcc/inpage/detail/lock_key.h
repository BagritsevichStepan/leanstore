#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/detail/key_bytes.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <span>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief An owned key of a lock table: up to INLINE_BYTES are stored in place, a longer key is on the heap.
 */
class LockKey {
 public:
  struct Hash {
    using is_transparent = void;

    auto operator()(std::span<const u8> key) const -> size_t;
    auto operator()(const LockKey &key) const -> size_t;
  };

  struct Equal {
    using is_transparent = void;

    auto operator()(const LockKey &lhs, std::span<const u8> rhs) const -> bool;
    auto operator()(const LockKey &lhs, const LockKey &rhs) const -> bool;
  };

  explicit LockKey(std::span<const u8> key);
  ~LockKey();

  LockKey(const LockKey &other);
  LockKey(LockKey &&other) noexcept;

  auto operator=(const LockKey &) -> LockKey & = delete;
  auto operator=(LockKey &&) -> LockKey & = delete;

  auto AsSpan() const -> std::span<const u8>;

 private:
  static constexpr size_t INLINE_BYTES = 16;

  auto IsInline() const -> bool;
  auto GetHeapBytes() const -> u8 *;

  leng_t size_;
  u8 bytes_[INLINE_BYTES];
};

static_assert(sizeof(LockKey) == 18);

// Implementation
inline auto LockKey::Hash::operator()(std::span<const u8> key) const -> size_t {
  return KeyBytes::Hash(key);
}

inline auto LockKey::Hash::operator()(const LockKey &key) const -> size_t {
  return KeyBytes::Hash(key.AsSpan());
}

inline auto LockKey::Equal::operator()(const LockKey &lhs, std::span<const u8> rhs) const -> bool {
  return KeyBytes::AreEqual(lhs.AsSpan(), rhs);
}

inline auto LockKey::Equal::operator()(const LockKey &lhs, const LockKey &rhs) const -> bool {
  return KeyBytes::AreEqual(lhs.AsSpan(), rhs.AsSpan());
}

inline LockKey::LockKey(std::span<const u8> key) : size_(static_cast<leng_t>(key.size())) {
  Ensure(key.size() <= std::numeric_limits<leng_t>::max());

  if (IsInline()) {
    std::copy(key.begin(), key.end(), bytes_);
    return;
  }

  auto *heap_bytes = new u8[key.size()];
  std::memcpy(heap_bytes, key.data(), key.size());
  std::memcpy(bytes_, &heap_bytes, sizeof(heap_bytes));
}

inline LockKey::LockKey(const LockKey &other) : LockKey(other.AsSpan()) {}

inline LockKey::~LockKey() {
  if (!IsInline()) {
    delete[] GetHeapBytes();
  }
}

inline LockKey::LockKey(LockKey &&other) noexcept : size_(other.size_) {
  std::memcpy(bytes_, other.bytes_, INLINE_BYTES);
  other.size_ = 0;
}

inline auto LockKey::AsSpan() const -> std::span<const u8> {
  return {IsInline() ? bytes_ : GetHeapBytes(), size_};
}

inline auto LockKey::IsInline() const -> bool {
  return size_ <= INLINE_BYTES;
}

inline auto LockKey::GetHeapBytes() const -> u8 * {
  u8 *heap_bytes;
  std::memcpy(&heap_bytes, bytes_, sizeof(heap_bytes));
  return heap_bytes;
}

}  // namespace leanstore::transaction::svcc::inpage::detail
