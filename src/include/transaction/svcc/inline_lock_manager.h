#pragma once

#include "common/constants.h"
#include "common/typedefs.h"
#include "storage/btree/node.h"
#include "transaction/lockable_tuple.h"
#include "transaction/svcc/inline_lock.h"
#include "transaction/svcc/inpage/detail/key_bytes.h"
#include "transaction/svcc/inpage/detail/txn_arena.h"

#include "parallel_hashmap/phmap.h"

#include <array>
#include <atomic>
#include <span>

namespace leanstore::buffer {
class BufferManager;
}

namespace leanstore::sync {
template <class PageClass>
class PageGuard;
}

namespace leanstore::transaction::svcc {

struct HeldLock {
  std::span<const u8> undo_payload;
  pageid_t page_hint;
  leng_t slot_hint;
  InlineLock::Mode mode = InlineLock::Mode::NONE;
  bool has_undo = false;
  bool is_inserted = false;
};

class InlineLockManager {
 public:
  using Leaf = sync::PageGuard<storage::BTreeNode>;

  explicit InlineLockManager(buffer::BufferManager *buffer);

  InlineLockManager(const InlineLockManager &) = delete;
  auto operator=(const InlineLockManager &) -> InlineLockManager & = delete;

  auto TryLockShared(leng_t tree_id, Leaf &leaf, leng_t pos) -> bool;
  auto TryLockExclusive(leng_t tree_id, Leaf &leaf, leng_t pos) -> bool;
  auto IsLockedByOther(leng_t tree_id, Leaf &leaf, leng_t pos) -> bool;
  auto HasConflict(leng_t tree_id, std::span<const u8> key, const InlineLock &key_lock, bool exclusive) -> bool;

  void LockAbsentKey(leng_t tree_id, std::span<const u8> key);
  auto CanInsert(leng_t tree_id, Leaf &leaf, std::span<const u8> key) -> bool;
  void LockInserted(leng_t tree_id, Leaf &leaf, leng_t pos);

  void LockLeaf(pageid_t leaf_id);
  auto IsLeafLockedByOther(pageid_t leaf_id) -> bool;
  void CopyLeafLock(pageid_t from_leaf_id, pageid_t to_leaf_id);

  void UndoWrites();
  void ReleaseAllLocks();

  auto EmptyLocalSet() -> bool;

 private:
  static constexpr size_t ABSENT_KEY_COUNTERS = 1UL << 20;

  using HeldKeys = phmap::flat_hash_map<LockableTuple *, HeldLock, inpage::detail::LockableTupleHash,
                                        inpage::detail::LockableTupleEqual>;

  struct alignas(CPU_CACHELINE_SIZE) WorkerLocalState {
    inpage::detail::TxnArena arena;
    HeldKeys held_keys;
    phmap::flat_hash_set<pageid_t> held_leaves;
    phmap::flat_hash_set<u32> held_absent_keys;
  };

  auto GetWorkerLocalState() -> WorkerLocalState &;
  auto GetHeldLock(leng_t tree_id, Leaf &leaf, leng_t pos) -> HeldLock &;
  void ReleaseLeavesAndAbsentKeys();

  static auto GetAbsentKeyIndex(leng_t tree_id, std::span<const u8> key) -> u32;

  buffer::BufferManager *buffer_;
  std::array<WorkerLocalState, MAX_NUMBER_OF_WORKER> local_states_;
  std::array<std::atomic<u8>, ABSENT_KEY_COUNTERS> absent_key_readers_;
};

// Implementation
inline auto InlineLockManager::GetAbsentKeyIndex(leng_t tree_id, std::span<const u8> key) -> u32 {
  return static_cast<u32>((inpage::detail::KeyBytes::Hash(key) ^ tree_id) % ABSENT_KEY_COUNTERS);
}

}  // namespace leanstore::transaction::svcc
