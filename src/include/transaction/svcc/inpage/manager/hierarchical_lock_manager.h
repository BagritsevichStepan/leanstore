#pragma once

#include "transaction/svcc/inpage/manager/inpage_lock_manager.h"

#include <optional>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Hierarchical granularity: a transaction holds one mode of the leaf above the locks of its keys.
 */
class HierarchicalLockManager : public InPageLockManager {
 public:
  auto TryLock(const LockableTuple *key, pageid_t page_id, const LockAcquisitionParams &params,
               std::span<const u8> undo_payload,
               PageLockState::Guard &page_guard) -> LockAcquisitionStatus override;

  void AddAwaitedLock(const LockableTuple *key, pageid_t page_id, const LockAcquisitionParams &params) override;

  void ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                       const ReleaseLockFn &release_lock_cb) override;

  auto HoldsPageLock(pageid_t page_id) -> bool override;
  auto SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool override;
  void MergePageLock(pageid_t retired_left_page_id, pageid_t merged_right_page_id) override;

  auto EmptyLocalSet() -> bool override;

 private:
  struct HeldWriteLock {
    std::optional<std::span<const u8>> undo_payload;
    pageid_t page_hint;
  };

  using ReadLocks = phmap::flat_hash_map<const LockableTuple *, pageid_t, LockableTuple::HashPtr,
                                         LockableTuple::EqualPtr>;
  using WriteLocks = phmap::flat_hash_map<const LockableTuple *, HeldWriteLock, LockableTuple::HashPtr,
                                          LockableTuple::EqualPtr>;

  auto TryLockPage(pageid_t page_id, const LockPolicyParams &params,
                   PageLockState::Guard &page_guard) -> LockAcquisitionStatus;

  auto TryLockKey(const LockableTuple *key, pageid_t page_id, const LockAcquisitionParams &params,
                  std::span<const u8> undo_payload, PageLockState::Guard &page_guard) -> LockAcquisitionStatus;

  void AddGrantedLock(const LockableTuple *key, size_t hash, ReadLocks::iterator read_lock_it, pageid_t page_id,
                      bool exclusive, const std::optional<std::span<const u8>> &undo_payload);

  void ReleaseAllPageLocks(timestamp_t txn_ts, wid_t worker_id);

  void UpdateAwaitsPageLock(LockAcquisitionStatus page_lock_status);

  static thread_local inline ReadLocks read_locks;
  static thread_local inline WriteLocks write_locks;
  static thread_local inline phmap::flat_hash_set<pageid_t> held_page_locks;
  static thread_local inline bool awaits_page_lock = false;
};

// Implementation
inline auto HierarchicalLockManager::HoldsPageLock(pageid_t page_id) -> bool {
  return held_page_locks.contains(page_id);
}

inline auto HierarchicalLockManager::SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool {
  if (!held_page_locks.contains(split_page_id)) {
    return false;
  }

  held_page_locks.insert(new_right_page_id);
  return true;
}

inline void HierarchicalLockManager::MergePageLock(pageid_t retired_left_page_id, pageid_t merged_right_page_id) {
  if (held_page_locks.erase(retired_left_page_id) > 0) {
    held_page_locks.insert(merged_right_page_id);
  }
}

inline auto HierarchicalLockManager::EmptyLocalSet() -> bool {
  return read_locks.empty() && write_locks.empty() && held_page_locks.empty();
}

}  // namespace leanstore::transaction::svcc::inpage
