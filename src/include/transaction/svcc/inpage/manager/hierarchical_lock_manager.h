#pragma once

#include "transaction/svcc/inpage/manager/inpage_lock_manager.h"

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Hierarchical granularity: a transaction holds one mode of the leaf above the locks of its keys.
 */
class HierarchicalLockManager : public InPageLockManager {
 public:
  auto TryLock(const LockableTuple *key, pageid_t page_id, LockAcquisitionParams params,
               std::span<u8> undo_payload, PageLockState::Guard &page_guard) -> LockAcquisitionStatus override;

  void ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                       const ReleaseLockFn &release_lock_cb) override;

  auto SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool override;

  auto EmptyLocalSet() -> bool override;

 private:
  struct HeldWriteLock {
    std::span<const u8> undo_payload;
    pageid_t page_hint;
  };

  using ReadLocks = phmap::flat_hash_map<const LockableTuple *, pageid_t, LockableTuple::HashPtr,
                                         LockableTuple::EqualPtr>;
  using WriteLocks = phmap::flat_hash_map<const LockableTuple *, HeldWriteLock, LockableTuple::HashPtr,
                                          LockableTuple::EqualPtr>;

  auto TryLockPage(pageid_t page_id, LockPolicyParams params,
                   PageLockState::Guard &page_guard) -> LockAcquisitionStatus;

  auto TryLockKey(const LockableTuple *key, size_t hash, ReadLocks::iterator read_lock_it, pageid_t page_id,
                  bool holds_page_lock, LockAcquisitionParams params, std::span<u8> undo_payload,
                  PageLockState::Guard &page_guard) -> LockAcquisitionStatus;

  void AddGrantedLock(const LockableTuple *key, size_t hash, ReadLocks::iterator read_lock_it, pageid_t page_id,
                      bool exclusive, std::span<u8> undo_payload);

  void ReleaseAllPageLocks(timestamp_t txn_ts, wid_t worker_id);

  static thread_local inline ReadLocks read_locks;
  static thread_local inline WriteLocks write_locks;
  static thread_local inline phmap::flat_hash_set<pageid_t> held_page_locks;
  /* The intention of the key this worker waits for is already taken: its retry must not take it again */
  static thread_local inline bool holds_pending_page_lock = false;
};

// Implementation
inline auto HierarchicalLockManager::SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool {
  if (!held_page_locks.contains(split_page_id)) {
    return false;
  }

  held_page_locks.insert(new_right_page_id);
  return true;
}

inline auto HierarchicalLockManager::EmptyLocalSet() -> bool {
  return read_locks.empty() && write_locks.empty() && held_page_locks.empty();
}

}  // namespace leanstore::transaction::svcc::inpage
