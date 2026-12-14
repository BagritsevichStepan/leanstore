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

  auto TryLockPage(leng_t tree_id, pageid_t page_id, PageLockMode held_page_lock, LockAcquisitionParams params,
                   PageLockState::Guard &page_guard) -> LockAcquisitionStatus;

  auto TryLockKey(const LockableTuple *key, pageid_t page_id, size_t hash, PageLockMode held_page_lock,
                  ReadLocks::iterator read_lock_it, LockAcquisitionParams params, std::span<u8> undo_payload,
                  PageLockState::Guard &page_guard) -> LockAcquisitionStatus;

  auto MakeCoarsePageLockParams(leng_t tree_id, PageLockMode wanted_page_lock, PageLockMode held_page_lock,
                                LockPolicyParams policy, PageLockState::Guard &page_guard) -> PageLockParams;

  void ReleaseAllPageLocks(timestamp_t txn_ts);

  void AddGrantedLock(ReadLocks::iterator read_lock_it, const LockableTuple *key, size_t hash, pageid_t page_id,
                      bool exclusive, std::span<u8> undo_payload);

  static thread_local inline bool holds_pending_page_lock{false};
  static thread_local inline ReadLocks read_locks;
  static thread_local inline WriteLocks write_locks;
  static thread_local inline phmap::flat_hash_map<pageid_t, PageLockMode> held_page_locks;
};

// Implementation
inline auto HierarchicalLockManager::EmptyLocalSet() -> bool {
  return read_locks.empty() && write_locks.empty() && held_page_locks.empty();
}

}  // namespace leanstore::transaction::svcc::inpage
