#pragma once

#include "transaction/svcc/inpage/manager/inpage_lock_manager.h"

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Next-key granularity: a key locks its own value and the range below it, the page itself is not locked.
 */
class NextKeyLockManager : public InPageLockManager {
 public:
  auto TryLock(const LockableTuple *key, pageid_t page_id, LockAcquisitionParams params,
               std::span<u8> undo_payload, PageLockState::Guard &page_guard) -> LockAcquisitionStatus override;

  void ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                       const ReleaseLockFn &release_lock_cb) override;

  auto SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool override;

  auto EmptyLocalSet() -> bool override;

 private:
  struct HeldKeyLock {
    std::span<const u8> undo_payload;
    pageid_t page_hint;
    LockScope shared;
    LockScope exclusive;
  };

  using HeldKeys = phmap::flat_hash_map<const LockableTuple *, HeldKeyLock, LockableTuple::HashPtr,
                                        LockableTuple::EqualPtr>;

  void AddGrantedLock(HeldKeys::iterator held_key_it, const LockableTuple *key, size_t hash, pageid_t page_id,
                      bool exclusive, LockScope granted_lock_scope, std::span<u8> undo_payload);

  static thread_local inline HeldKeys held_keys;
};

// Implementation
inline auto NextKeyLockManager::SplitPageLock([[maybe_unused]] pageid_t split_page_id,
                                              [[maybe_unused]] pageid_t new_right_page_id) -> bool {
  return false;
}

inline auto NextKeyLockManager::EmptyLocalSet() -> bool {
  return held_keys.empty();
}

}  // namespace leanstore::transaction::svcc::inpage
