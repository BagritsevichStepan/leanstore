#pragma once

#include "transaction/svcc/inpage/manager/inpage_lock_manager.h"

#include <utility>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Next-key granularity: a key locks its own value and the range below it, the page itself is not locked.
 */
class NextKeyLockManager : public InPageLockManager {
 public:
  auto TryLock(const LockableTuple *key, pageid_t page_id, LockAcquisitionParams params,
               std::span<const u8> undo_payload,
               PageLockState::Guard &page_guard) -> LockAcquisitionStatus override;

  void AddAwaitedLock(const LockableTuple *key, pageid_t page_id, LockAcquisitionParams params) override;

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
    bool has_undo;

    auto PrepareWantedAndUpgradeScopes(LockAcquisitionParams params) const -> std::pair<LockScope, LockScope>;
  };

  using HeldKeys = phmap::flat_hash_map<const LockableTuple *, HeldKeyLock, LockableTuple::HashPtr,
                                        LockableTuple::EqualPtr>;

  auto InsertHeldKey(const LockableTuple *key, size_t hash) -> HeldKeys::iterator;

  void AddGrantedLock(HeldKeys::iterator held_key_it, pageid_t page_id, LockScope granted_lock_scope,
                      bool exclusive);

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
