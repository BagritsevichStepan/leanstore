#include "transaction/svcc/inpage/manager/next_key_lock_manager.h"

namespace leanstore::transaction::svcc::inpage {

namespace {

auto PrepareWantedAndUpgradeScopes(LockScope held_shared, LockScope held_exclusive,
                                   LockAcquisitionParams params) -> std::pair<LockScope, LockScope> {
  const bool exclusive = params.policy.exclusive;

  auto covered_lock_scope = held_exclusive;
  if (!exclusive) {
    covered_lock_scope.Add(held_shared);
  }

  const auto wanted_lock_scope = params.scope.Exclude(covered_lock_scope);
  const auto upgrade_lock_scope = exclusive ? wanted_lock_scope.Intersect(held_shared) : LockScope();

  return {wanted_lock_scope, upgrade_lock_scope};
}

}  // namespace

auto NextKeyLockManager::TryLock(const LockableTuple *key, pageid_t page_id, LockAcquisitionParams params,
                                 std::span<u8> undo_payload, PageLockState::Guard &page_guard)
  -> LockAcquisitionStatus {
  const auto hash = held_keys.hash(key);
  auto held_key_it = held_keys.find(key, hash);
  const auto held_lock = (held_key_it != held_keys.end()) ? held_key_it->second : HeldKeyLock();

  const auto [wanted_lock_scope, upgrade_lock_scope] =
    PrepareWantedAndUpgradeScopes(held_lock.shared, held_lock.exclusive, params);

  if (wanted_lock_scope.IsEmpty()) {
    Ensure(held_key_it != held_keys.end());
    held_key_it->second.page_hint = page_id;
    return LockAcquisitionStatus::ACQUIRED;
  }

  PageLockTable *lock_table =
    page_guard.TryLockPage({PageLockMode::NONE, params.policy.worker_id, params.policy.txn_ts}).second;
  Ensure(lock_table != nullptr);

  const auto result =
    lock_table->TryAcquire({key->key, key->key_len}, {params.policy, wanted_lock_scope}, upgrade_lock_scope);

  if (result.scope.IsEmpty()) {
    return result.status;
  }

  AddGrantedLock(held_key_it, key, hash, page_id, params.policy.exclusive, result.scope, undo_payload);

  return result.status;
}

void NextKeyLockManager::ReleaseAllLocks(timestamp_t txn_ts, [[maybe_unused]] wid_t worker_id,
                                         const UndoFn &undo_cb, const ReleaseLockFn &release_lock_cb) {
  for (const auto &[key, held_lock] : held_keys) {
    if (held_lock.exclusive.CoversExactKey()) {
      undo_cb(key, held_lock.undo_payload);
    }
  }

  for (const auto &[key, held_lock] : held_keys) {
    if (!held_lock.shared.IsEmpty()) {
      WakeWaiters(release_lock_cb(txn_ts, key, held_lock.page_hint, false, held_lock.shared));
    }

    if (!held_lock.exclusive.IsEmpty()) {
      WakeWaiters(release_lock_cb(txn_ts, key, held_lock.page_hint, true, held_lock.exclusive));
    }
  }

  if (held_keys.capacity() > MAX_IDLE_CAPACITY) {
    HeldKeys().swap(held_keys);
  } else {
    held_keys.clear();
  }

  arena.Reset();
}

void NextKeyLockManager::AddGrantedLock(HeldKeys::iterator held_key_it, const LockableTuple *key, size_t hash,
                                        pageid_t page_id, bool exclusive, LockScope granted_lock_scope,
                                        std::span<u8> undo_payload) {
  if (held_key_it == held_keys.end()) {
    held_key_it = held_keys.emplace_with_hash(hash, CopyTuple(*key), HeldKeyLock()).first;
  }

  auto &entry = held_key_it->second;
  entry.page_hint = page_id;

  if (!exclusive) {
    entry.shared.Add(granted_lock_scope);
    return;
  }

  entry.exclusive.Add(granted_lock_scope);
  entry.shared.Remove(granted_lock_scope);

  if (granted_lock_scope.CoversExactKey()) {
    entry.undo_payload = arena.Copy(undo_payload);
  }
}

}  // namespace leanstore::transaction::svcc::inpage
