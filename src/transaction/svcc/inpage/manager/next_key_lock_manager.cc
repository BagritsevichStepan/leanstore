#include "transaction/svcc/inpage/manager/next_key_lock_manager.h"

namespace leanstore::transaction::svcc::inpage {

auto NextKeyLockManager::TryLock(const LockableTuple *key, pageid_t page_id, const LockAcquisitionParams &params,
                                 std::span<const u8> undo_payload, PageLockState::Guard &page_guard)
  -> LockAcquisitionStatus {
  auto &held_keys = NextKeyLockManager::held_keys;

  const auto hash = held_keys.hash(key);
  auto held_key_it = held_keys.find(key, hash);
  const auto held_lock = (held_key_it != held_keys.end()) ? held_key_it->second : HeldKeyLock();

  const auto [wanted_lock_scope, upgrade_lock_scope] = held_lock.PrepareWantedAndUpgradeScopes(params);

  if (!wanted_lock_scope.IsEmpty()) {
    const auto result = page_guard.lock_table.TryAcquire({key->key, key->key_len}, {params.policy, wanted_lock_scope},
                                                         upgrade_lock_scope);

    if (!result.scope.IsEmpty()) {
      if (held_key_it == held_keys.end()) {
        held_key_it = InsertHeldKey(key, hash);
      }

      AddGrantedLock(held_key_it, page_id, result.scope, params.policy.exclusive);
    }

    if (result.status != LockAcquisitionStatus::ACQUIRED) {
      return result.status;
    }
  }

  Ensure(held_key_it != held_keys.end());

  auto &held_key_lock = held_key_it->second;
  held_key_lock.page_hint = page_id;

  if (params.policy.exclusive && params.scope.CoversExactKey() && !held_key_lock.has_undo) {
    held_key_lock.undo_payload = undo_payload;
    held_key_lock.has_undo = true;
  }

  return LockAcquisitionStatus::ACQUIRED;
}

void NextKeyLockManager::AddAwaitedLock(const LockableTuple *key, pageid_t page_id,
                                        const LockAcquisitionParams &params) {
  const auto hash = held_keys.hash(key);
  auto held_key_it = held_keys.find(key, hash);

  if (held_key_it == held_keys.end()) {
    held_key_it = InsertHeldKey(key, hash);
  }

  const bool awaits_range = held_key_it->second.PrepareWantedAndUpgradeScopes(params).first.CoversRange();

  AddGrantedLock(held_key_it, page_id, LockScope(!awaits_range, awaits_range), params.policy.exclusive);
}

void NextKeyLockManager::ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                                         const ReleaseLockFn &release_lock_cb) {
  for (const auto &[key, held_lock] : held_keys) {
    if (held_lock.has_undo) {
      undo_cb(key, held_lock.undo_payload);
    }
  }

  for (const auto &[key, held_lock] : held_keys) {
    if (!held_lock.shared.IsEmpty()) {
      WakeWaiters(release_lock_cb(key, held_lock.page_hint, {{worker_id, txn_ts, false}, held_lock.shared}));
    }

    if (!held_lock.exclusive.IsEmpty()) {
      WakeWaiters(release_lock_cb(key, held_lock.page_hint, {{worker_id, txn_ts, true}, held_lock.exclusive}));
    }
  }

  if (held_keys.capacity() > MAX_IDLE_CAPACITY) {
    HeldKeys().swap(held_keys);
  } else {
    held_keys.clear();
  }

  arena.Reset();
}

auto NextKeyLockManager::InsertHeldKey(const LockableTuple *key, size_t hash) -> HeldKeys::iterator {
  return held_keys.emplace_with_hash(hash, CopyTuple(*key), HeldKeyLock()).first;
}

void NextKeyLockManager::AddGrantedLock(HeldKeys::iterator held_key_it, pageid_t page_id,
                                        LockScope granted_lock_scope, bool exclusive) {
  auto &entry = held_key_it->second;
  entry.page_hint = page_id;

  if (!exclusive) {
    entry.shared.Add(granted_lock_scope);
    return;
  }

  entry.exclusive.Add(granted_lock_scope);
  entry.shared.Remove(granted_lock_scope);
}

auto NextKeyLockManager::HeldKeyLock::PrepareWantedAndUpgradeScopes(const LockAcquisitionParams &params) const
  -> std::pair<LockScope, LockScope> {
  const bool wants_exclusive = params.policy.exclusive;

  auto covered_lock_scope = exclusive;
  if (!wants_exclusive) {
    covered_lock_scope.Add(shared);
  }

  const auto wanted_lock_scope = params.scope.Exclude(covered_lock_scope);
  const auto upgrade_lock_scope = wants_exclusive ? wanted_lock_scope.Intersect(shared) : LockScope();

  return {wanted_lock_scope, upgrade_lock_scope};
}

}  // namespace leanstore::transaction::svcc::inpage
