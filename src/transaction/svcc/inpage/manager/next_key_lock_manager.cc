#include "transaction/svcc/inpage/manager/next_key_lock_manager.h"
#include "common/exceptions.h"
#include "leanstore/leanstore.h"

namespace leanstore::transaction::svcc::inpage {

auto NextKeyLockManager::TryLockOrWait(const LockableTuple *key, pageid_t page_id,
                                       const LockAcquisitionParams &params, std::span<const u8> undo_payload,
                                       PageLockState &lock_state,
                                       const ValidatePageFn &validate_page) -> LockAcquisitionStatus {
  auto &state = GetLocalState();
  auto &held_keys = state.held_keys;

  const auto hash = held_keys.hash(key);
  auto held_key_it = held_keys.find(key, hash);
  const auto held_lock = (held_key_it != held_keys.end()) ? held_key_it->second : HeldKeyLock();

  const auto [wanted_lock_scope, upgrade_lock_scope] = held_lock.PrepareWantedAndUpgradeScopes(params);

  const bool needs_undo = held_lock.NeedsUndo(params);
  const auto undo_payload_copy = needs_undo ? state.arena.Copy(undo_payload) : std::span<const u8>();

  LockAcquisitionResult result{LockAcquisitionStatus::ACQUIRED, LockScope()};

  if (!wanted_lock_scope.IsEmpty()) {
    bool is_page_valid;
    {
      auto table_guard = lock_state.LockTable({key->key, key->key_len});
      is_page_valid = validate_page();
      if (is_page_valid) {
        result = table_guard.lock_table.TryAcquire({key->key, key->key_len}, {params.policy, wanted_lock_scope},
                                                   upgrade_lock_scope);
      }
    }

    if (!is_page_valid) {
      throw sync::RestartException();
    }

    if (result.status == LockAcquisitionStatus::MUST_WAIT) {
      WaitUntilGranted(params.policy.worker_id);
    }

    if (result.scope.IsEmpty()) {
      return result.status;
    }

    if (held_key_it == held_keys.end()) {
      held_key_it = held_keys.emplace_with_hash(hash, CopyTuple(*key, state.arena), HeldKeyLock()).first;
    }
  } else if (needs_undo) {
    // The lock was granted after a wait
    if (!validate_page()) {
      throw sync::RestartException();
    }
  }

  auto &held_key_lock = held_key_it->second;
  held_key_lock.page_hint = page_id;

  if (params.policy.exclusive) {
    held_key_lock.exclusive.Add(result.scope);
    held_key_lock.shared.Remove(result.scope);
  } else {
    held_key_lock.shared.Add(result.scope);
  }

  if (needs_undo && result.status == LockAcquisitionStatus::ACQUIRED) {
    held_key_lock.undo_payload = undo_payload_copy;
    held_key_lock.has_undo = true;
  }

  return result.status;
}

void NextKeyLockManager::ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                                         const ReleaseLockFn &release_lock_cb) {
  auto &state = GetLocalState();
  auto &held_keys = state.held_keys;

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

  state.arena.Reset();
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

auto NextKeyLockManager::HeldKeyLock::NeedsUndo(const LockAcquisitionParams &params) const -> bool {
  return params.policy.exclusive && params.scope.CoversExactKey() && !has_undo;
}

auto NextKeyLockManager::GetLocalState() -> LocalState & {
  return local_states_[LeanStore::worker_thread_id];
}

}  // namespace leanstore::transaction::svcc::inpage
