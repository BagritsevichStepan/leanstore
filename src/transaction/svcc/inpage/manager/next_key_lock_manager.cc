#include "transaction/svcc/inpage/manager/next_key_lock_manager.h"
#include "leanstore/leanstore.h"
#include "transaction/svcc/inpage/lockable_page.h"

namespace leanstore::transaction::svcc::inpage {

auto NextKeyLockManager::TryLock(const LockableTuple *key, const LockablePage &page,
                                 const LockAcquisitionParams &params, std::span<const u8> undo_payload) -> bool {
  auto &state = GetWorkerLocalState();
  auto &held_keys = state.held_keys;

  const auto page_id = page.GetPageId();

  const auto hash = held_keys.hash(key);
  auto held_key_it = held_keys.find(key, hash);

  const auto held_lock = (held_key_it != held_keys.end()) ? held_key_it->second : HeldKeyLock();
  auto [wanted_lock_scope, upgrade_lock_scope] = held_lock.PrepareWantedAndUpgradeScopes(params);

  const bool needs_undo_copy = held_lock.NeedsUndo(params);
  const auto undo_payload_copy = needs_undo_copy ? state.arena.Copy(undo_payload) : std::span<const u8>();

  if (needs_undo_copy && wanted_lock_scope.IsEmpty()) {
    page.ValidateOrRestart();
  }

  // Every round acquires at least one component of the lock or aborts
  while (!wanted_lock_scope.IsEmpty()) {
    const auto result = page.TryLock().lock_table.TryAcquire(
      {key->key, key->key_len}, {params.policy, wanted_lock_scope}, upgrade_lock_scope);

    if (!result.scope.IsEmpty()) {
      if (held_key_it == held_keys.end()) {
        held_key_it = held_keys.emplace_with_hash(hash, CopyTuple(*key, state.arena), HeldKeyLock()).first;
      }

      held_key_it->second.page_hint = page_id;
      held_key_it->second.AddScope(result.scope, params.policy.exclusive);
    }

    if (result.status == LockAcquisitionStatus::ABORT) {
      return false;
    }

    if (result.status == LockAcquisitionStatus::MUST_WAIT) {
      WaitUntilGranted(params.policy.worker_id);
      page.ValidateOrRestart();
    }

    wanted_lock_scope = wanted_lock_scope.Exclude(result.scope);
  }

  Ensure(held_key_it != held_keys.end());
  held_key_it->second.page_hint = page_id;
  if (needs_undo_copy) {
    held_key_it->second.SetUndo(undo_payload_copy);
  }

  return true;
}

void NextKeyLockManager::ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                                         const ReleaseLockFn &release_lock_cb) {
  auto &state = GetWorkerLocalState();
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

auto NextKeyLockManager::HeldKeyLock::AddScope(LockScope scope, bool is_exclusive) -> void {
  if (is_exclusive) {
    exclusive.Add(scope);
    shared.Remove(scope);
  } else {
    shared.Add(scope);
  }
}

auto NextKeyLockManager::HeldKeyLock::SetUndo(std::span<const u8> payload) -> void {
  undo_payload = payload;
  has_undo = true;
}

}  // namespace leanstore::transaction::svcc::inpage
