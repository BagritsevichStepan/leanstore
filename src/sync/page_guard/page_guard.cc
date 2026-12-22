#include "sync/page_guard/page_guard.h"
#include "buffer/buffer_manager.h"
#include "leanstore/leanstore.h"
#include "storage/btree/node.h"
#include "storage/page.h"
#include "sync/page_state.h"
#include "transaction/lockable_tuple.h"
#include "transaction/cc_mode.h"
#include "transaction/mvcc/lock_manager.h"
#include "transaction/svcc/inpage/manager/inpage_lock_manager.h"
#include "transaction/svcc/inpage/page_lock_state.h"
#include "transaction/svcc/inpage/page_lock_table.h"

#include <array>
#include <optional>
#include <stdexcept>
#include <type_traits>

namespace leanstore::sync {

using transaction::IsSvccInPageLock;
using transaction::IsolationLevel;
using transaction::LockableTuple;
using transaction::svcc::inpage::IsHierarchicalLocking;
using transaction::svcc::inpage::LockAcquisitionParams;
using transaction::svcc::inpage::LockAcquisitionStatus;
using transaction::svcc::inpage::LockPolicyParams;
using transaction::svcc::inpage::LockScope;
using transaction::svcc::inpage::PageLockState;

inline constexpr u32 MAX_IN_PAGE_LOCK_WAITS = 8;

template <class PageClass>
PageGuard<PageClass>::PageGuard() : PageGuard<PageClass>(nullptr, 0, GuardMode::MOVED) {}

template <class PageClass>
PageGuard<PageClass>::PageGuard(buffer::BufferManager *bm, pageid_t pid, GuardMode mode)
    : buffer_(bm), page_id_(pid), mode_(mode) {}

template <class PageClass>
auto PageGuard<PageClass>::operator->() -> PageClass * {
  if (mode_ == GuardMode::MOVED) { throw leanstore::ex::GenericException("Can't access MOVED PageGuard"); }
  return reinterpret_cast<PageClass *>(buffer_->ToPtr(page_id_));
}

template <class PageClass>
auto PageGuard<PageClass>::Ptr() -> PageClass * {
  if (mode_ == GuardMode::MOVED) { throw leanstore::ex::GenericException("Can't access MOVED PageGuard"); }
  return reinterpret_cast<PageClass *>(buffer_->ToPtr(page_id_));
}

template <class PageClass>
auto PageGuard<PageClass>::Mode() -> GuardMode {
  return mode_;
}

template <class PageClass>
auto PageGuard<PageClass>::PageID() -> pageid_t {
  return page_id_;
}

template <class PageClass>
auto PageGuard<PageClass>::GSN() -> timestamp_t {
  return Ptr()->p_gsn;
}

template <class PageClass>
auto PageGuard<PageClass>::OwnTuple(leng_t tree_id, std::span<u8> key) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning());
  if (FLAGS_txn_mvcc) {
    LOCKABLE_TUPLE_STACK(lockable, key, tree_id);
    return transaction::mvcc::LockManager::OwnTuple(lockable);
  }
  return false;  // SVCC does not use this API
}

template <class PageClass>
void PageGuard<PageClass>::ValidateOrRestart([[maybe_unused]] bool auto_moved) {}

template <class PageClass>
void PageGuard<PageClass>::WaitForInPageLock([[maybe_unused]] wid_t worker_id) {
  UnreachableCode();
}

template <class PageClass>
auto PageGuard<PageClass>::LockInPage(std::span<const InPageLockRequest> requests, std::span<u8> undo_payload,
                                      bool exclusive) -> bool {
  auto lock_state = buffer_->BufferFramePage(page_id_).lock_state.get();

  if (lock_state == nullptr) {
    // Only leaves hold locks: an optimistic traversal read an inner node as a leaf, its validation fails
    ValidateOrRestart(false);
    UnreachableCode();
  }

  auto &txn = TM::active_txn;
  auto *lock_manager = txn.InPageLockManager();

  const LockPolicyParams policy{txn.worker_id, txn.start_ts, exclusive};
  const auto undo_payload_copy = leanstore::transaction::svcc::inpage::InPageLockManager::CopyUndoPayload(undo_payload);

  std::optional<PageLockState::Guard> guard{lock_state->Lock()};
  ValidateOrRestart(false);

  u32 wait_count = 0;

  for (const auto &request : requests) {
    const LockAcquisitionParams params{policy, request.second};

    auto result = lock_manager->TryLock(request.first, page_id_, params, undo_payload_copy, *guard);

    while (result == LockAcquisitionStatus::MUST_WAIT) {
      guard.reset();

      WaitForInPageLock(txn.worker_id);
      lock_manager->AddAwaitedLock(request.first, page_id_, params);

      wait_count++;
      if (wait_count == MAX_IN_PAGE_LOCK_WAITS) {
        return false;
      }

      guard.emplace(lock_state->Lock());
      ValidateOrRestart(false);

      result = lock_manager->TryLock(request.first, page_id_, params, undo_payload_copy, *guard);
    }

    if (result != LockAcquisitionStatus::ACQUIRED) {
      return false;
    }
  }

  return true;
}

template <class PageClass>
auto PageGuard<PageClass>::TryLockShared(leng_t tree_id, std::span<u8> key) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && !IsSvccInPageLock());
  if (txn.iso_level >= transaction::IsolationLevel::SNAPSHOT_ISOLATION) {
    LOCKABLE_TUPLE_STACK(lockable, key, tree_id);
    if (FLAGS_txn_mvcc && transaction::mvcc::LockManager::OwnTuple(lockable)) {
      return true;
    }
    return txn.LockManager()->TryLockShared(txn.start_ts, lockable);
  }
  return true;
}

template <class PageClass>
auto PageGuard<PageClass>::TryLock(leng_t tree_id, timestamp_t tuple_ts, std::span<u8> undo_payload, std::span<u8> key)
  -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && !IsSvccInPageLock());
  if (txn.iso_level >= transaction::IsolationLevel::SNAPSHOT_ISOLATION) {
    LOCKABLE_TUPLE_STACK(lockable, key, tree_id);
    return txn.LockManager()->TryLock(txn.start_ts, tuple_ts, undo_payload, lockable);
  }
  return true;
}

template <class PageClass>
auto PageGuard<PageClass>::LockGapOwnerInPage([[maybe_unused]] leng_t tree_id,
                                              [[maybe_unused]] leng_t pos,
                                              [[maybe_unused]] const LockableTuple *exact_key,
                                              [[maybe_unused]] std::span<u8> undo_payload,
                                              [[maybe_unused]] bool exclusive) -> bool {
  UnreachableCode();
}

template <>
auto PageGuard<storage::BTreeNode>::LockGapOwnerInPage(leng_t tree_id, leng_t pos, const LockableTuple *exact_key,
                                                       std::span<u8> undo_payload, bool exclusive) -> bool {
  auto *node = Ptr();
  const u32 gap_owner_key_len = node->GetFullKeyOrUpperFenceLength(pos);

  if (gap_owner_key_len > storage::BTreeNode::MAX_RECORD_SIZE) {
    ValidateOrRestart(false);
    UnreachableCode();
  }

  LOCKABLE_TUPLE_STACK_RESERVE(gap_owner, gap_owner_key_len, tree_id);
  node->GetFullKeyOrUpperFence(pos, gap_owner_key_len, gap_owner->key);

  const std::array<InPageLockRequest, 2> requests{
    {{gap_owner, LockScope(false, true)}, {exact_key, LockScope(true, true)}}};
  const size_t request_count = (exact_key != nullptr) ? 2 : 1;

  return LockInPage(std::span(requests).first(request_count), undo_payload, exclusive);
}

template <class PageClass>
auto PageGuard<PageClass>::TryLockRead(leng_t tree_id, std::span<u8> key, leng_t pos, bool found) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && IsSvccInPageLock());

  if (txn.iso_level < IsolationLevel::SNAPSHOT_ISOLATION) {
    return true;
  }

  if (IsHierarchicalLocking() || found) {
    LOCKABLE_TUPLE_STACK(lockable, key, tree_id);
    const InPageLockRequest request{lockable, LockScope(true, false)};
    return LockInPage({&request, 1}, {}, false);
  }

  return LockGapOwnerInPage(tree_id, pos, nullptr, {}, false);
}

template <class PageClass>
auto PageGuard<PageClass>::TryLockInsert(leng_t tree_id, std::span<u8> key, leng_t pos) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && IsSvccInPageLock());

  if (txn.iso_level < IsolationLevel::SNAPSHOT_ISOLATION) {
    return true;
  }

  LOCKABLE_TUPLE_STACK(lockable, key, tree_id);

  if (IsHierarchicalLocking()) {
    const InPageLockRequest request{lockable, LockScope(true, false)};
    return LockInPage({&request, 1}, {}, true);
  }

  return LockGapOwnerInPage(tree_id, pos, lockable, {}, true);
}

template <class PageClass>
auto PageGuard<PageClass>::TryLockUpdate(leng_t tree_id, std::span<u8> undo_payload, std::span<u8> key) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && IsSvccInPageLock());

  if (txn.iso_level < IsolationLevel::SNAPSHOT_ISOLATION) {
    return true;
  }

  LOCKABLE_TUPLE_STACK(lockable, key, tree_id);
  const InPageLockRequest request{lockable, LockScope(true, false)};
  return LockInPage({&request, 1}, undo_payload, true);
}

template <class PageClass>
auto PageGuard<PageClass>::TryLockDelete(leng_t tree_id, std::span<u8> undo_payload, std::span<u8> key,
                                         leng_t pos) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && IsSvccInPageLock());

  if (txn.iso_level < IsolationLevel::SNAPSHOT_ISOLATION) {
    return true;
  }

  LOCKABLE_TUPLE_STACK(lockable, key, tree_id);

  if (IsHierarchicalLocking()) {
    const InPageLockRequest request{lockable, LockScope(true, false)};
    return LockInPage({&request, 1}, undo_payload, true);
  }

  return LockGapOwnerInPage(tree_id, pos + 1, lockable, undo_payload, true);
}

template <class PageClass>
auto PageGuard<PageClass>::TryLockScanLeaf(leng_t tree_id) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && IsSvccInPageLock());

  if (!IsHierarchicalLocking() || txn.iso_level < IsolationLevel::SNAPSHOT_ISOLATION) {
    return true;
  }

  LOCKABLE_TUPLE_STACK_RESERVE(lockable, 0, tree_id);
  const InPageLockRequest request{lockable, LockScope(false, true)};
  return LockInPage({&request, 1}, {}, false);
}

template <class PageClass>
auto PageGuard<PageClass>::TryLockScanRecord(leng_t tree_id, std::span<u8> key) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && IsSvccInPageLock());

  if (IsHierarchicalLocking() || txn.iso_level < IsolationLevel::SNAPSHOT_ISOLATION) {
    return true;
  }

  LOCKABLE_TUPLE_STACK(lockable, key, tree_id);
  const InPageLockRequest request{lockable, LockScope(true, true)};
  return LockInPage({&request, 1}, {}, false);
}

template <class PageClass>
auto PageGuard<PageClass>::TryLockScanStop(leng_t tree_id, leng_t pos) -> bool {
  auto &txn = TM::active_txn;
  Ensure(txn.IsRunning() && IsSvccInPageLock());

  if (IsHierarchicalLocking() || txn.iso_level < IsolationLevel::SNAPSHOT_ISOLATION) {
    return true;
  }

  return LockGapOwnerInPage(tree_id, pos, nullptr, {}, false);
}

template <class PageClass>
void PageGuard<PageClass>::DetectGSNDependency() {
  if (FLAGS_wal_enable && !buffer_->IsSystemPage(page_id_)) {
    auto &txn = TM::active_txn;
    Ensure(txn.IsRunning());
    auto &logger = txn.LogWorker();
    auto buffer  = txn.BufferPool();
    if (GSN() > logger.rfa_gsn_flushed &&
        buffer->BufferFramePage(page_id_).last_writer != LeanStore::worker_thread_id) {
      prev_owner_ = buffer->BufferFramePage(page_id_).last_writer;
      prev_gsn_   = GSN();
    }
    logger.SetCurrentGSN(std::max<timestamp_t>(logger.GetCurrentGSN(), GSN()));
  }
}

template <class PageClass>
void PageGuard<PageClass>::AdvanceGSN() {
  if (FLAGS_wal_enable) {
    auto &txn = TM::active_txn;
    Ensure(txn.IsRunning());
    // This transaction should already hold X-lock on this page
    auto &logger = txn.LogWorker();
    auto buffer  = txn.BufferPool();
    //  therefore, it's GSN should not be higher than the local copy of GSN
    Ensure(GSN() <= logger.GetCurrentGSN());
    Ptr()->p_gsn                                  = logger.GetCurrentGSN() + 1;
    buffer->BufferFramePage(page_id_).last_writer = LeanStore::worker_thread_id;
    logger.SetCurrentGSN(std::max<timestamp_t>(logger.GetCurrentGSN(), GSN()));
  }
}

template <class PageClass>
void PageGuard<PageClass>::UpdateDependencyVector() {
  /* prev_gsn_ > 0 means somebody modifies the page */
  if (FLAGS_wal_enable && prev_gsn_ > 0) {
    auto &txn = TM::active_txn;
    Ensure(txn.IsRunning() && prev_owner_ != LeanStore::worker_thread_id &&
           prev_owner_ != std::numeric_limits<wid_t>::max());
    txn.gsn_vector[prev_owner_] = prev_gsn_;
  }
}

template <class PageClass>
void PageGuard<PageClass>::SubmitActiveWalEntry() {
  if (FLAGS_wal_enable) {
    Ensure((TM::active_txn.IsRunning()) && (!TM::active_txn.ReadOnly()));
    TM::active_txn.LogWorker().SubmitActiveLogEntry();
  }
}

template class PageGuard<storage::Page>;
template class PageGuard<storage::MetadataPage>;
template class PageGuard<storage::BTreeNode>;

}  // namespace leanstore::sync
