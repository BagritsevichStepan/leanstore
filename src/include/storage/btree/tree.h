#pragma once

#include "buffer/buffer_manager.h"
#include "common/typedefs.h"
#include "leanstore/kv_interface.h"
#include "storage/btree/node.h"
#include "storage/btree/wal.h"
#include "storage/page.h"
#include "sync/page_guard/exclusive_guard.h"
#include "sync/page_guard/optimistic_guard.h"
#include "sync/page_guard/shared_guard.h"
#include "transaction/svcc/inline_lock_manager.h"

#include <cstring>
#include <functional>
#include <span>
#include <utility>

namespace leanstore::storage {

class BTree : public KVInterface {
 public:
  BTree(buffer::BufferManager *buffer_pool, u32 tree_slot);
  ~BTree() override = default;

  /* BTree config*/
  void SetComparisonOperator(ComparisonLambda cmp) override;

  /* All BTree operators */
  // -------------------------------------------------------------------------------------
  /* Public APIs for external use */
  auto LookUp(std::span<u8> key, const AccessPayloadFunc &read_cb) -> OpResult override;
  auto Insert(std::span<u8> key, std::span<const u8> payload) -> OpResult override;
  auto Remove(std::span<u8> key) -> OpResult override;
  auto Upsert(std::span<u8> key, std::span<const u8> payload) -> OpResult;
  auto Update(std::span<u8> key, std::span<const u8> payload, const AccessPayloadFunc &func) -> OpResult override;
  auto UpdateInPlace(std::span<u8> key, const ModifyPayloadFunc &func, FixedSizeDelta *delta) -> OpResult override;
  auto ScanAscending(std::span<u8> key, const AccessRecordFunc &fn) -> OpResult override;
  auto ScanDescending(std::span<u8> key, const AccessRecordFunc &fn) -> OpResult override;
  auto CountEntries() -> u64 override;
  auto SizeInMB() -> float override;
  auto LookUpBlob(std::span<const u8> blob_key, const ComparisonLambda &cmp, const AccessPayloadFunc &read_cb)
    -> bool override;

  // -------------------------------------------------------------------------------------
  /* APIs for use within LeanStore */
  auto IsNotEmpty() -> bool;
  auto CountPages() -> u64;

  auto EraseRecord(std::span<u8> key) -> OpResult;
  void RestoreRecord(std::span<u8> key, transaction::svcc::HeldLock &held_lock);
  void ReleaseLock(std::span<u8> key, transaction::svcc::HeldLock &held_lock);

 private:
  /* Iterate all pages utilities */
  auto IterateAllNodes(sync::OptimisticGuard<BTreeNode> &node, const std::function<u64(BTreeNode &)> &inner_fn,
                       const std::function<u64(BTreeNode &)> &leaf_fn) -> u64;
  auto IterateUntils(sync::OptimisticGuard<BTreeNode> &node, const std::function<bool(BTreeNode &)> &inner_fn,
                     const std::function<bool(BTreeNode &)> &leaf_fn) -> bool;

  /* Find Leaf Node storing the key */
  auto FindLeafOptimisticWithParent(std::span<u8> key)
    -> std::pair<sync::OptimisticGuard<BTreeNode>, sync::OptimisticGuard<BTreeNode>>;
  auto FindLeafOptimistic(std::span<u8> key) -> sync::OptimisticGuard<BTreeNode>;

  auto NeedsLocks() const -> bool;
  auto TryLockRead(sync::OptimisticGuard<BTreeNode> &node, std::span<u8> key, leng_t pos, bool found,
                   transaction::svcc::HeldLock *held_lock) -> bool;
  auto GetHeldLock(std::span<u8> key) -> transaction::svcc::HeldLock *;
  auto TryLockExclusive(sync::ExclusiveGuard<BTreeNode> &node, leng_t pos, transaction::svcc::HeldLock *held_lock)
    -> bool;
  auto TryLockExclusiveEarly(sync::OptimisticGuard<BTreeNode> &node, leng_t pos,
                             transaction::svcc::HeldLock *held_lock) -> bool;
  auto IsLockedByOther(sync::OptimisticGuard<BTreeNode> &node, std::span<u8> key, leng_t pos) -> bool;
  void LockLeaf(pageid_t leaf_id);
  auto IsLeafLockedByOther(pageid_t leaf_id) -> bool;
  void ReleaseLockInLeaf(sync::SharedGuard<BTreeNode> &leaf, std::span<u8> key, leng_t pos,
                         transaction::svcc::HeldLock &held_lock);

  /* Split/Merge utilities */
  void TrySplit(sync::ExclusiveGuard<BTreeNode> &&parent, sync::ExclusiveGuard<BTreeNode> &&node);
  void EnsureSpaceForSplit(BTreeNode *to_split, std::span<u8> key);
  void TryMerge(sync::ExclusiveGuard<BTreeNode> &&parent, sync::ExclusiveGuard<BTreeNode> &&left,
                sync::ExclusiveGuard<BTreeNode> &&right, leng_t left_pos);
  void EnsureUnderfullInnersForMerge(BTreeNode *to_merge, std::span<u8> rep_key);

  /* Insert/Update utilities */
  auto InsertIntoLeaf(sync::OptimisticGuard<BTreeNode> &parent, sync::OptimisticGuard<BTreeNode> &node,
                      std::span<u8> key, std::span<const u8> payload, transaction::svcc::HeldLock *held_lock,
                      u32 absent_key_index) -> OpResult;
  auto UpdateLeafEntry(sync::OptimisticGuard<BTreeNode> &parent, sync::OptimisticGuard<BTreeNode> &node, u16 slot_id,
                       std::span<u8> key, std::span<const u8> payload, const AccessPayloadFunc &func,
                       transaction::svcc::HeldLock *held_lock) -> OpResult;

  /* Access record utility for scan */
  auto AccessRecord(sync::OptimisticGuard<BTreeNode> &node, u64 pos, const AccessRecordFunc &fn) -> OpResult;

  /* Core properties */
  buffer::BufferManager *buffer_;
  leng_t metadata_slotid_;

  /* Comparison properties */
  ComparisonLambda cmp_lambda_{ComparisonOperator::MEMCMP, std::memcmp};
};

}  // namespace leanstore::storage