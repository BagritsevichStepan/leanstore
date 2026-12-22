#pragma once

#include "common/typedefs.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"

#include <memory>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief The lock of a page under hierarchical granularity
 */
class HierarchicalLock {
 public:
  static auto Make() -> std::unique_ptr<HierarchicalLock>;
  static auto Make(timestamp_t txn_ts, bool holds_shared) -> std::unique_ptr<HierarchicalLock>;

  HierarchicalLock() = default;
  virtual ~HierarchicalLock() = default;

  HierarchicalLock(const HierarchicalLock &) = delete;
  auto operator=(const HierarchicalLock &) -> HierarchicalLock & = delete;

  virtual auto TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus = 0;
  virtual auto Release(PageLockReleaseParams params) -> std::vector<wid_t> = 0;

  virtual auto HasForeignCoarseLock(timestamp_t txn_ts, bool own_shared) const -> bool = 0;
  virtual auto GetWaiters() const -> std::vector<wid_t> = 0;

  auto CanMergeInto(const HierarchicalLock &right, PageLockMergeParams params) const -> bool;
  virtual auto MergeInto(HierarchicalLock &right) -> std::vector<wid_t> = 0;

  template <class LockState>
  void AddIntentionsOfKeyLock(const LockState &key_lock);

 protected:
  virtual auto HasForeignIntentionExclusiveLock(timestamp_t txn_ts, wid_t worker_id) const -> bool = 0;
};

}  // namespace leanstore::transaction::svcc::inpage
