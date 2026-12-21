#include "transaction/svcc/inpage/page_lock/hierarchical_lock.h"

#include "common/exceptions.h"
#include "transaction/svcc/inpage/page_lock/no_wait_hierarchical_lock.h"
#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

namespace leanstore::transaction::svcc::inpage {

auto HierarchicalLock::Make() -> std::unique_ptr<HierarchicalLock> {
  if (IsNoWait()) {
    return std::make_unique<NoWaitHierarchicalLock>();
  }

  return std::make_unique<WaitDieHierarchicalLock>();
}

auto HierarchicalLock::Make(timestamp_t txn_ts, bool holds_shared) -> std::unique_ptr<HierarchicalLock> {
  if (IsNoWait()) {
    return std::make_unique<NoWaitHierarchicalLock>(txn_ts, holds_shared);
  }

  return std::make_unique<WaitDieHierarchicalLock>(txn_ts, holds_shared);
}

}  // namespace leanstore::transaction::svcc::inpage
