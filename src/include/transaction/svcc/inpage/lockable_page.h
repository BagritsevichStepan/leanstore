#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "storage/btree/node.h"
#include "sync/page_guard/page_guard.h"
#include "transaction/svcc/inpage/page_lock_state.h"

namespace leanstore::transaction::svcc::inpage {

class LockablePage {
 public:
  LockablePage(sync::PageGuard<storage::BTreeNode> &page_guard, PageLockState &lock_state);

  auto GetPageId() const -> pageid_t;

  auto TryLock() const -> PageLockState::Guard;
  void ValidateOrRestart() const;

 private:
  sync::PageGuard<storage::BTreeNode> &page_guard_;
  PageLockState &lock_state_;
};

// Implementation
inline LockablePage::LockablePage(sync::PageGuard<storage::BTreeNode> &page_guard, PageLockState &lock_state)
    : page_guard_(page_guard), lock_state_(lock_state) {}

inline auto LockablePage::GetPageId() const -> pageid_t {
  return page_guard_.PageID();
}

inline auto LockablePage::TryLock() const -> PageLockState::Guard {
  {
    auto guard = lock_state_.Lock();
    if (page_guard_.Validate()) {
      return guard;
    }
  }

  throw sync::RestartException();
}

inline void LockablePage::ValidateOrRestart() const {
  page_guard_.ValidateOrRestart(false);
}

}  // namespace leanstore::transaction::svcc::inpage
