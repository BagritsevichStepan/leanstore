#pragma once

#include "common/typedefs.h"
#include "leanstore/config.h"

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief The result of a lock acquisition attempt.
 */
enum class LockAcquisitionStatus : u8 {
  ACQUIRED,
  ABORT,
  MUST_WAIT,
};

/**
 * @brief Returns true if the lock policy is No-Wait
 */
inline auto IsNoWait() -> bool {
  static const bool is_no_wait = FLAGS_txn_inpage_lock_policy == "nowait";
  return is_no_wait;
}

/**
 * @brief Returns true if the lock policy is Wait-Die
 */
inline auto IsWaitDie() -> bool {
  static const bool is_wait_die = FLAGS_txn_inpage_lock_policy == "waitdie";
  return is_wait_die;
}

/**
 * @brief Lock parameters that are used to acquire a lock
 */
struct LockPolicyParams {
  wid_t worker_id;
  timestamp_t txn_ts;
  bool exclusive;
};

}  // namespace leanstore::transaction::svcc::inpage
