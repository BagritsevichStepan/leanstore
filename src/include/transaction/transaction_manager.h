#pragma once

#include "buffer/buffer_manager.h"
#include "leanstore/kv_interface.h"
#include "recovery/log_manager.h"
#include "transaction/svcc/inline_lock_manager.h"
#include "transaction/transaction.h"

#include <atomic>
#include <vector>

namespace leanstore::transaction {

/* Takes a whole cache line: every transaction writes it, its neighbours would be slow to read */
struct alignas(64) GlobalClock : public std::atomic<timestamp_t> {
  using std::atomic<timestamp_t>::atomic;
};

class TransactionManager {
 public:
  static thread_local timestamp_t previous_completed_time;
  inline static GlobalClock global_clock{1};  // Valid timestamp always >= 1

  TransactionManager(buffer::BufferManager *buffer_manager, recovery::LogManager *log_manager);

  static auto ParseIsolationLevel(const std::string &str) -> IsolationLevel;

  void StartTransaction(Transaction::Type next_tx_type, timestamp_t next_tx_arrival_time = 0,
                        IsolationLevel next_tx_isolation_level = ParseIsolationLevel(FLAGS_txn_default_isolation_level),
                        Transaction::Mode next_tx_mode         = Transaction::Mode::OLTP,
                        timestamp_t fixed_start_ts = 0);
  void CommitTransaction();
  void AbortTransaction();

  template <class T>
  static void DurableCommit(T &txn, timestamp_t queue_phase_start);

 private:
  friend class LeanStore;
  friend class Transaction;
  void QueueTransaction(Transaction &txn);
  
  auto EmptyLockManagerLocalSet() -> bool;

  buffer::BufferManager *buffer_;
  recovery::LogManager *log_manager_;
  std::unique_ptr<svcc::InlineLockManager> inline_lock_manager_;
};

}  // namespace leanstore::transaction