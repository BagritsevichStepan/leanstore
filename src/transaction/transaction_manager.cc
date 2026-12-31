#include "transaction/transaction_manager.h"
#include "common/exceptions.h"
#include "common/rand.h"
#include "leanstore/config.h"
#include "leanstore/env.h"
#include "leanstore/leanstore.h"
#include "leanstore/statistics.h"
#include "recovery/log_entry.h"
#include "storage/btree/tree.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/manager/hierarchical_lock_manager.h"

#include "share_headers/time.h"

using LogManager = leanstore::recovery::LogManager;
using LogEntry   = leanstore::recovery::LogEntry;
using DataEntry  = leanstore::recovery::DataEntry;

namespace leanstore::transaction {

namespace {

/* SVCC in-page locking: the lock lives in the leaf covering the key (or in the EvictedLockStore) */
auto ReleaseInPageLock(const LockableTuple *tuple, pageid_t leaf_hint,
                       const svcc::inpage::LockPolicyParams &params) -> std::vector<wid_t> {
  auto index = reinterpret_cast<storage::BTree *>(catalog[tuple->tree_id]);
  return index->ReleaseInPageLock({tuple->key, tuple->key_len}, leaf_hint, params);
}

/* Undo a write: re-install the previous payload, or remove the key if it did not exist */
void UndoWrite(const LockableTuple *tuple, std::span<const u8> payload) {
  auto index = reinterpret_cast<storage::BTree *>(catalog[tuple->tree_id]);
  const std::span<u8> key{const_cast<u8 *>(tuple->key), tuple->key_len};

  if (payload.empty()) {
    [[maybe_unused]] const auto result = index->Remove(key, true);
    Ensure(result == OpResult::OK || result == OpResult::NOT_FOUND);
    return;
  }

  [[maybe_unused]] const auto result = index->Upsert(key, payload, true);
  Ensure(result == OpResult::OK);
}

} // namespace

thread_local timestamp_t TransactionManager::previous_completed_time = 0;

TransactionManager::TransactionManager(buffer::BufferManager *buffer_manager, LogManager *log_manager)
    : buffer_(buffer_manager),
      log_manager_(log_manager),
      inpage_lock_manager_(std::make_unique<svcc::inpage::HierarchicalLockManager>()) {
  Ensure(svcc::inpage::IsNoWait() || svcc::inpage::IsWaitDie());
}

TransactionManager::~TransactionManager() = default;

auto TransactionManager::ParseIsolationLevel(const std::string &str) -> IsolationLevel {
  if (str == "ser") { return IsolationLevel::SERIALIZABLE; }
  if (str == "si") { return IsolationLevel::SNAPSHOT_ISOLATION; }
  Ensure(str == "ru");
  return IsolationLevel::READ_UNCOMMITTED;
}

void TransactionManager::StartTransaction(Transaction::Type next_tx_type, timestamp_t next_tx_arrival_time,
                                          IsolationLevel next_tx_isolation_level, Transaction::Mode next_tx_mode,
                                          timestamp_t fixed_start_ts) {
  auto &txn = Transaction::active_txn;
  Ensure(!txn.IsRunning());
  const timestamp_t start_ts = (fixed_start_ts > 0) ? fixed_start_ts : global_clock++;
  txn.Initialize(this, start_ts, next_tx_type, next_tx_isolation_level, next_tx_mode);
  if (FLAGS_txn_debug) {
    txn.stats.start        = tsctime::ReadTSC();
    txn.stats.arrival_time = (next_tx_arrival_time > 0) ? next_tx_arrival_time : txn.stats.start;
    assert(next_tx_arrival_time <= txn.stats.start);
    statistics::worker_idle_ns[LeanStore::worker_thread_id][Rand(SAMPLING_SIZE)] =
      txn.stats.arrival_time - previous_completed_time;
  }
  // Propagate WAL-related run-time context for this active transaction
  auto &logger          = log_manager_->LocalLogWorker();
  const auto sync_point = LogManager::global_sync_to_this_gsn.load();
  if (sync_point > logger.GetCurrentGSN()) {
    logger.SetCurrentGSN(sync_point);
    logger.PublicLocalGSN();
  }

  logger.rfa_gsn_flushed = LogManager::global_min_gsn_flushed.load();
}

void TransactionManager::CommitTransaction() {
  auto &logger = log_manager_->LocalLogWorker();
  auto &txn    = Transaction::active_txn;
  Ensure(txn.state == Transaction::State::STARTED);

  // Assign timestamp and Release locks according to Concurrency Control
  txn.commit_ts = global_clock++;
  if (txn.iso_level > IsolationLevel::READ_UNCOMMITTED) {
    inpage_lock_manager_->ReleaseAllLocks(txn.start_ts, txn.worker_id,
                                          [](const LockableTuple *, std::span<const u8>) {}, ReleaseInPageLock);
    assert(inpage_lock_manager_->EmptyLocalSet());
  }

  // Update transactional context of current txn
  txn.state = Transaction::State::READY_TO_COMMIT;
  if (FLAGS_txn_debug) {
    txn.stats.precommit     = tsctime::ReadTSC();
    previous_completed_time = txn.stats.precommit;
  }

  // Append txn object to the pre-commit queue
  if (FLAGS_wal_enable) {
    // Insert commit log entry to WAL
    txn.MarkAsWrite();
    auto &entry        = logger.ReserveLogCommitEntry(txn.SerializedVectorSize());
    entry.vector_size  = txn.gsn_vector.size();
    auto should_commit = logger.SubmitActiveLogEntry();

    // Push the txn to the pre-commit queue
    QueueTransaction(txn);

    // Try to trigger group commit directly within the worker
    if (should_commit || (FLAGS_wal_force_log_flush && (Rand(BitLength(FLAGS_worker_count + 1)) == 0))) {
      log_manager_->TriggerGroupCommit(LeanStore::worker_thread_id / FLAGS_txn_commit_group_size);
    }
  }

  // If log is disabled, update the statistics manually
  if (!FLAGS_wal_enable) {
    DurableCommit(txn, txn.stats.precommit);
    if (start_profiling) { statistics::precommited_txn[LeanStore::worker_thread_id] += 1; }
  }
}

void TransactionManager::AbortTransaction() {
  auto &txn    = Transaction::active_txn;
  auto &logger = log_manager_->LocalLogWorker();
  Ensure(txn.IsRunning());

  // Iterate through lock_manager.write_set_ and re-install undo payload
  // If the undo payload is empty -> prev version does not exist, call tree delete
  // Otherwise, call tree update
  txn.commit_ts = global_clock++;
  if (txn.iso_level > IsolationLevel::READ_UNCOMMITTED) {
    inpage_lock_manager_->ReleaseAllLocks(txn.start_ts, txn.worker_id, UndoWrite, ReleaseInPageLock);
  }
  assert(inpage_lock_manager_->EmptyLocalSet());

  // TODO(XXX): To fully support recovery, need to generate CLRs (compensation log record) here
  // before generating TX_ABORT log entry

  // Now, mark the transaction as aborted
  txn.state = Transaction::State::ABORTED;
  if (FLAGS_txn_debug) {
    txn.stats.precommit     = tsctime::ReadTSC();
    previous_completed_time = txn.stats.precommit;
  }

  // Append txn object to the pre-commit queue
  if (FLAGS_wal_enable) {
    // Insert abort log entry to WAL
    txn.MarkAsWrite();
    auto &entry        = logger.ReserveLogCommitEntry(txn.SerializedVectorSize());
    entry.vector_size  = txn.gsn_vector.size();
    entry.type         = LogEntry::Type::TX_ABORT;
    auto should_commit = logger.SubmitActiveLogEntry();

    // Push the txn to the pre-commit queue
    QueueTransaction(txn);

    // Try to trigger group commit directly within the worker
    if (should_commit || (FLAGS_wal_force_log_flush && (Rand(BitLength(FLAGS_worker_count + 1)) == 0))) {
      log_manager_->TriggerGroupCommit(LeanStore::worker_thread_id / FLAGS_txn_commit_group_size);
    }
  }

  if (!FLAGS_wal_enable) {
    if (start_profiling) {
      statistics::precommited_txn[LeanStore::worker_thread_id] += 1;
      statistics::aborted_txn[LeanStore::worker_thread_id] += 1;
    }
  }
}

template <class T>
void TransactionManager::DurableCommit(T &txn, timestamp_t queue_phase_start) {
  txn.state = transaction::Transaction::State::COMMITTED;
  if (FLAGS_txn_debug) {
    auto commit_stats = tsctime::ReadTSC();
    if (start_profiling_latency) {
      statistics::txn_queue[LeanStore::worker_thread_id].emplace_back(
        tsctime::TscDifferenceNs(txn.stats.precommit, queue_phase_start));
      statistics::txn_latency[LeanStore::worker_thread_id].emplace_back(
        tsctime::TscDifferenceNs(txn.stats.start, commit_stats));
      statistics::txn_exec[LeanStore::worker_thread_id].push_back(
        tsctime::TscDifferenceNs(txn.stats.start, txn.stats.precommit));
      statistics::lat_inc_wait[LeanStore::worker_thread_id].emplace_back(
        tsctime::TscDifferenceNs(txn.stats.arrival_time, commit_stats));
    }
  }
}

void TransactionManager::QueueTransaction(Transaction &txn) {
  assert(FLAGS_wal_enable);
  auto &logger = log_manager_->LocalLogWorker();

  /* Enabling lock-free queue */
  logger.precommitted_queue.Push(txn);
  if (start_profiling) { statistics::precommited_txn[LeanStore::worker_thread_id] += 1; }
}

template void TransactionManager::DurableCommit<transaction::SerializableTransaction>(
  transaction::SerializableTransaction &, timestamp_t);
template void TransactionManager::DurableCommit<transaction::Transaction>(transaction::Transaction &, timestamp_t);

}  // namespace leanstore::transaction
