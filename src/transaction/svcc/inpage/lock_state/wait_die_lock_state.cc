#include "transaction/svcc/inpage/lock_state/wait_die_lock_state.h"
#include "common/exceptions.h"

#include <algorithm>
#include <cstring>
#include <memory>
#include <type_traits>
#include <utility>

namespace leanstore::transaction::svcc::inpage {

namespace {

constexpr size_t COUNT_BYTES = sizeof(u16);
constexpr size_t OWNER_BYTES = sizeof(timestamp_t);
constexpr size_t WAITER_BYTES = sizeof(timestamp_t) + sizeof(wid_t) + sizeof(LockMode);

/* Appends the fields one after the other */
struct ByteWriter {
 public:
  explicit ByteWriter(size_t reservation_size) {
    payload.reserve(reservation_size);
  }

  template <class T>
    requires std::is_trivially_copyable_v<T>
  void Write(T value) {
    const auto offset = payload.size();
    payload.resize(offset + sizeof(T));
    std::memcpy(payload.data() + offset, &value, sizeof(T));
  }

  void Write(const OwnerNode &owner) {
    Write(owner.ts);
  }

  void Write(const WaiterNode &waiter) {
    Write(waiter.ts);
    Write(waiter.worker_id);
    Write(waiter.mode);
  }

  template <class Node, class NodeAllocator>
  void WriteList(const detail::TimestampLinkedList<Node, NodeAllocator> &list) {
    list.ForEach([&](const Node &node) { Write(node); });
  }

  void WriteOverflow(const WaitDieLockState::Overflow *overflow) {
    if (overflow != nullptr) {
      WriteList(overflow->other_owners);
      WriteList(overflow->waiters);
    }
  }

  std::vector<u8> payload;
};

/* Reads back what a ByteWriter wrote */
class ByteReader {
 public:
  explicit ByteReader(std::span<const u8> payload) : payload_(payload) {}

  template <class T>
    requires std::is_trivially_copyable_v<T>
  auto Read() -> T {
    Ensure(payload_.size() >= sizeof(T));

    T value;
    std::memcpy(&value, payload_.data(), sizeof(T));
    payload_ = payload_.subspan(sizeof(T));

    return value;
  }

  void Read(OwnerNode &owner) {
    owner.ts = Read<timestamp_t>();
  }

  void Read(WaiterNode &waiter) {
    waiter.ts = Read<timestamp_t>();
    waiter.worker_id = Read<wid_t>();
    waiter.mode = Read<LockMode>();
  }

  template <class Node, class NodeAllocator>
  auto ReadList(u16 node_count) -> detail::TimestampLinkedList<Node, NodeAllocator> {
    return detail::TimestampLinkedList<Node, NodeAllocator>(node_count, [&] {
      Node node;
      Read(node);
      return node;
    });
  }

  auto ReadOverflow(u16 owner_count, u16 waiter_count) -> std::unique_ptr<WaitDieLockState::Overflow> {
    auto overflow = std::make_unique<WaitDieLockState::Overflow>();
    overflow->other_owners = ReadList<OwnerNode, OwnerNodePool>(owner_count);
    overflow->waiters = ReadList<WaiterNode, WaiterNodePool>(waiter_count);
    return overflow;
  }

 private:
  std::span<const u8> payload_;
};

} // namespace

auto WaitDieLockState::TryAcquire(const LockPolicyParams &params, bool holds_shared) -> LockAcquisitionStatus {
  const auto txn_ts = params.txn_ts;
  const auto lock_mode =
    params.exclusive ? (holds_shared ? LockMode::UPGRADE : LockMode::EXCLUSIVE) : LockMode::SHARED;

  const bool is_upgrade = lock_mode == LockMode::UPGRADE;
  const bool has_waiters = overflow_ != nullptr && !overflow_->waiters.IsEmpty();

  if (HasConflictingOwner(txn_ts, lock_mode) || (!is_upgrade && has_waiters)) {
    Ensure(!oldest_owner_.IsEmpty());
    const auto oldest_ts = oldest_owner_.GetTimestamp();
    if (txn_ts > oldest_ts) {
      return LockAcquisitionStatus::ABORT;
    }

    Ensure(is_upgrade || txn_ts != oldest_ts);
    GetOrCreateOverflow().waiters.Insert(txn_ts, params.worker_id, lock_mode);
    return LockAcquisitionStatus::MUST_WAIT;
  }

  GrantLock(txn_ts, lock_mode);
  return LockAcquisitionStatus::ACQUIRED;
}

auto WaitDieLockState::ToRawBytes() const -> std::vector<u8> {
  size_t owner_count = IsFree() ? 0 : 1;
  size_t waiter_count = 0;
  if (overflow_ != nullptr) {
    owner_count += overflow_->other_owners.Size();
    waiter_count = overflow_->waiters.Size();
  }

  ByteWriter writer(2 * COUNT_BYTES + owner_count * OWNER_BYTES + waiter_count * WAITER_BYTES);

  writer.Write(static_cast<u16>(owner_count));
  writer.Write(static_cast<u16>(waiter_count));

  if (owner_count > 0) {
    writer.Write(oldest_owner_);
  }

  writer.WriteOverflow(overflow_.get());

  return std::move(writer.payload);
}

auto WaitDieLockState::FromRawBytes(std::span<const u8> payload) -> WaitDieLockState {
  ByteReader reader(payload);

  WaitDieLockState lock_state;
  const auto owner_count = reader.Read<u16>();
  const auto waiter_count = reader.Read<u16>();

  if (owner_count > 0) {
    lock_state.oldest_owner_ = reader.Read<OldestInlineOwner>();
  }

  if (owner_count > 1 || waiter_count > 0) {
    lock_state.overflow_ = reader.ReadOverflow(owner_count - 1, waiter_count);
  }

  return lock_state;
}

auto WaitDieLockState::HasConflictingOwner(timestamp_t txn_ts, LockMode wanted_lock_mode) const -> bool {
  switch (wanted_lock_mode) {
    case LockMode::SHARED:
      return oldest_owner_.IsExclusive();
    case LockMode::EXCLUSIVE:
      return !oldest_owner_.IsEmpty();
    case LockMode::UPGRADE:
      return !IsSingleOwner(txn_ts);
    default:
      UnreachableCode();
  }
}

void WaitDieLockState::GrantLock(timestamp_t txn_ts, LockMode mode) {
  if (mode == LockMode::UPGRADE) {
    oldest_owner_.MakeExclusive();
    return;
  }

  if (oldest_owner_.IsEmpty()) {
    oldest_owner_ = OldestInlineOwner(txn_ts, mode == LockMode::EXCLUSIVE);
    return;
  }

  const auto oldest_ts = oldest_owner_.GetTimestamp();
  Ensure(txn_ts != oldest_ts && mode == LockMode::SHARED);

  GetOrCreateOverflow().other_owners.Insert(std::max(txn_ts, oldest_ts));
  oldest_owner_ = OldestInlineOwner(std::min(txn_ts, oldest_ts), false);
}

void WaitDieLockState::RemoveOwner(timestamp_t txn_ts) {
  if (txn_ts != oldest_owner_.GetTimestamp()) {
    overflow_->other_owners.Remove(txn_ts);
    return;
  }

  if (IsSingleOwner(txn_ts)) {
    oldest_owner_ = OldestInlineOwner();
    return;
  }

  const auto next_oldest_ts = overflow_->other_owners.PopOldest().ts;
  oldest_owner_ = OldestInlineOwner(next_oldest_ts, false);
}

auto WaitDieLockState::ReleaseWithOverflow(timestamp_t txn_ts) -> std::vector<wid_t> {
  RemoveOwner(txn_ts);

  std::vector<wid_t> workers_to_wake;
  auto &waiters = overflow_->waiters;

  while (!waiters.IsEmpty()) {
    const auto &waiter = waiters.GetYoungest();
    if (HasConflictingOwner(waiter.ts, waiter.mode)) {
      break;
    }

    GrantLock(waiter.ts, waiter.mode);
    workers_to_wake.push_back(waiter.worker_id);
    waiters.PopYoungest();
  }

  if (overflow_->other_owners.IsEmpty() && waiters.IsEmpty()) {
    overflow_.reset();
  }

  return workers_to_wake;
}

auto WaitDieLockState::GetOrCreateOverflow() -> Overflow & {
  if (overflow_ == nullptr) {
    overflow_ = std::make_unique<Overflow>();
  }

  return *overflow_;
}

}  // namespace leanstore::transaction::svcc::inpage
