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

/* Appends the fields one after the other, without the padding of their struct */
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

  void WriteWaiters(const detail::TimestampLinkedList<WaiterNode, WaiterNodePool> &waiters) {
    Write(static_cast<u16>(waiters.Size()));
    waiters.ForEach([&](const WaiterNode &waiter) {
      Write(waiter.ts);
      Write(waiter.worker_id);
      Write(waiter.mode);
    });
  }

  std::vector<u8> payload;
};

/* Reads back what a ByteWriter wrote, consuming the bytes of every field it returns */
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

  auto ReadWaiters() -> detail::TimestampLinkedList<WaiterNode, WaiterNodePool> {
    const auto count = Read<u16>();

    detail::TimestampLinkedList<WaiterNode, WaiterNodePool> waiters;
    for (u16 i = 0; i < count; i++) {
      const auto ts = Read<timestamp_t>();
      const auto worker_id = Read<wid_t>();
      const auto mode = Read<LockMode>();
      waiters.Insert(ts, worker_id, mode);
    }

    return waiters;
  }

 private:
  std::span<const u8> payload_;
};

} // namespace

auto WaitDieLockState::TryAcquire(const LockPolicyParams &params, bool holds_shared) -> LockAcquisitionStatus {
  const auto txn_ts = params.txn_ts;
  const auto lock_mode =
    params.exclusive ? (holds_shared ? LockMode::UPGRADE : LockMode::EXCLUSIVE) : LockMode::SHARED;

  if (IsFree()) {
    Ensure(lock_mode != LockMode::UPGRADE);
    SetSingleOwner(txn_ts, lock_mode);
    return LockAcquisitionStatus::ACQUIRED;
  }

  if (lock_mode == LockMode::UPGRADE) {
    return UpgradeToExclusive(params);
  }
  
  if (IsOwner(txn_ts)) {
    return LockAcquisitionStatus::ACQUIRED;
  }
  
  if (lock_mode == LockMode::SHARED && GetOwnersMode() == LockMode::SHARED &&
      GetContention().waiters.IsEmpty()) {
    AddOwner(txn_ts, lock_mode);
    return LockAcquisitionStatus::ACQUIRED;
  }

  if (txn_ts < GetOldestOwnerTimestamp()) {
    auto &waiters = GetOrCreateContention().waiters;
    Ensure(!waiters.Contains(txn_ts));
    waiters.Insert(txn_ts, params.worker_id, lock_mode);
    return LockAcquisitionStatus::MUST_WAIT;
  }

  return LockAcquisitionStatus::ABORT;
}

void WaitDieLockState::AddOwner(timestamp_t txn_ts, LockMode mode) {
  Ensure(mode != LockMode::UPGRADE);

  if (oldest_owner_ == 0) {
    SetSingleOwner(txn_ts, mode);
    return;
  }

  Ensure(mode == LockMode::SHARED && GetOwnersMode() == LockMode::SHARED);
  GetOrCreateContention().other_owners.Insert(std::max(txn_ts, oldest_owner_));
  oldest_owner_ = std::min(txn_ts, oldest_owner_);
}

void WaitDieLockState::RemoveOwner(timestamp_t txn_ts) {
  if (txn_ts != GetOldestOwnerTimestamp()) {
    contention_->other_owners.Remove(txn_ts);
    return;
  }

  if (HasSingleOwner()) {
    oldest_owner_ = 0;
    return;
  }

  oldest_owner_ = contention_->other_owners.GetOldest().ts;
  contention_->other_owners.Remove(oldest_owner_);
}

auto WaitDieLockState::IsOwner(timestamp_t txn_ts) const -> bool {
  return txn_ts == GetOldestOwnerTimestamp() || GetContention().other_owners.Contains(txn_ts);
}

auto WaitDieLockState::UpgradeToExclusive(const LockPolicyParams &params) -> LockAcquisitionStatus {
  const auto txn_ts = params.txn_ts;

  if (txn_ts != GetOldestOwnerTimestamp()) {
    return LockAcquisitionStatus::ABORT;
  }

  if (HasSingleOwner()) {
    oldest_owner_ |= MSB;
    return LockAcquisitionStatus::ACQUIRED;
  }

  GetOrCreateContention().waiters.Insert(txn_ts, params.worker_id, LockMode::UPGRADE);
  return LockAcquisitionStatus::MUST_WAIT;
}

auto WaitDieLockState::ReleaseContended(timestamp_t txn_ts) -> std::vector<wid_t> {
  RemoveOwner(txn_ts);
  auto workers_to_wake = PromoteWaiters();

  if (contention_->other_owners.IsEmpty() && contention_->waiters.IsEmpty()) {
    contention_.reset();
  }

  return workers_to_wake;
}

auto WaitDieLockState::PromoteWaiters() -> std::vector<wid_t> {
  std::vector<wid_t> workers_to_wake;

  auto &waiters = contention_->waiters;
  while (!waiters.IsEmpty()) {
    const auto &waiter = waiters.GetYoungest();
    const auto owners_mode = GetOwnersMode();

    if (owners_mode == LockMode::NONE || (waiter.mode == LockMode::SHARED && owners_mode == LockMode::SHARED)) {
      AddOwner(waiter.ts, waiter.mode);
    } else if (waiter.mode == LockMode::UPGRADE && owners_mode == LockMode::SHARED && HasSingleOwner()) {
      Ensure(waiter.ts == GetOldestOwnerTimestamp());
      oldest_owner_ |= MSB;
    } else {
      Ensure((waiter.mode == LockMode::SHARED && owners_mode == LockMode::EXCLUSIVE) ||
             (waiter.mode == LockMode::EXCLUSIVE && owners_mode != LockMode::NONE) ||
             (waiter.mode == LockMode::UPGRADE && owners_mode == LockMode::SHARED && !HasSingleOwner()));
      break;
    }

    workers_to_wake.push_back(waiter.worker_id);
    waiters.PopYoungest();
  }

  return workers_to_wake;
}

auto WaitDieLockState::ToRawBytes() const -> std::vector<u8> {
  const auto &[other_owners, waiters] = GetContention();
  const auto owner_count = IsFree() ? 0 : other_owners.Size() + 1;

  ByteWriter writer(COUNT_BYTES + owner_count * OWNER_BYTES + COUNT_BYTES + waiters.Size() * WAITER_BYTES);

  writer.Write(static_cast<u16>(owner_count));
  other_owners.ForEach([&](const OwnerNode &owner) {
    writer.Write(owner.ts);
  });
  if (!IsFree()) {
    writer.Write(oldest_owner_);
  }

  writer.WriteWaiters(waiters);

  return std::move(writer.payload);
}

auto WaitDieLockState::FromRawBytes(std::span<const u8> payload) -> WaitDieLockState {
  ByteReader reader(payload);

  WaitDieLockState state;
  const auto owner_count = reader.Read<u16>();
  for (u16 i = 0; i < owner_count; i++) {
    const auto owner = reader.Read<timestamp_t>();
    state.AddOwner(owner & MSB_MASK, (owner & MSB) != 0 ? LockMode::EXCLUSIVE : LockMode::SHARED);
  }

  auto waiters = reader.ReadWaiters();
  if (!waiters.IsEmpty()) {
    state.GetOrCreateContention().waiters = std::move(waiters);
  }

  return state;
}

auto WaitDieLockState::GetContention() const -> const Contention & {
  static const Contention no_contention;
  return contention_ != nullptr ? *contention_ : no_contention;
}

auto WaitDieLockState::GetOrCreateContention() -> Contention & {
  if (contention_ == nullptr) {
    contention_ = std::make_unique<Contention>();
  }

  return *contention_;
}

}  // namespace leanstore::transaction::svcc::inpage
