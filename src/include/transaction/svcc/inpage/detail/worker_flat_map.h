#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"

#include <algorithm>
#include <utility>
#include <vector>

namespace leanstore::transaction::svcc::inpage::detail {

template <class Value>
class WorkerFlatMap {
 public:
  using Iterator = typename std::vector<std::pair<wid_t, Value>>::iterator;

  auto Find(wid_t worker_id) -> Iterator;
  auto End() -> Iterator;

  auto GetOrInsert(wid_t worker_id) -> Value &;
  void Remove(Iterator position);

  auto Contains(wid_t worker_id) const -> bool;
  auto Size() const -> size_t;

  template <class Fn>
  void ForEach(Fn &&fn) const;

 private:
  static auto IsBefore(const std::pair<wid_t, Value> &entry, wid_t worker_id) -> bool;

  std::vector<std::pair<wid_t, Value>> entries_;
};

// Implementation
template <class Value>
auto WorkerFlatMap<Value>::Find(wid_t worker_id) -> Iterator {
  const auto position = std::lower_bound(entries_.begin(), entries_.end(), worker_id, IsBefore);

  if (position != entries_.end() && position->first == worker_id) {
    return position;
  }

  return entries_.end();
}

template <class Value>
auto WorkerFlatMap<Value>::End() -> Iterator {
  return entries_.end();
}

template <class Value>
auto WorkerFlatMap<Value>::GetOrInsert(wid_t worker_id) -> Value & {
  auto position = std::lower_bound(entries_.begin(), entries_.end(), worker_id, IsBefore);

  if (position == entries_.end() || position->first != worker_id) {
    position = entries_.insert(position, {worker_id, Value()});
  }

  return position->second;
}

template <class Value>
void WorkerFlatMap<Value>::Remove(Iterator position) {
  Ensure(position != entries_.end());
  entries_.erase(position);
}

template <class Value>
auto WorkerFlatMap<Value>::Contains(wid_t worker_id) const -> bool {
  const auto position = std::lower_bound(entries_.begin(), entries_.end(), worker_id, IsBefore);
  return position != entries_.end() && position->first == worker_id;
}

template <class Value>
auto WorkerFlatMap<Value>::Size() const -> size_t {
  return entries_.size();
}

template <class Value>
template <class Fn>
void WorkerFlatMap<Value>::ForEach(Fn &&fn) const {
  for (const auto &[worker_id, value] : entries_) {
    fn(worker_id, value);
  }
}

template <class Value>
auto WorkerFlatMap<Value>::IsBefore(const std::pair<wid_t, Value> &entry, wid_t worker_id) -> bool {
  return entry.first < worker_id;
}

}  // namespace leanstore::transaction::svcc::inpage::detail
