#include "cs541_mvcc/store.hpp"

#include <algorithm>

namespace cs541_mvcc {
Store::Store(std::vector<Value> values) : map_(values.size()) {
    for (std::size_t index = 0; index < values.size(); ++index) {
        const auto key = static_cast<Key>(index);
        map_[index].head.store(
            new Version(key, values[index], word::of(Timestamp{0}), word::INFINITE, nullptr));
    }
}

Store::~Store() {
    // Iterative, so long chains can't overflow the stack.
    for (auto& slot : map_) {
        const Version* version = slot.head.load();
        while (version) {
            const Version* previous = version->previous;
            delete version;
            version = previous;
        }
    }
    Version* version = retired_.load();
    while (version) {
        Version* next = version->next_retired;
        delete version;
        version = next;
    }
}

const Version* Store::get_latest_version(Key key) const {
    if (key >= map_.size()) {
        return nullptr;
    }
    return map_[static_cast<std::size_t>(key)].head.load(std::memory_order_acquire);
}

std::expected<WriteEntry, WriteError> Store::install_update(
    Key key, Value value, TxnMetadata& writer, Timestamp read_ts, const TransactionManager& manager,
    std::span<const Version* const> read_locks) const {
    if (key >= map_.size()) {
        return std::unexpected(WriteError::KeyOutOfRange);
    }
    auto& head = map_[static_cast<std::size_t>(key)].head;
    Version* old = head.load(std::memory_order_acquire);

    // First-writer-wins: the head must be committed as of our read time and not being updated.
    const bool begin_ok = [&] {
        auto b = old->begin.load(std::memory_order_acquire);
        while (true) {
            if (!word::is_txn(b)) {
                // Also rejects infinity (an aborted version that was the head when we loaded it).
                return word::ts(b) <= read_ts;
            }
            const auto status = manager.status_of(word::txn(b));
            if (!status) {
                b = old->begin.load(std::memory_order_acquire);
                continue;
            }
            const auto* committed = std::get_if<Committed>(&*status);
            return committed && committed->end_ts <= read_ts;
        }
    }();
    if (!begin_ok) {
        return std::unexpected(WriteError::Conflict);
    }

    // Write-lock the old version, keeping its read locks. Only one writer can
    // succeed, and only the write lock holder may change the head, so the head can't move under us.
    const bool upgrade = std::ranges::find(read_locks, old) != read_locks.end();
    auto end = old->end.load(std::memory_order_acquire);
    while (true) {
        if (!word::is_txn(end) && end != word::INFINITE) {
            // Already replaced by a committed update.
            return std::unexpected(WriteError::Conflict);
        }
        if (word::has_writer(end)) {
            return std::unexpected(WriteError::Conflict);
        }
        // Our own read lock is released by the upgrade, so we don't wait on it.
        const auto readers = word::read_count(end) - (upgrade ? 1 : 0);
        // While the version is read locked we may not precommit. Register the
        // dependency before publishing the lock, so a reader releasing right after can't
        // decrement our counter before we increment it.
        if (readers > 0 && !writer.try_add_wait_for()) {
            return std::unexpected(WriteError::Conflict);
        }
        if (old->end.compare_exchange_weak(end, word::lock(writer.id, readers, false),
                                           std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
            break;
        }
        if (readers > 0) {
            writer.release_wait_for();
        }
    }
    auto* new_version = new Version(key, value, word::of(writer.id), word::INFINITE, old);
    head.store(new_version, std::memory_order_release);
    return WriteEntry{old, new_version, upgrade};
}

void Store::undo_update(const WriteEntry& entry, TxnId writer) const {
    const auto& [old, new_version, upgraded] = entry;
    // set Begin to infinity so the version is invisible to anyone still holding it
    new_version->begin.store(word::INFINITE, std::memory_order_release);
    map_[static_cast<std::size_t>(new_version->key)].head.store(old, std::memory_order_release);
    // Release the write lock last, so the next writer finds the old version back at the head.
    // Keep other transactions' read locks.
    auto end = old->end.load(std::memory_order_acquire);
    while (word::has_writer(end) && word::txn(end) == writer) {
        const auto readers = word::read_count(end);
        const auto desired = readers > 0 ? word::lock(std::nullopt, readers, false) : word::INFINITE;
        if (old->end.compare_exchange_weak(end, desired, std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
            break;
        }
    }
    new_version->next_retired = retired_.load(std::memory_order_relaxed);
    while (!retired_.compare_exchange_weak(new_version->next_retired, new_version,
                                           std::memory_order_release, std::memory_order_relaxed)) {
    }
}
}
