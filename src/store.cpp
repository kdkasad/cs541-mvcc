#include "cs541_mvcc/store.hpp"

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
    Key key, Value value, TxnMetadata& writer, Timestamp read_ts,
    const TransactionManager& manager) const {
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

    // Write-lock the old version. Only one writer can
    // succeed, and only the write lock holder may change the head, so the head can't move under us.
    auto end = word::INFINITE;
    if (!old->end.compare_exchange_strong(end, word::of(writer.id), std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
        // Already replaced by a committed update, or being updated.
        return std::unexpected(WriteError::Conflict);
    }
    auto* new_version = new Version(key, value, word::of(writer.id), word::INFINITE, old);
    head.store(new_version, std::memory_order_release);
    return WriteEntry{old, new_version};
}

void Store::undo_update(const WriteEntry& entry) const {
    const auto& [old, new_version] = entry;
    // set Begin to infinity so the version is invisible to anyone still holding it
    new_version->begin.store(word::INFINITE, std::memory_order_release);
    map_[static_cast<std::size_t>(new_version->key)].head.store(old, std::memory_order_release);
    // Release the write lock last, so the next writer finds the old version back at the head.
    old->end.store(word::INFINITE, std::memory_order_release);
    new_version->next_retired = retired_.load(std::memory_order_relaxed);
    while (!retired_.compare_exchange_weak(new_version->next_retired, new_version,
                                           std::memory_order_release, std::memory_order_relaxed)) {
    }
}
}
