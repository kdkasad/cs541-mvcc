#pragma once

#include "cs541_mvcc/transaction.hpp"

#include <atomic>
#include <ranges>
#include <span>
#include <vector>

namespace cs541_mvcc {
class Store {
    /// One cache line per key so writers to different keys don't contend.
    struct alignas(128) Slot {
        mutable std::atomic<Version*> head{nullptr};
    };
    /// Key is the index. Value is the head (newest version) of that key's version chain.
    std::vector<Slot> map_;
    /// Versions unlinked by aborted transactions. Readers may still hold pointers to them, so
    /// they are only freed when the Store is destroyed.
    mutable std::atomic<Version*> retired_{nullptr};

    std::expected<WriteEntry, WriteError> install_update(Key key, Value value, TxnMetadata& writer,
                                                         Timestamp read_ts,
                                                         const TransactionManager& manager,
                                                         std::span<const Version* const> read_locks) const;

    void undo_update(const WriteEntry& entry, TxnId writer) const;
    friend class Transaction;

public:
    explicit Store(std::vector<Value> values);
    ~Store();
    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;

    auto key_range() const { return std::views::iota(Key{0}, static_cast<Key>(map_.size())); }
    const Version* get_latest_version(Key key) const;
};
}
