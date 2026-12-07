#include "cs541_mvcc/transaction.hpp"
#include "cs541_mvcc/store.hpp"

#include <iostream>
#include <stdexcept>
#include <thread>
#include <utility>

namespace cs541_mvcc {
namespace {
// Status word: state in the top 2 bits, end timestamp in the rest.
// Status changes use seq_cst, together with the timestamp counter. See commit().
constexpr int STATE_SHIFT = 62;
constexpr std::uint64_t TS_MASK = (std::uint64_t{1} << STATE_SHIFT) - 1;
enum State : std::uint64_t { ACTIVE = 0, PREPARING = 1, COMMITTED = 2, ABORTED = 3 };

constexpr std::uint64_t encode(State state, Timestamp end_ts = Timestamp{0}) {
    return (std::uint64_t{state} << STATE_SHIFT) | end_ts.value;
}
/// Preparing, but the end timestamp hasn't been taken yet.
constexpr std::uint64_t PREPARING_PENDING = encode(PREPARING);

TxnStatus decode(std::uint64_t w) {
    const Timestamp ts{w & TS_MASK};
    switch (static_cast<State>(w >> STATE_SHIFT)) {
    case ACTIVE:
        return Active{};
    case PREPARING:
        return Preparing{ts};
    case COMMITTED:
        return Committed{ts};
    case ABORTED:
        return Aborted{};
    }
    std::unreachable();
}

std::atomic<std::uint64_t> next_id_block{1};

TxnId next_txn_id(std::uint64_t block_size) {
    thread_local std::uint64_t next = 0;
    thread_local std::uint64_t limit = 0;
    if (next == limit) {
        next = next_id_block.fetch_add(1, std::memory_order_relaxed) * block_size;
        limit = next + block_size;
    }
    return TxnId{next++};
}
}

TxnMetadata::TxnMetadata(TxnId id, Timestamp begin_ts)
    : status_(encode(ACTIVE)), id(id), begin_ts(begin_ts) {}

TxnStatus TxnMetadata::status() const { return decode(status_.load()); }

std::shared_ptr<TransactionManager> TransactionManager::create() {
    return std::shared_ptr<TransactionManager>(new TransactionManager());
}

TransactionManager::Shard& TransactionManager::shard(TxnId id) const {
    return const_cast<Shard&>(shards_[(id.value / ID_BLOCK) % SHARDS]);
}

Transaction TransactionManager::begin() {
    const TxnId id = next_txn_id(ID_BLOCK);
    const Timestamp begin_ts{next_timestamp_.fetch_add(1)};
    auto metadata = std::make_shared<TxnMetadata>(id, begin_ts);
    shard(id).txns.lock()->emplace(id.value, metadata);
    return Transaction(std::move(metadata), this);
}

std::optional<TxnStatus> TransactionManager::status_of(TxnId id) const {
    while (true) {
        std::uint64_t status = 0;
        {
            auto txns = shard(id).txns.lock();
            const auto found = txns->find(id.value);
            if (found == txns->end()) {
                return std::nullopt;
            }
            status = found->second->status_.load();
        }
        if (status != PREPARING_PENDING) {
            return decode(status);
        }
        // The writer is between entering Preparing and taking its end timestamp, which is
        // a couple of instructions. We need the timestamp to decide, so wait for it.
        std::this_thread::yield();
    }
}

void TransactionManager::remove(TxnId id) { shard(id).txns.lock()->erase(id.value); }

Transaction::Transaction(std::shared_ptr<TxnMetadata> metadata, TransactionManager* manager)
    : metadata_(std::move(metadata)), manager_(manager) {
    read_set_.reserve(16);
}

void Transaction::panic_if_not_active() const {
    if (metadata_->status_.load(std::memory_order_relaxed) != encode(ACTIVE)) {
        throw std::logic_error("transaction must be active");
    }
}

// ---------------------------------------------------------------------------------------------
// Optimistic reads

std::optional<Value> Transaction::optimistic_read(const Store& store, Key key) {
    panic_if_not_active();
    return optimistic_read_impl(store, key);
}

std::optional<Value> Transaction::optimistic_read_impl(const Store& store, Key key) {
    for (const Version* version = store.get_latest_version(key); version;
         version = version->previous) {
        if (version->is_visible_at(metadata_->begin_ts, metadata_->id, *manager_)) {
            const auto value = version->value.load(std::memory_order_relaxed);
            read_set_.push_back(version);
            return value;
        }
    }
    return std::nullopt;
}

std::optional<std::vector<Value>> Transaction::optimistic_scan(const Store& store) {
    panic_if_not_active();
    std::vector<Value> values;
    for (const auto key : store.key_range()) {
        const auto value = optimistic_read_impl(store, key);
        if (!value) {
            return std::nullopt;
        }
        values.push_back(*value);
    }
    return values;
}

std::expected<void, CommitError> Transaction::optimistic_commit(const Store& store) {
    panic_if_not_active();
    return commit(store);
}

std::expected<void, CommitError> Transaction::commit(const Store& store) {
    // Enter Preparing before taking the end timestamp. A reader that later sees us as Active
    // must have taken its begin timestamp before our end timestamp (all seq_cst), so treating
    // our versions as invisible/still-current is correct. A reader that sees PREPARING_PENDING
    // waits for the timestamp (status_of).
    metadata_->status_.store(PREPARING_PENDING);
    const Timestamp end_ts{manager_->next_timestamp_.fetch_add(1)};
    metadata_->status_.store(encode(PREPARING, end_ts));

    // For optimistic reads, every version read must still be current as of end_ts.
    const auto me = metadata_->id;
    bool should_abort = false;
    for (const Version* version : read_set_) {
        if (version->begin.load(std::memory_order_acquire) == word::of(me)) {
            // We created the version, so nobody else could've updated it
            continue;
        }
        auto end = version->end.load(std::memory_order_acquire);
        const bool passes = [&] {
            while (true) {
                if (!word::is_txn(end)) {
                    // Infinity is larger than any timestamp
                    return end_ts < word::ts(end);
                }
                const auto writer = word::txn(end);
                if (writer == me) {
                    // We updated the version, so nobody else could've at the same time
                    return true;
                }
                const auto status = manager_->status_of(writer);
                if (!status) {
                    end = version->end.load(std::memory_order_acquire);
                    continue;
                }
                if (std::holds_alternative<Aborted>(*status) ||
                    std::holds_alternative<Active>(*status)) {
                    // Active: its end timestamp will be after ours.
                    return true;
                }
                if (const auto* committed = std::get_if<Committed>(&*status)) {
                    return end_ts < committed->end_ts;
                }
                if (end_ts < std::get<Preparing>(*status).end_ts) {
                    // Version being prepared ends after our end time anyway, so it doesn't
                    // matter whether it commits or aborts
                    return true;
                }
#ifndef NDEBUG
                std::cerr
                    << "Aborting transaction because commit dependencies are not implemented yet\n";
#endif
                return false;
            }
        }();
        if (!passes) {
            should_abort = true;
            break;
        }
    }
    if (should_abort) {
        abort(store);
        return std::unexpected(CommitError::NotSerializable);
    }

    // Validation successful
    metadata_->status_.store(encode(COMMITTED, end_ts));

    // Replace our ID with the end timestamp in the versions we wrote. This also
    // releases our write locks.
    for (const auto& [key, entry] : std::exchange(write_set_, {})) {
        entry.new_version->begin.store(word::of(end_ts), std::memory_order_release);
        entry.old->end.store(word::of(end_ts), std::memory_order_release);
    }
    manager_->remove(metadata_->id);
    return {};
}

std::expected<void, WriteError> Transaction::write(const Store& store, Key key, Value value) {
    panic_if_not_active();
    const auto found = write_set_.find(key);
    if (found != write_set_.end()) {
        // Our new version is invisible to everyone else, so we can update it in place.
        found->second.new_version->value.store(value, std::memory_order_relaxed);
        return {};
    }
    auto entry = store.install_update(key, value, *metadata_, metadata_->begin_ts, *manager_);
    if (!entry) {
        return std::unexpected(entry.error());
    }
    write_set_.emplace(key, *entry);
    return {};
}

void Transaction::abort(const Store& store) {
    const auto status = metadata_->status();
    if (!std::holds_alternative<Active>(status) && !std::holds_alternative<Preparing>(status)) {
        throw std::logic_error("transaction must be active or preparing");
    }
    metadata_->status_.store(encode(ABORTED));
    for (const auto& [key, entry] : std::exchange(write_set_, {})) {
        store.undo_update(entry);
    }
    // Every field holding our ID has been reset, so we can leave the transaction table.
    manager_->remove(metadata_->id);
}
}
