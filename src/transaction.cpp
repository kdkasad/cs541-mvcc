#include "cs541_mvcc/transaction.hpp"
#include "cs541_mvcc/store.hpp"

#include <algorithm>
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

constexpr std::uint64_t NO_MORE_WAIT_FORS = std::uint64_t{1} << 63;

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

bool TxnMetadata::try_add_wait_for() {
    auto w = wait_for_.load();
    do {
        if ((w & NO_MORE_WAIT_FORS) != 0) {
            return false;
        }
    } while (!wait_for_.compare_exchange_weak(w, w + 1));
    return true;
}

void TxnMetadata::release_wait_for() { wait_for_.fetch_sub(1); }

TransactionManager::TransactionManager(std::chrono::microseconds wait_timeout)
    : wait_timeout_(wait_timeout) {}

std::shared_ptr<TransactionManager>
TransactionManager::create(std::chrono::microseconds wait_timeout) {
    return std::shared_ptr<TransactionManager>(new TransactionManager(wait_timeout));
}

TransactionManager::Shard& TransactionManager::shard(TxnId id) const {
    return const_cast<Shard&>(shards_[(id.value / ID_BLOCK) % SHARDS]);
}

Transaction TransactionManager::begin(Mode mode) {
    const TxnId id = next_txn_id(ID_BLOCK);
    const Timestamp begin_ts{next_timestamp_.fetch_add(1)};
    auto metadata = std::make_shared<TxnMetadata>(id, begin_ts);
    shard(id).txns.lock()->emplace(id.value, metadata);
    return Transaction(std::move(metadata), mode, this);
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

Timestamp TransactionManager::current_time() const { return Timestamp{next_timestamp_.load()}; }

TransactionManager::AddWaitFor TransactionManager::add_wait_for(TxnId id) const {
    auto txns = shard(id).txns.lock();
    const auto found = txns->find(id.value);
    if (found == txns->end()) {
        return AddWaitFor::NotFound;
    }
    return found->second->try_add_wait_for() ? AddWaitFor::Added : AddWaitFor::Refused;
}

void TransactionManager::release_wait_for(TxnId id) const {
    auto txns = shard(id).txns.lock();
    const auto found = txns->find(id.value);
    if (found != txns->end()) {
        found->second->release_wait_for();
    }
}

void TransactionManager::remove(TxnId id) { shard(id).txns.lock()->erase(id.value); }

Transaction::Transaction(std::shared_ptr<TxnMetadata> metadata, Mode mode,
                         TransactionManager* manager)
    : metadata_(std::move(metadata)), mode_(mode), manager_(manager) {
    if (mode == Mode::Optimistic) {
        read_set_.reserve(16);
    } else {
        read_locks_.reserve(16);
    }
}

void Transaction::panic_if_not_active() const {
    if (metadata_->status_.load(std::memory_order_relaxed) != encode(ACTIVE)) {
        throw std::logic_error("transaction must be active");
    }
}

void Transaction::panic_if_not_mode(Mode mode) const {
    if (mode_ != mode) {
        throw std::logic_error(mode == Mode::Optimistic ? "transaction must be optimistic"
                                                        : "transaction must be pessimistic");
    }
}

// ---------------------------------------------------------------------------------------------
// Optimistic reads

std::optional<Value> Transaction::optimistic_read(const Store& store, Key key) {
    panic_if_not_active();
    panic_if_not_mode(Mode::Optimistic);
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
    panic_if_not_mode(Mode::Optimistic);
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
    panic_if_not_mode(Mode::Optimistic);
    return commit(store);
}

// ---------------------------------------------------------------------------------------------
// Pessimistic reads and read locks

Transaction::LockResult Transaction::acquire_read_lock(const Version* version) const {
    auto end = version->end.load(std::memory_order_acquire);
    while (true) {
        if (!word::is_txn(end)) {
            if (end != word::INFINITE) {
                // A newer version was committed after we chose our read time.
                return LockResult::NotLatest;
            }
            if (version->end.compare_exchange_weak(end, word::lock(std::nullopt, 1, false),
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                return LockResult::Locked;
            }
            continue;
        }
        if (word::no_more_read_locks(end) || word::read_count(end) == word::READ_COUNT_MAX) {
            return LockResult::Failed;
        }
        // The first read lock on a write-locked version makes the writer wait
        // for us. Register that before publishing the lock (see Store::install_update).
        const bool first_on_write_locked = word::has_writer(end) && word::read_count(end) == 0;
        // Saved because a failed compare_exchange below overwrites `end`.
        const auto writer = word::txn(end);
        if (first_on_write_locked) {
            switch (manager_->add_wait_for(writer)) {
            case TransactionManager::AddWaitFor::Added:
                break;
            case TransactionManager::AddWaitFor::Refused:
                // The writer is already precommitting; it will be serialized before us.
                return LockResult::Failed;
            case TransactionManager::AddWaitFor::NotFound:
                // The writer terminated and has finalized the field.
                end = version->end.load(std::memory_order_acquire);
                continue;
            }
        }
        if (version->end.compare_exchange_weak(end, end + word::READ_COUNT_ONE,
                                               std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
            return LockResult::Locked;
        }
        if (first_on_write_locked) {
            manager_->release_wait_for(writer);
        }
    }
}

void Transaction::release_read_lock(const Version* version) const {
    auto end = version->end.load(std::memory_order_acquire);
    while (true) {
        const auto readers = word::read_count(end);
        if (readers == 0) {
            throw std::logic_error("releasing a read lock that isn't held");
        }
        if (word::has_writer(end) && readers == 1) {
            // On the last read lock on a write-locked version, set NoMoreReadLocks first, since this
            // may be the writer's last dependency and it may precommit right after
            const auto writer = word::txn(end);
            if (version->end.compare_exchange_weak(end, word::lock(writer, 0, true),
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                manager_->release_wait_for(writer);
                return;
            }
            continue;
        }
        const auto desired = readers == 1 && !word::has_writer(end) ? word::INFINITE
                                                                    : end - word::READ_COUNT_ONE;
        if (version->end.compare_exchange_weak(end, desired, std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
            return;
        }
    }
}

void Transaction::release_read_locks() {
    for (const Version* version : std::exchange(read_locks_, {})) {
        release_read_lock(version);
    }
}

std::expected<Value, ReadError> Transaction::pessimistic_read(const Store& store, Key key) {
    panic_if_not_active();
    panic_if_not_mode(Mode::Pessimistic);
    return pessimistic_read_impl(store, key);
}

std::expected<Value, ReadError> Transaction::pessimistic_read_impl(const Store& store, Key key) {
    while (true) {
        // Serializable pessimistic reads use the current time, so they see the
        // latest committed version.
        const auto read_time = manager_->current_time();
        const Version* visible = nullptr;
        for (const Version* version = store.get_latest_version(key); version;
             version = version->previous) {
            if (version->is_visible_at(read_time, metadata_->id, *manager_)) {
                visible = version;
                break;
            }
        }
        if (!visible) {
            return std::unexpected(ReadError::NotFound);
        }
        const auto value = visible->value.load(std::memory_order_relaxed);
        if (visible->begin.load(std::memory_order_acquire) == word::of(metadata_->id) ||
            std::ranges::find(read_locks_, visible) != read_locks_.end()) {
            // Our own new version, or already locked.
            return value;
        }
        switch (acquire_read_lock(visible)) {
        case LockResult::Locked:
            read_locks_.push_back(visible);
            return value;
        case LockResult::NotLatest:
            continue;
        case LockResult::Failed:
            return std::unexpected(ReadError::LockFailed);
        }
    }
}

std::expected<std::vector<Value>, ReadError> Transaction::pessimistic_scan(const Store& store) {
    panic_if_not_active();
    panic_if_not_mode(Mode::Pessimistic);
    std::vector<Value> values;
    for (const auto key : store.key_range()) {
        const auto value = pessimistic_read_impl(store, key);
        if (!value) {
            return std::unexpected(value.error());
        }
        values.push_back(*value);
    }
    return values;
}

std::expected<void, CommitError> Transaction::pessimistic_commit(const Store& store) {
    panic_if_not_active();
    panic_if_not_mode(Mode::Pessimistic);
    return commit(store);
}

// ---------------------------------------------------------------------------------------------
// Shared by both modes

std::expected<void, CommitError> Transaction::commit(const Store& store) {
    // Wait until nobody holds a read lock on a version we updated, then refuse new wait-fors 
    // so we can't be postponed further.
    if (!wait_for_dependencies()) {
        abort(store);
        return std::unexpected(CommitError::WaitTimeout);
    }

    // Enter Preparing before taking the end timestamp. A reader that later sees us as Active
    // must have taken its begin timestamp before our end timestamp (all seq_cst), so treating
    // our versions as invisible/still-current is correct. A reader that sees PREPARING_PENDING
    // waits for the timestamp (status_of).
    metadata_->status_.store(PREPARING_PENDING);
    const Timestamp end_ts{manager_->next_timestamp_.fetch_add(1)};
    metadata_->status_.store(encode(PREPARING, end_ts));

    // Read locks are released only now, after we have our end timestamp, so a writer waiting on
    // them gets a later end timestamp than ours.
    release_read_locks();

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
                if (!word::has_writer(end)) {
                    // Read locked only, still infinity
                    return true;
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

    // Postprocessing: replace our ID with the end timestamp in the versions we wrote. This also
    // releases our write locks.
    for (const auto& [key, entry] : std::exchange(write_set_, {})) {
        entry.new_version->begin.store(word::of(end_ts), std::memory_order_release);
        entry.old->end.store(word::of(end_ts), std::memory_order_release);
    }
    manager_->remove(metadata_->id);
    return {};
}

bool Transaction::wait_for_dependencies() const {
    const auto try_close = [&] {
        std::uint64_t expected = 0;
        return metadata_->wait_for_.compare_exchange_strong(expected, NO_MORE_WAIT_FORS);
    };
    if (try_close()) {
        return true;
    }
    // Dependencies go away when other transactions finish normal processing, which is usually
    // microseconds. A deadlock never resolves, so give up after the timeout.
    const auto deadline = std::chrono::steady_clock::now() + manager_->wait_timeout_;
    while (true) {
        for (int i = 0; i < 64; i++) {
            if (try_close()) {
                return true;
            }
        }
        if (std::chrono::steady_clock::now() > deadline) {
            return false;
        }
        std::this_thread::yield();
    }
}

std::expected<void, WriteError> Transaction::write(const Store& store, Key key, Value value) {
    panic_if_not_active();
    const auto found = write_set_.find(key);
    if (found != write_set_.end()) {
        // Our new version is invisible to everyone else, so we can update it in place.
        found->second.new_version->value.store(value, std::memory_order_relaxed);
        return {};
    }
    // Pessimistic transactions work on the latest committed version, like their reads.
    const auto read_ts =
        mode_ == Mode::Optimistic ? metadata_->begin_ts : manager_->current_time();
    auto entry = store.install_update(key, value, *metadata_, read_ts, *manager_, read_locks_);
    if (!entry) {
        return std::unexpected(entry.error());
    }
    if (entry->upgraded_read_lock) {
        std::erase(read_locks_, entry->old);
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
    release_read_locks();
    for (const auto& [key, entry] : std::exchange(write_set_, {})) {
        store.undo_update(entry, metadata_->id);
    }
    // Every field holding our ID has been reset, so we can leave the transaction table.
    manager_->remove(metadata_->id);
}
}
