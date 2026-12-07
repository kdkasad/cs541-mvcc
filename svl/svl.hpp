// Single-version store with strict two-phase locking, for comparison with MVCC.
#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <mutex>
#include <vector>

namespace svl {
using Key = std::uint64_t;
using Value = std::uint64_t;

/// A failed read or write doesn't abort the transaction; the caller decides.
enum class Error { KeyOutOfRange, LockTimeout };

class Transaction;

class Store {
    /// One cache line per key, as in the MVCC store.
    struct alignas(128) Slot {
        std::mutex m;
        int readers = 0;
        bool writer = false;
        Value value = 0;
    };
    std::vector<Slot> slots_;
    std::chrono::microseconds wait_timeout_;
    friend class Transaction;

public:
    // Deadlocks are resolved like the MVCC pessimistic mode's wait-fors: a lock wait longer than
    // wait_timeout fails with LockTimeout and the caller aborts. No deadlock detection. Waits
    // spin and yield like MVCC's, so the engines differ only in concurrency control.
    explicit Store(const std::vector<Value>& values,
                   std::chrono::microseconds wait_timeout = std::chrono::microseconds(100));
    /// The store must outlive the transaction.
    Transaction begin();
};

class Transaction {
    struct Held {
        Key key;
        bool exclusive;
        /// Value before our first write, restored on abort.
        Value old;
    };
    Store* store_;
    std::vector<Held> held_;

    explicit Transaction(Store& store) : store_(&store) {}
    friend class Store;
    void release_all();

public:
    std::expected<Value, Error> read(Key key);
    /// Upgrades a shared lock we hold.
    std::expected<void, Error> write(Key key, Value value);
    /// Can't fail under strict 2PL: every lock is already held.
    void commit();
    void abort();
};
}
