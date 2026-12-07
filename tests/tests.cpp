#include "utils.h"
#include "cs541_mvcc/lib.hpp"

#include <iostream>
#include <atomic>
#include <chrono>
#include <latch>
#include <numeric>
#include <random>
#include <string_view>
#include <thread>

using namespace cs541_mvcc;

void simple_read_existing() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
}

void repeated_writes() {
    const Store store({1});
    auto manager = TransactionManager::create();
    auto reader = manager->begin();
    auto writer = manager->begin();
    ASSERT(writer.write(store, 0, 2).has_value());
    ASSERT_EQ(std::optional<Value>{2}, writer.optimistic_read(store, 0));
    ASSERT(writer.write(store, 0, 3).has_value());
    ASSERT_EQ(std::optional<Value>{3}, writer.optimistic_read(store, 0));
    ASSERT_EQ(std::optional<Value>{1}, reader.optimistic_read(store, 0));
    ASSERT(writer.optimistic_commit(store).has_value());
    ASSERT_EQ(std::optional<Value>{1}, reader.optimistic_read(store, 0));
    reader.abort(store);

    auto t3 = manager->begin();
    ASSERT_EQ(std::optional<Value>{3}, t3.optimistic_read(store, 0));
    ASSERT(t3.write(store, 0, 4).has_value());
    ASSERT(t3.write(store, 0, 5).has_value());
    t3.abort(store);
    auto after_abort = manager->begin();
    ASSERT_EQ(std::optional<Value>{3}, after_abort.optimistic_read(store, 0));
    ASSERT(after_abort.write(store, 0, 6).has_value());
    ASSERT(after_abort.optimistic_commit(store).has_value());
}

void simple_read_missing() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    ASSERT_EQ(std::nullopt, t1.optimistic_read(store, 20));
}

void read_ignores_earlier_uncommitted_write() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    ASSERT(t1.write(store, 0, 2).has_value());
    auto t2 = manager->begin();
    ASSERT_EQ(std::optional<Value>{2}, t1.optimistic_read(store, 0));
    ASSERT_EQ(std::optional<Value>{1}, t2.optimistic_read(store, 0));
}

// This test is different from the above because the writer transaction is
// started after the reader
void read_ignores_later_uncommitted_write() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    auto t2 = manager->begin();
    ASSERT(t2.write(store, 0, 2).has_value());
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
    ASSERT_EQ(std::optional<Value>{2}, t2.optimistic_read(store, 0));
}

void simple_scan() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    ASSERT_EQ((std::optional<std::vector<Value>>{std::vector<Value>{1, 2, 3, 4, 5}}),
              t1.optimistic_scan(store));
    ASSERT(t1.write(store, 0, 2).has_value());
    ASSERT_EQ((std::optional<std::vector<Value>>{std::vector<Value>{2, 2, 3, 4, 5}}),
              t1.optimistic_scan(store));
}

void read_after_commit() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    ASSERT(t1.write(store, 0, 2).has_value());
    ASSERT(t1.optimistic_commit(store).has_value());
    auto t2 = manager->begin();
    ASSERT_EQ(std::optional<Value>{2}, t2.optimistic_read(store, 0));
}

void read_before_and_after_commit() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    auto t2 = manager->begin();
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
    ASSERT(t2.write(store, 0, 2).has_value());
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
    ASSERT(t2.optimistic_commit(store).has_value());
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
}

void conflicting_writes_abort_second_writer() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    auto t2 = manager->begin();
    ASSERT(t1.write(store, 0, 2).has_value());
    // Larson et al. section 2.6:
    // > This is a write-write conflict. We follow the
    // > first-writer-wins rule and force transaction T to abort.
    ASSERT_EQ(std::unexpected(WriteError::Conflict), t2.write(store, 0, 3));
    ASSERT_EQ(std::optional<Value>{2}, t1.optimistic_read(store, 0));
    ASSERT_EQ(std::optional<Value>{1}, t2.optimistic_read(store, 0));
    ASSERT(t1.optimistic_commit(store).has_value());
    ASSERT_EQ(std::unexpected(CommitError::NotSerializable), t2.optimistic_commit(store));
    auto t3 = manager->begin();
    ASSERT_EQ(std::optional<Value>{2}, t3.optimistic_read(store, 0));
}

void aborted_write_is_ignored() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    ASSERT(t1.write(store, 0, 2).has_value());
    ASSERT_EQ(std::optional<Value>{2}, t1.optimistic_read(store, 0));
    t1.abort(store);
    auto t2 = manager->begin();
    ASSERT_EQ(std::optional<Value>{1}, t2.optimistic_read(store, 0));
}

void write_after_aborted_write_succeeds() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    ASSERT(t1.write(store, 0, 2).has_value());
    ASSERT_EQ(std::optional<Value>{2}, t1.optimistic_read(store, 0));
    t1.abort(store);
    auto t2 = manager->begin();
    ASSERT_EQ(std::optional<Value>{1}, t2.optimistic_read(store, 0));
    ASSERT(t2.write(store, 0, 3).has_value());
    ASSERT_EQ(std::optional<Value>{3}, t2.optimistic_read(store, 0));
    ASSERT(t2.optimistic_commit(store).has_value());
    auto t3 = manager->begin();
    ASSERT_EQ(std::optional<Value>{3}, t3.optimistic_read(store, 0));
}

void non_repeatable_read_is_aborted() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    auto t2 = manager->begin();
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
    ASSERT(t2.write(store, 0, 2).has_value());
    ASSERT(t2.optimistic_commit(store).has_value());
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
    ASSERT_EQ(std::unexpected(CommitError::NotSerializable), t1.optimistic_commit(store));
}

void version_created_and_invalidated_within_read_transaction() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    auto t2 = manager->begin();
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
    // If committed, this write would invalidate t1
    ASSERT(t2.write(store, 0, 2).has_value());
    ASSERT_EQ(std::optional<Value>{2}, t2.optimistic_read(store, 0));
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
    t2.abort(store);
    ASSERT_EQ(std::optional<Value>{1}, t1.optimistic_read(store, 0));
    // Because t2 aborted, t1 should commit successfully
    ASSERT(t1.optimistic_commit(store).has_value());
}

void non_conflicting_writes_both_commit() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    auto t2 = manager->begin();
    ASSERT(t1.write(store, 0, 2).has_value());
    ASSERT(t2.write(store, 1, 3).has_value());
    ASSERT(t1.optimistic_commit(store).has_value());
    ASSERT(t2.optimistic_commit(store).has_value());
    auto t3 = manager->begin();
    ASSERT_EQ(std::optional<Value>(2), t3.optimistic_read(store, 0));
    ASSERT_EQ(std::optional<Value>(3), t3.optimistic_read(store, 1));
}

// Reader holds a version whose writer then aborts; it should be invisible, not throw.
void read_stale_version_from_aborted_writer() {
    const Store store({1, 2, 3, 4, 5});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin();
    ASSERT(t1.write(store, 0, 2).has_value());
    auto stale = store.get_latest_version(0);
    t1.abort(store);
    ASSERT(!stale->is_visible_at(Timestamp{100}, TxnId{100}, *manager));
    auto t2 = manager->begin();
    ASSERT_EQ(std::optional<Value>{1}, t2.optimistic_read(store, 0));
}

// Spawn N_THREADS threads. Each one reads key i 100 times then commits.
void parallel_reads_partitioned_keys() {
    const std::uint16_t N_THREADS = 256;
    std::vector<Value> initial_values(N_THREADS);
    std::iota(initial_values.begin(), initial_values.end(), 1);
    const Store store(initial_values);
    auto manager = TransactionManager::create();
    std::vector<std::thread> threads(N_THREADS);
    for (std::uint16_t i = 0; i < N_THREADS; i++) {
        threads[i] = std::thread([&manager, &store, i]() {
            Key key = i;
            auto t = manager->begin();
            for (unsigned char j = 0; j < 100; j++) {
                ASSERT_EQ(std::optional<Value>(i + 1), t.optimistic_read(store, key));
            }
            ASSERT(t.optimistic_commit(store).has_value());
        });
    }
    for (std::thread& t : threads) {
        t.join();
    }
}

// Spawn N_THREADS threads. Each one opens a transaction, writes key i, and commits 100 times.
void parallel_writes_partitioned_keys() {
    const std::uint16_t N_THREADS = 256;
    std::vector<Value> initial_values(N_THREADS);
    std::iota(initial_values.begin(), initial_values.end(), 1);
    const Store store(initial_values);
    auto manager = TransactionManager::create();
    std::vector<std::thread> threads(N_THREADS);
    for (std::uint16_t i = 0; i < N_THREADS; i++) {
        threads[i] = std::thread([&manager, &store, i]() {
            Key key = i;
            for (unsigned char j = 0; j < 100; j++) {
                auto t = manager->begin();
                ASSERT(t.write(store, key, j).has_value());
                ASSERT(t.optimistic_commit(store).has_value());
            }
        });
    }
    for (std::thread& t : threads) {
        t.join();
    }
    // Ensure all values are 99
    auto t = manager->begin();
    for (std::uint16_t i = 0; i < N_THREADS; i++) {
        ASSERT_EQ(std::optional<Value>(99), t.optimistic_read(store, i));
    }
    ASSERT(t.optimistic_commit(store).has_value());
}

// Mode-independent helpers for the stress tests. Read failures map to nullopt (caller aborts).
static std::optional<Value> read(Transaction& t, const Store& store, Key key) {
    if (t.mode() == Mode::Optimistic) {
        return t.optimistic_read(store, key);
    }
    const auto value = t.pessimistic_read(store, key);
    return value ? std::optional<Value>(*value) : std::nullopt;
}
static std::optional<std::vector<Value>> scan(Transaction& t, const Store& store) {
    if (t.mode() == Mode::Optimistic) {
        return t.optimistic_scan(store);
    }
    auto values = t.pessimistic_scan(store);
    return values ? std::optional<std::vector<Value>>(std::move(*values)) : std::nullopt;
}
static bool commit(Transaction& t, const Store& store) {
    return t.mode() == Mode::Optimistic ? t.optimistic_commit(store).has_value()
                                        : t.pessimistic_commit(store).has_value();
}

// Writers move 1 unit between random keys while readers scan. Every snapshot a reader sees, and
// the final state, must have the same total. Exercises concurrent conflicting writes and aborts.
// mode_for(thread index) picks each thread's mode, so modes can be mixed.
template <class ModeFor> void parallel_transfers_preserve_total(ModeFor mode_for) {
    constexpr std::size_t N_KEYS = 16;
    constexpr std::size_t N_WRITERS = 8;
    constexpr std::size_t N_READERS = 4;
    constexpr std::size_t TXNS_PER_WRITER = 2000;
    const Store store(std::vector<Value>(N_KEYS, 1000));
    // Unsigned wraparound keeps the total unchanged mod 2^64.
    const Value total = N_KEYS * 1000;
    auto manager = TransactionManager::create();
    std::atomic<bool> failed{false};
    std::atomic<std::size_t> commits{0};
    std::atomic<std::size_t> writers_left{N_WRITERS};
    std::vector<std::thread> threads;
    for (std::size_t i = 0; i < N_WRITERS; i++) {
        threads.emplace_back([&, i] {
            std::mt19937_64 rng(i);
            std::uniform_int_distribution<Key> dist(0, N_KEYS - 1);
            for (std::size_t j = 0; j < TXNS_PER_WRITER; j++) {
                const Key from = dist(rng);
                Key to = dist(rng);
                if (to == from) {
                    to = (to + 1) % N_KEYS;
                }
                auto t = manager->begin(mode_for(i));
                const auto a = read(t, store, from);
                const auto b = read(t, store, to);
                if (!a || !b || !t.write(store, from, *a - 1) || !t.write(store, to, *b + 1)) {
                    t.abort(store);
                    continue;
                }
                if (commit(t, store)) {
                    commits++;
                }
            }
            writers_left--;
        });
    }
    for (std::size_t i = 0; i < N_READERS; i++) {
        threads.emplace_back([&, i] {
            while (writers_left > 0) {
                auto t = manager->begin(mode_for(N_WRITERS + i));
                const auto values = scan(t, store);
                if (!values) {
                    t.abort(store);
                    continue;
                }
                if (std::accumulate(values->begin(), values->end(), Value{0}) != total) {
                    failed = true;
                }
                (void)commit(t, store);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    ASSERT(!failed);
    ASSERT(commits > 0);
    auto t = manager->begin();
    const auto values = t.optimistic_scan(store);
    ASSERT(values.has_value());
    ASSERT_EQ(total, std::accumulate(values->begin(), values->end(), Value{0}));
}

// "Doctors on call": pairs of keys start at (1, 1). A transaction reads a pair and, if both are 1,
// sets one of them to 0; another kind sets a 0 back to 1. Serializable execution keeps every pair's
// sum >= 1. Write skew (two transactions each zeroing a different key) would break it.
template <class ModeFor> void parallel_write_skew_prevented(ModeFor mode_for) {
    constexpr std::size_t N_PAIRS = 4;
    constexpr std::size_t N_THREADS = 8;
    constexpr std::size_t TXNS_PER_THREAD = 3000;
    const Store store(std::vector<Value>(2 * N_PAIRS, 1));
    auto manager = TransactionManager::create();
    std::atomic<bool> failed{false};
    std::atomic<std::size_t> zeroed{0};
    std::vector<std::thread> threads;
    for (std::size_t i = 0; i < N_THREADS; i++) {
        threads.emplace_back([&, i] {
            std::mt19937_64 rng(i);
            for (std::size_t j = 0; j < TXNS_PER_THREAD; j++) {
                const Key x = 2 * (rng() % N_PAIRS);
                const Key y = x + 1;
                auto t = manager->begin(mode_for(i));
                const auto vx = read(t, store, x);
                const auto vy = read(t, store, y);
                if (!vx || !vy) {
                    t.abort(store);
                    continue;
                }
                if (*vx + *vy < 1) {
                    failed = true;
                }
                bool ok = true;
                bool zeroing = false;
                if (*vx == 1 && *vy == 1) {
                    ok = t.write(store, rng() % 2 == 0 ? x : y, 0).has_value();
                    zeroing = true;
                } else if (*vx == 0) {
                    ok = t.write(store, x, 1).has_value();
                } else if (*vy == 0) {
                    ok = t.write(store, y, 1).has_value();
                }
                if (!ok) {
                    t.abort(store);
                    continue;
                }
                if (commit(t, store) && zeroing) {
                    zeroed++;
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    ASSERT(!failed);
    ASSERT(zeroed > 0);
    auto t = manager->begin();
    const auto values = t.optimistic_scan(store);
    ASSERT(values.has_value());
    for (std::size_t p = 0; p < N_PAIRS; p++) {
        ASSERT((*values)[2 * p] + (*values)[2 * p + 1] >= 1);
    }
}

constexpr auto ALL_OPTIMISTIC = [](std::size_t) { return Mode::Optimistic; };
constexpr auto ALL_PESSIMISTIC = [](std::size_t) { return Mode::Pessimistic; };
constexpr auto MIXED_MODES = [](std::size_t i) {
    return i % 2 == 0 ? Mode::Optimistic : Mode::Pessimistic;
};

// ---- Pessimistic transactions ----

// Pessimistic reads use the current time, so they see commits made after the transaction began.
void pessimistic_read_sees_latest_commit() {
    const Store store({1});
    auto manager = TransactionManager::create();
    auto reader = manager->begin(Mode::Pessimistic);
    auto writer = manager->begin();
    ASSERT(writer.write(store, 0, 2).has_value());
    ASSERT(writer.optimistic_commit(store).has_value());
    ASSERT_EQ(2, reader.pessimistic_read(store, 0).value());
    ASSERT(reader.pessimistic_commit(store).has_value());
}

// A writer may update a read-locked version (eager update) but can't commit while it is locked.
void read_lock_delays_writer_commit() {
    const Store store({1});
    auto manager = TransactionManager::create();
    auto reader = manager->begin(Mode::Pessimistic);
    ASSERT_EQ(1, reader.pessimistic_read(store, 0).value());
    auto writer = manager->begin(Mode::Pessimistic);
    ASSERT(writer.write(store, 0, 2).has_value());
    // The reader never finishes, so this times out (as if deadlocked) and aborts.
    ASSERT_EQ(std::unexpected(CommitError::WaitTimeout), writer.pessimistic_commit(store));
    ASSERT(reader.pessimistic_commit(store).has_value());
    auto writer2 = manager->begin(Mode::Pessimistic);
    ASSERT(writer2.write(store, 0, 3).has_value());
    ASSERT(writer2.pessimistic_commit(store).has_value());
    auto check = manager->begin();
    ASSERT_EQ(std::optional<Value>{3}, check.optimistic_read(store, 0));
}

// Optimistic writers honor read locks too.
void optimistic_writer_honors_read_lock() {
    const Store store({1});
    auto manager = TransactionManager::create();
    auto reader = manager->begin(Mode::Pessimistic);
    ASSERT_EQ(1, reader.pessimistic_read(store, 0).value());
    auto writer = manager->begin(Mode::Optimistic);
    ASSERT(writer.write(store, 0, 2).has_value());
    ASSERT_EQ(std::unexpected(CommitError::WaitTimeout), writer.optimistic_commit(store));
    ASSERT(reader.pessimistic_commit(store).has_value());
}

// Taking the first read lock on a write-locked version makes the writer wait for the reader.
void read_lock_on_write_locked_version_delays_writer() {
    const Store store({1});
    auto manager = TransactionManager::create();
    auto writer = manager->begin(Mode::Pessimistic);
    ASSERT(writer.write(store, 0, 2).has_value());
    auto reader = manager->begin(Mode::Pessimistic);
    ASSERT_EQ(1, reader.pessimistic_read(store, 0).value());
    ASSERT_EQ(std::unexpected(CommitError::WaitTimeout), writer.pessimistic_commit(store));
    ASSERT(reader.pessimistic_commit(store).has_value());
}

// After the last reader releases a write-locked version, no new read locks are allowed, so the
// writer can't be postponed again.
void no_more_read_locks_after_last_release() {
    const Store store({1});
    auto manager = TransactionManager::create();
    auto reader = manager->begin(Mode::Pessimistic);
    ASSERT_EQ(1, reader.pessimistic_read(store, 0).value());
    auto writer = manager->begin(Mode::Pessimistic);
    ASSERT(writer.write(store, 0, 2).has_value());
    ASSERT(reader.pessimistic_commit(store).has_value());
    auto late_reader = manager->begin(Mode::Pessimistic);
    ASSERT_EQ(std::unexpected(ReadError::LockFailed), late_reader.pessimistic_read(store, 0));
    late_reader.abort(store);
    ASSERT(writer.pessimistic_commit(store).has_value());
}

// Reading then writing the same key upgrades the read lock instead of waiting on ourselves.
void read_lock_upgrade() {
    const Store store({1});
    auto manager = TransactionManager::create();
    auto t = manager->begin(Mode::Pessimistic);
    ASSERT_EQ(1, t.pessimistic_read(store, 0).value());
    ASSERT(t.write(store, 0, 2).has_value());
    ASSERT_EQ(2, t.pessimistic_read(store, 0).value());
    ASSERT(t.pessimistic_commit(store).has_value());
    auto check = manager->begin();
    ASSERT_EQ(std::optional<Value>{2}, check.optimistic_read(store, 0));
}

// Write skew: each transaction reads both keys and writes a different one. Read locks are held
// until after precommit, so they wait on each other (a deadlock), and one of them times out.
void pessimistic_write_skew_is_prevented() {
    const Store store({1, 1});
    auto manager = TransactionManager::create();
    auto t1 = manager->begin(Mode::Pessimistic);
    auto t2 = manager->begin(Mode::Pessimistic);
    ASSERT_EQ(2, t1.pessimistic_read(store, 0).value() + t1.pessimistic_read(store, 1).value());
    ASSERT_EQ(2, t2.pessimistic_read(store, 0).value() + t2.pessimistic_read(store, 1).value());
    ASSERT(t1.write(store, 0, 0).has_value());
    ASSERT(t2.write(store, 1, 0).has_value());
    ASSERT_EQ(std::unexpected(CommitError::WaitTimeout), t1.pessimistic_commit(store));
    ASSERT(t2.pessimistic_commit(store).has_value());
    auto check = manager->begin();
    ASSERT_EQ((std::optional<std::vector<Value>>{std::vector<Value>{1, 0}}),
              check.optimistic_scan(store));
}

// Same write skew, but both commit concurrently. Holding read locks until after precommit means
// they wait on each other, so at most one can commit (here both usually time out). If read locks
// were released before precommit, each would clear the other's dependency and both would commit.
void pessimistic_concurrent_write_skew_is_prevented() {
    for (int round = 0; round < 20; round++) {
        const Store store({1, 1});
        auto manager = TransactionManager::create(std::chrono::milliseconds(20));
        auto t1 = manager->begin(Mode::Pessimistic);
        auto t2 = manager->begin(Mode::Pessimistic);
        ASSERT_EQ(2, t1.pessimistic_read(store, 0).value() + t1.pessimistic_read(store, 1).value());
        ASSERT_EQ(2, t2.pessimistic_read(store, 0).value() + t2.pessimistic_read(store, 1).value());
        ASSERT(t1.write(store, 0, 0).has_value());
        ASSERT(t2.write(store, 1, 0).has_value());
        std::latch start(2);
        bool c1 = false;
        bool c2 = false;
        std::thread a([&] {
            start.arrive_and_wait();
            c1 = t1.pessimistic_commit(store).has_value();
        });
        std::thread b([&] {
            start.arrive_and_wait();
            c2 = t2.pessimistic_commit(store).has_value();
        });
        a.join();
        b.join();
        ASSERT(!(c1 && c2));
        auto check = manager->begin();
        const auto values = check.optimistic_scan(store);
        ASSERT((*values)[0] + (*values)[1] >= 1);
    }
}

void pessimistic_abort_releases_locks() {
    const Store store({1});
    auto manager = TransactionManager::create();
    auto reader = manager->begin(Mode::Pessimistic);
    ASSERT_EQ(1, reader.pessimistic_read(store, 0).value());
    reader.abort(store);
    auto writer = manager->begin(Mode::Pessimistic);
    ASSERT(writer.write(store, 0, 2).has_value());
    ASSERT(writer.pessimistic_commit(store).has_value());
}

// ---- Automatic mode switching ----

// Synthetic workers whose commit rate depends on the mode: `fast` commits ~10x faster. Returns
// after `duration`, with the controller stopped.
template <class FastMode>
static void run_synthetic_workers(AdaptiveController& controller, FastMode fast,
                                  std::chrono::milliseconds duration) {
    std::atomic<bool> stop{false};
    std::vector<std::thread> workers;
    for (int i = 0; i < 4; i++) {
        workers.emplace_back([&] {
            auto& counter = controller.register_thread();
            while (!stop) {
                counter.record_commit();
                std::this_thread::sleep_for(controller.mode() == fast() ? std::chrono::microseconds(50)
                                                                        : std::chrono::microseconds(500));
            }
        });
    }
    controller.start();
    std::this_thread::sleep_for(duration);
    controller.stop();
    stop = true;
    for (auto& worker : workers) {
        worker.join();
    }
}

void adaptive_switches_to_faster_mode() {
    AdaptiveController controller({.window = std::chrono::milliseconds(10),
                                   .settle = std::chrono::milliseconds(2),
                                   .probe_every = 5,
                                   .initial = Mode::Optimistic});
    run_synthetic_workers(controller, [] { return Mode::Pessimistic; },
                          std::chrono::milliseconds(300));
    ASSERT(controller.mode() == Mode::Pessimistic);
    ASSERT(controller.switches() >= 1);
}

void adaptive_stays_in_faster_mode() {
    AdaptiveController controller({.window = std::chrono::milliseconds(10),
                                   .settle = std::chrono::milliseconds(2),
                                   .probe_every = 5,
                                   .initial = Mode::Optimistic});
    run_synthetic_workers(controller, [] { return Mode::Optimistic; },
                          std::chrono::milliseconds(300));
    ASSERT(controller.mode() == Mode::Optimistic);
    ASSERT_EQ(std::size_t{0}, controller.switches());
}

// The faster mode flips halfway through, the controller should follow it.
void adaptive_follows_changing_conditions() {
    AdaptiveController controller({.window = std::chrono::milliseconds(10),
                                   .settle = std::chrono::milliseconds(2),
                                   .probe_every = 5,
                                   .initial = Mode::Optimistic});
    const auto flip_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(300);
    run_synthetic_workers(
        controller,
        [&] {
            return std::chrono::steady_clock::now() < flip_at ? Mode::Pessimistic
                                                               : Mode::Optimistic;
        },
        std::chrono::milliseconds(600));
    ASSERT(controller.mode() == Mode::Optimistic);
    ASSERT(controller.switches() >= 2);
}

int main(int argc, char** argv) {
    if (argc != 2) {
        return 2;
    }
    try {
        if (std::string_view(argv[1]) == "simple_read_existing") {
            simple_read_existing();
            return 0;
        }
        if (std::string_view(argv[1]) == "simple_read_missing") {
            simple_read_missing();
            return 0;
        }
        if (std::string_view(argv[1]) == "read_ignores_earlier_uncommitted_write") {
            read_ignores_earlier_uncommitted_write();
            return 0;
        }
        if (std::string_view(argv[1]) == "read_ignores_later_uncommitted_write") {
            read_ignores_later_uncommitted_write();
            return 0;
        }
        if (std::string_view(argv[1]) == "simple_scan") {
            simple_scan();
            return 0;
        }
        if (std::string_view(argv[1]) == "read_after_commit") {
            read_after_commit();
            return 0;
        }
        if (std::string_view(argv[1]) == "read_before_and_after_commit") {
            read_before_and_after_commit();
            return 0;
        }
        if (std::string_view(argv[1]) == "conflicting_writes_abort_second_writer") {
            conflicting_writes_abort_second_writer();
            return 0;
        }
        if (std::string_view(argv[1]) == "aborted_write_is_ignored") {
            aborted_write_is_ignored();
            return 0;
        }
        if (std::string_view(argv[1]) == "write_after_aborted_write_succeeds") {
            write_after_aborted_write_succeeds();
            return 0;
        }
        if (std::string_view(argv[1]) == "non_repeatable_read_is_aborted") {
            non_repeatable_read_is_aborted();
            return 0;
        }
        if (std::string_view(argv[1]) ==
            "version_created_and_invalidated_within_read_transaction") {
            version_created_and_invalidated_within_read_transaction();
            return 0;
        }
        if (std::string_view(argv[1]) == "non_conflicting_writes_both_commit") {
            non_conflicting_writes_both_commit();
            return 0;
        }
        if (std::string_view(argv[1]) == "read_stale_version_from_aborted_writer") {
            read_stale_version_from_aborted_writer();
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_reads_partitioned_keys") {
            parallel_reads_partitioned_keys();
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_writes_partitioned_keys") {
            parallel_writes_partitioned_keys();
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_transfers_preserve_total") {
            parallel_transfers_preserve_total(ALL_OPTIMISTIC);
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_transfers_preserve_total_pessimistic") {
            parallel_transfers_preserve_total(ALL_PESSIMISTIC);
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_transfers_preserve_total_mixed") {
            parallel_transfers_preserve_total(MIXED_MODES);
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_write_skew_prevented_optimistic") {
            parallel_write_skew_prevented(ALL_OPTIMISTIC);
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_write_skew_prevented_pessimistic") {
            parallel_write_skew_prevented(ALL_PESSIMISTIC);
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_write_skew_prevented_mixed") {
            parallel_write_skew_prevented(MIXED_MODES);
            return 0;
        }
        if (std::string_view(argv[1]) == "pessimistic_read_sees_latest_commit") {
            pessimistic_read_sees_latest_commit();
            return 0;
        }
        if (std::string_view(argv[1]) == "read_lock_delays_writer_commit") {
            read_lock_delays_writer_commit();
            return 0;
        }
        if (std::string_view(argv[1]) == "optimistic_writer_honors_read_lock") {
            optimistic_writer_honors_read_lock();
            return 0;
        }
        if (std::string_view(argv[1]) == "read_lock_on_write_locked_version_delays_writer") {
            read_lock_on_write_locked_version_delays_writer();
            return 0;
        }
        if (std::string_view(argv[1]) == "no_more_read_locks_after_last_release") {
            no_more_read_locks_after_last_release();
            return 0;
        }
        if (std::string_view(argv[1]) == "read_lock_upgrade") {
            read_lock_upgrade();
            return 0;
        }
        if (std::string_view(argv[1]) == "pessimistic_write_skew_is_prevented") {
            pessimistic_write_skew_is_prevented();
            return 0;
        }
        if (std::string_view(argv[1]) == "pessimistic_concurrent_write_skew_is_prevented") {
            pessimistic_concurrent_write_skew_is_prevented();
            return 0;
        }
        if (std::string_view(argv[1]) == "adaptive_switches_to_faster_mode") {
            adaptive_switches_to_faster_mode();
            return 0;
        }
        if (std::string_view(argv[1]) == "adaptive_stays_in_faster_mode") {
            adaptive_stays_in_faster_mode();
            return 0;
        }
        if (std::string_view(argv[1]) == "adaptive_follows_changing_conditions") {
            adaptive_follows_changing_conditions();
            return 0;
        }
        if (std::string_view(argv[1]) == "pessimistic_abort_releases_locks") {
            pessimistic_abort_releases_locks();
            return 0;
        }
        if (std::string_view(argv[1]) == "repeated_writes") {
            repeated_writes();
            return 0;
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 2;
}
