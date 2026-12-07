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

// Writers move 1 unit between random keys while readers scan. Every snapshot a reader sees, and
// the final state, must have the same total. Exercises concurrent conflicting writes and aborts.
void parallel_transfers_preserve_total() {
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
                auto t = manager->begin();
                const auto a = t.optimistic_read(store, from);
                const auto b = t.optimistic_read(store, to);
                if (!a || !b || !t.write(store, from, *a - 1) || !t.write(store, to, *b + 1)) {
                    t.abort(store);
                    continue;
                }
                if (t.optimistic_commit(store).has_value()) {
                    commits++;
                }
            }
            writers_left--;
        });
    }
    for (std::size_t i = 0; i < N_READERS; i++) {
        threads.emplace_back([&, i] {
            while (writers_left > 0) {
                auto t = manager->begin();
                const auto values = t.optimistic_scan(store);
                if (!values) {
                    t.abort(store);
                    continue;
                }
                if (std::accumulate(values->begin(), values->end(), Value{0}) != total) {
                    failed = true;
                }
                (void)t.optimistic_commit(store);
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
void parallel_write_skew_prevented() {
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
                auto t = manager->begin();
                const auto vx = t.optimistic_read(store, x);
                const auto vy = t.optimistic_read(store, y);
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
                if (t.optimistic_commit(store).has_value() && zeroing) {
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
            parallel_transfers_preserve_total();
            return 0;
        }
        if (std::string_view(argv[1]) == "parallel_write_skew_prevented_optimistic") {
            parallel_write_skew_prevented();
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
