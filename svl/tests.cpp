#include "svl.hpp"

#include <cstdio>
#include <cstdlib>
#include <latch>
#include <random>
#include <thread>

using namespace svl;
using namespace std::chrono_literals;

#define ASSERT(cond)                                                                               \
    if (!(cond)) {                                                                                 \
        std::fprintf(stderr, "%s:%d: ASSERT(%s) failed\n", __FILE__, __LINE__, #cond);             \
        std::exit(1);                                                                              \
    }

namespace {
void abort_undoes_writes() {
    Store store({1, 2});
    auto t1 = store.begin();
    ASSERT(t1.read(1) == 2);
    ASSERT(t1.write(0, 10) && t1.write(0, 11) && t1.write(1, 12));
    ASSERT(t1.read(0) == 11);
    ASSERT(t1.read(2).error() == Error::KeyOutOfRange);
    t1.abort();
    auto t2 = store.begin();
    ASSERT(t2.read(0) == 1 && t2.read(1) == 2);
    ASSERT(t2.write(0, 5)); // locks were released
    t2.commit();
    auto t3 = store.begin();
    ASSERT(t3.read(0) == 5);
    t3.commit();
}

void isolation() {
    Store store({1}, 1ms);
    auto writer = store.begin();
    ASSERT(writer.write(0, 2));
    auto reader = store.begin();
    ASSERT(reader.read(0).error() == Error::LockTimeout); // no dirty read
    writer.commit();
    ASSERT(reader.read(0) == 2);
    auto writer2 = store.begin();
    ASSERT(writer2.write(0, 3).error() == Error::LockTimeout); // reader blocks writer
    ASSERT(reader.read(0) == 2);                                // repeatable read
    reader.commit();
    ASSERT(writer2.write(0, 3));
    writer2.commit();
}

void upgrade() {
    Store store({1}, 1ms);
    auto t1 = store.begin();
    auto t2 = store.begin();
    ASSERT(t1.read(0) == 1 && t2.read(0) == 1);
    ASSERT(t1.write(0, 3).error() == Error::LockTimeout); // t2 still reads
    t2.commit();
    ASSERT(t1.write(0, 3));
    auto t3 = store.begin();
    ASSERT(t3.read(0).error() == Error::LockTimeout);
    t1.abort();
    ASSERT(t3.read(0) == 1); // upgraded write was undone
    t3.commit();
}

void deadlock_resolves_by_timeout() {
    Store store({0, 0}, 1ms);
    std::latch both_locked(2);
    std::atomic<int> timeouts{0};
    auto worker = [&](Key first, Key second) {
        auto t = store.begin();
        ASSERT(t.write(first, 1));
        both_locked.arrive_and_wait();
        if (t.write(second, 1)) {
            t.commit();
        } else {
            ++timeouts;
            t.abort();
        }
    };
    std::thread a(worker, 0, 1), b(worker, 1, 0);
    a.join();
    b.join();
    ASSERT(timeouts >= 1);
}

/// Transfers (read then upgrade, so deadlocks happen) alongside full scans: every scan and the
/// final state must see the same total.
void parallel_transfers_preserve_total() {
    constexpr Key KEYS = 10;
    constexpr Value START = 1000;
    Store store(std::vector<Value>(KEYS, START));
    std::atomic<bool> stop{false};
    std::atomic<int> scans{0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 6; ++i) {
        threads.emplace_back([&, i] {
            std::mt19937_64 rng(i);
            for (int n = 0; n < 2000; ++n) {
                const Key from = rng() % KEYS, to = (from + 1 + rng() % (KEYS - 1)) % KEYS;
                auto t = store.begin();
                const auto a = t.read(from);
                const auto b = a ? t.read(to) : a;
                if (a && b && t.write(from, *a - 1) && t.write(to, *b + 1)) {
                    t.commit();
                } else {
                    t.abort();
                    // Without backoff, transactions that aborted together retry together.
                    std::this_thread::sleep_for(std::chrono::microseconds(rng() % 50));
                }
            }
        });
    }
    std::thread scanner([&] {
        while (!stop) {
            auto t = store.begin();
            Value sum = 0;
            Key k = 0;
            for (; k < KEYS; ++k) {
                const auto v = t.read(k);
                if (!v) {
                    break;
                }
                sum += *v;
            }
            ASSERT(k < KEYS || sum == KEYS * START);
            scans += k == KEYS;
            t.abort();
        }
    });
    for (auto& t : threads) {
        t.join();
    }
    stop = true;
    scanner.join();
    auto t = store.begin();
    Value sum = 0;
    for (Key k = 0; k < KEYS; ++k) {
        sum += *t.read(k);
    }
    ASSERT(sum == KEYS * START && scans > 0);
}
}

int main() {
    abort_undoes_writes();
    isolation();
    upgrade();
    deadlock_resolves_by_timeout();
    parallel_transfers_preserve_total();
    std::puts("all passed");
}
