#include "workload.hpp"

#include "cs541_mvcc/lib.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <random>

namespace cs541_mvcc::bench {
namespace {
void simulate_work(std::uint64_t ns) {
    if (ns == 0) {
        return;
    }
    const auto until = std::chrono::steady_clock::now() + std::chrono::nanoseconds(ns);
    while (std::chrono::steady_clock::now() < until) {
    }
}
}

KeyChooser::KeyChooser(std::size_t num_keys, double zipf_theta) : uniform_(0, num_keys - 1) {
    if (zipf_theta > 0) {
        std::vector<double> cdf(num_keys);
        double total = 0;
        for (std::size_t i = 0; i < num_keys; ++i) {
            total += 1.0 / std::pow(static_cast<double>(i + 1), zipf_theta);
            cdf[i] = total;
        }
        for (auto& c : cdf) {
            c /= total;
        }
        cdf_ = std::make_shared<const std::vector<double>>(std::move(cdf));
    }
}

Key KeyChooser::operator()(std::mt19937_64& rng) {
    if (!cdf_) {
        return uniform_(rng);
    }
    const auto it = std::ranges::lower_bound(*cdf_, unit_(rng));
    return static_cast<Key>(
        std::min<std::ptrdiff_t>(it - cdf_->begin(), static_cast<std::ptrdiff_t>(cdf_->size()) - 1));
}

Outcome run_one_txn(const Store& store, TransactionManager& manager, Mode mode,
                    const TxnShape& shape, std::mt19937_64& rng, KeyChooser& keys) {
    const bool optimistic = mode == Mode::Optimistic;
    auto t = manager.begin(mode);
    Value sum = 0;
    // For read-modify-write: the keys read and their values.
    std::array<std::pair<Key, Value>, 64> read_values;
    for (std::size_t i = 0; i < shape.reads; ++i) {
        const auto key = keys(rng);
        const auto value = [&]() -> std::expected<Value, ReadError> {
            if (!optimistic) {
                return t.pessimistic_read(store, key);
            }
            if (const auto v = t.optimistic_read(store, key)) {
                return *v;
            }
            return std::unexpected(ReadError::NotFound);
        }();
        if (!value) {
            t.abort(store);
            return value.error() == ReadError::LockFailed ? Outcome::LockFailed : Outcome::ReadMiss;
        }
        sum += *value;
        if (i < read_values.size()) {
            read_values[i] = {key, *value};
        }
        simulate_work(shape.work_ns_per_op);
    }
    for (std::size_t i = 0; i < shape.writes; ++i) {
        const bool rmw = shape.read_modify_write && i < shape.reads && i < read_values.size();
        const auto written = rmw ? t.write(store, read_values[i].first, read_values[i].second + 1)
                                 : t.write(store, keys(rng), sum);
        // The library doesn't abort on a failed write, so we do it here.
        if (!written && written.error() == WriteError::Conflict) {
            t.abort(store);
            return Outcome::WriteConflict;
        }
        // Writing the same key twice just overwrites our own new version (for read-modify-write
        // that's last-read-value + 1, which is still a valid serializable outcome).
        simulate_work(shape.work_ns_per_op);
    }
    const auto committed = optimistic ? t.optimistic_commit(store) : t.pessimistic_commit(store);
    if (!committed) {
        return committed.error() == CommitError::WaitTimeout ? Outcome::WaitTimeout
                                                             : Outcome::ValidationFailed;
    }
    return Outcome::Committed;
}

Outcome run_2pl_txn(svl::Store& store, const TxnShape& shape, std::mt19937_64& rng,
                    KeyChooser& keys) {
    auto t = store.begin();
    Value sum = 0;
    std::array<std::pair<Key, Value>, 64> read_values;
    for (std::size_t i = 0; i < shape.reads; ++i) {
        const auto key = keys(rng);
        const auto value = t.read(key);
        if (!value) {
            t.abort();
            return Outcome::WaitTimeout;
        }
        sum += *value;
        if (i < read_values.size()) {
            read_values[i] = {key, *value};
        }
        simulate_work(shape.work_ns_per_op);
    }
    for (std::size_t i = 0; i < shape.writes; ++i) {
        const bool rmw = shape.read_modify_write && i < shape.reads && i < read_values.size();
        const auto written = rmw ? t.write(read_values[i].first, read_values[i].second + 1)
                                 : t.write(keys(rng), sum);
        if (!written) {
            t.abort();
            return Outcome::WaitTimeout;
        }
        simulate_work(shape.work_ns_per_op);
    }
    t.commit();
    return Outcome::Committed;
}

bool record_outcome(WorkloadResult& result, Outcome outcome) {
    switch (outcome) {
    case Outcome::Committed:
        ++result.commits;
        return true;
    case Outcome::WriteConflict:
        ++result.write_conflict_aborts;
        break;
    case Outcome::ValidationFailed:
        ++result.validation_aborts;
        break;
    case Outcome::ReadMiss:
        ++result.read_miss_aborts;
        break;
    case Outcome::LockFailed:
        ++result.lock_failed_aborts;
        break;
    case Outcome::WaitTimeout:
        ++result.wait_timeout_aborts;
        break;
    }
    return false;
}
}
