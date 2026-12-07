#pragma once

#include "cs541_mvcc/store.hpp"
#include "cs541_mvcc/transaction.hpp"
#include "svl.hpp"

#include <memory>
#include <cstddef>
#include <cstdint>
#include <random>
#include <vector>

namespace cs541_mvcc::bench {
/// Cache-line aligned: each thread updates its own result on every transaction.
struct alignas(128) WorkloadResult {
    std::uint64_t commits = 0;
    /// write() returned WriteError::Conflict.
    std::uint64_t write_conflict_aborts = 0;
    /// optimistic_commit() returned CommitError::NotSerializable.
    std::uint64_t validation_aborts = 0;
    /// A read found no visible version (writer was preparing).
    std::uint64_t read_miss_aborts = 0;
    /// Pessimistic: a read lock couldn't be taken (writer already precommitting, or
    /// NoMoreReadLocks set).
    std::uint64_t lock_failed_aborts = 0;
    /// Commit waited too long for wait-for dependencies (presumed deadlock).
    std::uint64_t wait_timeout_aborts = 0;
    /// Begin to commit of each committed transaction (the successful attempt only).
    std::vector<std::uint64_t> commit_latencies_ns;

    [[nodiscard]] std::uint64_t aborts() const {
        return write_conflict_aborts + validation_aborts + read_miss_aborts + lock_failed_aborts +
               wait_timeout_aborts;
    }
    WorkloadResult& operator+=(const WorkloadResult& other) {
        commits += other.commits;
        write_conflict_aborts += other.write_conflict_aborts;
        validation_aborts += other.validation_aborts;
        read_miss_aborts += other.read_miss_aborts;
        lock_failed_aborts += other.lock_failed_aborts;
        wait_timeout_aborts += other.wait_timeout_aborts;
        commit_latencies_ns.insert(commit_latencies_ns.end(), other.commit_latencies_ns.begin(),
                                   other.commit_latencies_ns.end());
        return *this;
    }
};

/// What one transaction does: read `reads` random keys, then write `writes` keys.
struct TxnShape {
    std::size_t reads;
    std::size_t writes;
    /// Simulated application work (busy-wait) after each read and write, in nanoseconds.
    std::uint64_t work_ns_per_op;
    /// Read-modify-write: write (value + 1) to the first `writes` keys this transaction read,
    /// like counters or transfers. Otherwise write the sum of the reads to new random keys.
    bool read_modify_write = false;
};

/// Picks keys uniformly, or Zipf-distributed (a few keys are much hotter than the rest).
class KeyChooser {
public:
    /// zipf_theta == 0: uniform. Around 0.8-1.0: heavily skewed (key 0 is the hottest).
    explicit KeyChooser(std::size_t num_keys, double zipf_theta = 0);
    Key operator()(std::mt19937_64& rng);

private:
    std::uniform_int_distribution<Key> uniform_;
    std::uniform_real_distribution<double> unit_{0.0, 1.0};
    /// Cumulative probabilities for Zipf, shared between copies. Empty for uniform.
    std::shared_ptr<const std::vector<double>> cdf_;
};

enum class Outcome { Committed, WriteConflict, ValidationFailed, ReadMiss, LockFailed, WaitTimeout };

/// Run one transaction in `mode` with keys drawn from `key_dist`. Aborts it on any failure.
Outcome run_one_txn(const Store& store, TransactionManager& manager, Mode mode,
                    const TxnShape& shape, std::mt19937_64& rng, KeyChooser& keys);
/// The same transaction against the single-version 2PL store. A lock timeout counts as
/// WaitTimeout, the MVCC outcome for the same deadlock timeout.
Outcome run_2pl_txn(svl::Store& store, const TxnShape& shape, std::mt19937_64& rng,
                    KeyChooser& keys);
/// Count an outcome. Returns true if it was a commit.
bool record_outcome(WorkloadResult& result, Outcome outcome);

}
