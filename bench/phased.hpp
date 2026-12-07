#pragma once

#include "workload.hpp"

#include "cs541_mvcc/adaptive.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <string>
#include <vector>

namespace cs541_mvcc::bench {
/// One phase of a workload whose conditions change over time.
struct Phase {
    std::string name;
    std::chrono::milliseconds duration;
    /// Keys are drawn from [0, hot_keys). Fewer keys means more contention.
    std::size_t hot_keys;
    TxnShape shape;
    /// The mode that wins this phase when run alone (used by the Oracle policy).
    Mode best_mode;
    /// 0 = uniform over the hot keys. See KeyChooser.
    double zipf_theta = 0;
    /// This fraction of transactions use alt_shape instead of shape (e.g. writers mixed in
    /// with long readers). PhasedResult::by_shape keeps the two apart.
    double alt_fraction = 0;
    TxnShape alt_shape{};
};

/// How each transaction's mode is chosen.
enum class Policy {
    Optimistic,
    Pessimistic,
    /// AdaptiveController decides at run time.
    Adaptive,
    /// Switches to each phase's best_mode exactly at phase boundaries. An upper bound that a
    /// real switcher (which doesn't know the schedule) can't reach.
    Oracle,
    /// The single-version strict 2PL store (svl) instead of MVCC, for comparison.
    TwoPL,
};

struct PhasedConfig {
    std::size_t threads;
    std::vector<Phase> phases;
    /// The phases repeat this many times.
    std::size_t cycles;
    AdaptiveController::Options adaptive;
};

struct PhasedResult {
    /// Indexed by phase (summed over cycles).
    std::vector<WorkloadResult> per_phase;
    /// per_phase split by transaction shape: [0] = shape, [1] = alt_shape.
    std::vector<std::array<WorkloadResult, 2>> by_shape;
    double elapsed_seconds = 0;
    std::size_t switches = 0;
    std::vector<AdaptiveController::Event> timeline;

    [[nodiscard]] std::uint64_t commits() const;
    [[nodiscard]] std::uint64_t aborts() const;
};

PhasedResult run_phased(const PhasedConfig& config, Policy policy);
const char* policy_name(Policy policy);
}
