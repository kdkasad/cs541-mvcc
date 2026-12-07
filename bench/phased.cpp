#include "phased.hpp"

#include <algorithm>
#include <latch>
#include <numeric>
#include <optional>
#include <thread>

namespace cs541_mvcc::bench {
std::uint64_t PhasedResult::commits() const {
    std::uint64_t total = 0;
    for (const auto& phase : per_phase) {
        total += phase.commits;
    }
    return total;
}

std::uint64_t PhasedResult::aborts() const {
    std::uint64_t total = 0;
    for (const auto& phase : per_phase) {
        total += phase.aborts();
    }
    return total;
}

const char* policy_name(Policy policy) {
    switch (policy) {
    case Policy::Optimistic:
        return "optimistic";
    case Policy::Pessimistic:
        return "pessimistic";
    case Policy::Adaptive:
        return "adaptive";
    case Policy::Oracle:
        return "oracle";
    case Policy::TwoPL:
        return "2pl";
    }
    return "?";
}

PhasedResult run_phased(const PhasedConfig& config, Policy policy) {
    using Clock = std::chrono::steady_clock;
    std::size_t num_keys = 0;
    std::chrono::nanoseconds cycle_length{0};
    for (const auto& phase : config.phases) {
        num_keys = std::max(num_keys, phase.hot_keys);
        cycle_length += phase.duration;
    }
    const auto total_length = cycle_length * config.cycles;

    std::vector<Value> initial_values(num_keys);
    std::iota(initial_values.begin(), initial_values.end(), 0);
    const Store store(initial_values);
    std::optional<svl::Store> two_pl;
    if (policy == Policy::TwoPL) {
        two_pl.emplace(initial_values);
    }
    auto manager = TransactionManager::create();
    AdaptiveController controller(config.adaptive);

    // Per thread, per phase, per shape. WorkloadResult is cache-line aligned.
    std::vector<std::vector<std::array<WorkloadResult, 2>>> results(
        config.threads, std::vector<std::array<WorkloadResult, 2>>(config.phases.size()));
    std::latch ready(static_cast<std::ptrdiff_t>(config.threads) + 1);
    Clock::time_point start;
    std::vector<std::thread> threads;
    for (std::size_t t = 0; t < config.threads; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937_64 rng(t);
            std::vector<KeyChooser> key_dists;
            for (const auto& phase : config.phases) {
                key_dists.emplace_back(phase.hot_keys, phase.zipf_theta);
            }
            std::uniform_real_distribution<double> unit(0.0, 1.0);
            auto& counter = controller.register_thread();
            ready.arrive_and_wait();
            while (true) {
                const auto elapsed = Clock::now() - start;
                if (elapsed >= total_length) {
                    break;
                }
                // Which phase are we in?
                auto into_cycle = elapsed % cycle_length;
                std::size_t p = 0;
                while (into_cycle >= config.phases[p].duration) {
                    into_cycle -= config.phases[p].duration;
                    ++p;
                }
                const auto& phase = config.phases[p];
                const Mode mode = [&] {
                    switch (policy) {
                    case Policy::Optimistic:
                        return Mode::Optimistic;
                    case Policy::Pessimistic:
                        return Mode::Pessimistic;
                    case Policy::Adaptive:
                        return controller.mode();
                    case Policy::Oracle:
                        return phase.best_mode;
                    case Policy::TwoPL:
                        break;
                    }
                    return Mode::Optimistic;
                }();
                const bool alt = phase.alt_fraction > 0 && unit(rng) < phase.alt_fraction;
                const auto& shape = alt ? phase.alt_shape : phase.shape;
                const auto txn_start = Clock::now();
                const auto outcome = two_pl ? run_2pl_txn(*two_pl, shape, rng, key_dists[p])
                                            : run_one_txn(store, *manager, mode, shape, rng, key_dists[p]);
                // Attributed to the phase the transaction started in.
                auto& r = results[t][p][alt];
                if (record_outcome(r, outcome)) {
                    r.commit_latencies_ns.push_back(static_cast<std::uint64_t>(
                        std::chrono::nanoseconds(Clock::now() - txn_start).count()));
                    counter.record_commit();
                }
            }
        });
    }
    start = Clock::now();
    if (policy == Policy::Adaptive) {
        controller.start();
    }
    ready.arrive_and_wait();
    for (auto& thread : threads) {
        thread.join();
    }
    const std::chrono::duration<double> elapsed = Clock::now() - start;
    controller.stop();

    PhasedResult result{std::vector<WorkloadResult>(config.phases.size()),
                        std::vector<std::array<WorkloadResult, 2>>(config.phases.size()),
                        elapsed.count(), 0, {}};
    for (std::size_t t = 0; t < config.threads; ++t) {
        for (std::size_t p = 0; p < config.phases.size(); ++p) {
            for (std::size_t s = 0; s < 2; ++s) {
                result.by_shape[p][s] += results[t][p][s];
                result.per_phase[p] += results[t][p][s];
            }
        }
    }
    if (policy == Policy::Adaptive) {
        result.switches = controller.switches();
        result.timeline = controller.timeline();
    }
    return result;
}
}
