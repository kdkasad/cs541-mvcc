// Usage: cs541_mvcc_suite steady|crossover|phased|all [reps [cell_ms]]
//   steady:    six fixed workloads, threads 1-16, O / P / adaptive / 2PL
//   crossover: hot-set size sweep, threads 1-16, O / P / 2PL
//   phased:    workloads that change over time, 8 and 16 threads, all five policies. The
//              oracle's mode per phase comes from calibration rows (steady O vs P, median).
#include "phased.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <random>
#include <string>
#include <string_view>
#include <vector>

using namespace cs541_mvcc;
using namespace cs541_mvcc::bench;

namespace {
constexpr std::size_t THREADS[] = {1, 2, 4, 8, 12, 16};
constexpr std::size_t PHASED_THREADS[] = {8, 16};
constexpr Policy STEADY_POLICIES[] = {Policy::Optimistic, Policy::Pessimistic, Policy::Adaptive,
                                      Policy::TwoPL};
constexpr Policy CROSSOVER_POLICIES[] = {Policy::Optimistic, Policy::Pessimistic, Policy::TwoPL};
constexpr Policy PHASED_POLICIES[] = {Policy::Optimistic, Policy::Pessimistic, Policy::Adaptive,
                                      Policy::Oracle, Policy::TwoPL};
constexpr TxnShape HOT_WARM_SHAPE{16, 8, 5000};

/// Measured length of every steady, crossover and calibration run. Each is preceded by an
/// unmeasured warm-up, so adaptive has picked its mode (first probe at 400 ms) and caches and the
/// allocator have settled for every policy.
std::chrono::milliseconds cell{1000};
constexpr std::chrono::milliseconds WARMUP{500};

/// Phase named by its parameters, so equal names mean equal workloads.
Phase ph(std::size_t keys, double theta, TxnShape shape, long ms = 0) {
    char name[64];
    std::snprintf(name, sizeof name, "k%zu_z%.2f_%zur%zuw_%lluns", keys, theta, shape.reads,
                  shape.writes, static_cast<unsigned long long>(shape.work_ns_per_op));
    return {name, std::chrono::milliseconds(ms), keys, shape, Mode::Optimistic, theta};
}

struct Steady {
    const char* name;
    Phase phase;
    /// For mixed workloads: what to call the shape and alt_shape transactions.
    const char* main_class = nullptr;
    const char* alt_class = nullptr;
};

std::vector<Steady> steady_workloads() {
    const auto mixed = [](Phase p, double alt_fraction, TxnShape alt) {
        p.alt_fraction = alt_fraction;
        p.alt_shape = alt;
        return p;
    };
    return {
        {"hot", ph(300, 0, HOT_WARM_SHAPE)},
        {"warm", ph(3000, 0, HOT_WARM_SHAPE)},
        {"zipf", ph(100000, 0.99, {8, 2, 5000})},
        // 5% of transactions are 100-read scans, which take about half the time.
        {"long_readers", mixed(ph(1000, 0, {100, 0, 1000}), 0.95, {2, 2, 1000, true}), "readers",
         "writers"},
        {"read_mostly", mixed(ph(10000, 0.9, {8, 0, 1000}), 0.1, {4, 2, 1000, true}), "readers",
         "writers"},
        {"low_contention_writes", ph(100000, 0, {2, 4, 0})},
    };
}

struct Scenario {
    std::string name;
    std::vector<Phase> phases;
    std::size_t cycles;
};

/// Hot-set size ramps 300 -> 3000 -> 300 geometrically in `steps` steps each way.
std::vector<Phase> drift(int steps, long step_ms) {
    std::vector<Phase> phases;
    for (int i = 0; i <= steps; ++i) {
        const auto keys = static_cast<std::size_t>(std::lround(300 * std::pow(10.0, double(i) / steps)));
        phases.push_back(ph(keys, 0, HOT_WARM_SHAPE, step_ms));
    }
    for (int i = steps - 1; i > 0; --i) {
        phases.push_back(phases[i]);
    }
    return phases;
}

/// Hot and warm alternating, lengths uniform in [min_ms, max_ms].
std::vector<Phase> random_lengths(unsigned seed, long min_ms, long max_ms, long total_ms) {
    std::mt19937 rng(seed);
    std::uniform_int_distribution<long> len(min_ms, max_ms);
    std::vector<Phase> phases;
    for (long t = 0; t < total_ms;) {
        const long ms = std::min(len(rng), total_ms - t);
        phases.push_back(ph(phases.size() % 2 == 0 ? 300 : 3000, 0, HOT_WARM_SHAPE, ms));
        t += ms;
    }
    return phases;
}

std::vector<Scenario> scenarios() {
    const Phase zipf_p = ph(100000, 0.99, {8, 2, 5000}, 500);
    return {
        {"hot_warm", {ph(300, 0, HOT_WARM_SHAPE, 500), ph(3000, 0, HOT_WARM_SHAPE, 500)}, 4},
        {"zipf_shape", {zipf_p, ph(100000, 1.4, {4, 4, 2000}, 500)}, 4},
        {"zipf_skew", {zipf_p, ph(100000, 1.4, {8, 2, 5000}, 500)}, 4},
        {"random_lengths", random_lengths(1, 50, 1000, 4000), 1},
        {"drift_slow", drift(16, 100), 2},
    };
}

struct SteadyResult {
    WorkloadResult all;
    /// [0] = shape, [1] = alt_shape.
    std::array<WorkloadResult, 2> by_shape;
    double seconds;
    std::size_t switches;
};

/// Runs `phase` for WARMUP and then for `cell`, and returns only the second part.
SteadyResult run_steady(Phase phase, Policy policy, std::size_t threads) {
    Phase warmup = phase;
    warmup.duration = WARMUP;
    phase.duration = cell;
    auto r = run_phased({.threads = threads, .phases = {warmup, phase}, .cycles = 1, .adaptive = {}},
                        policy);
    return {std::move(r.per_phase[1]), std::move(r.by_shape[1]),
            std::chrono::duration<double>(cell).count(), r.switches};
}

/// The q-quantile of the commit latencies, in microseconds (0 if none committed).
double percentile_us(std::vector<std::uint64_t> ns, double q) {
    if (ns.empty()) {
        return 0;
    }
    const auto nth = ns.begin() + static_cast<std::ptrdiff_t>(q * static_cast<double>(ns.size() - 1));
    std::ranges::nth_element(ns, nth);
    return static_cast<double>(*nth) / 1000;
}

void row(const char* experiment, const std::string& workload, const std::string& phase,
         const char* txn_class, Policy policy, std::size_t threads, int rep, double seconds,
         const WorkloadResult& r, std::size_t switches) {
    std::printf("%s,%s,%s,%s,%s,%zu,%d,%.3f,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%.2f,%.2f,%zu\n", experiment,
                workload.c_str(), phase.c_str(), txn_class, policy_name(policy), threads, rep, seconds,
                static_cast<unsigned long long>(r.commits), static_cast<unsigned long long>(r.aborts()),
                static_cast<unsigned long long>(r.write_conflict_aborts),
                static_cast<unsigned long long>(r.validation_aborts),
                static_cast<unsigned long long>(r.read_miss_aborts),
                static_cast<unsigned long long>(r.lock_failed_aborts),
                static_cast<unsigned long long>(r.wait_timeout_aborts),
                percentile_us(r.commit_latencies_ns, 0.5), percentile_us(r.commit_latencies_ns, 0.99),
                switches);
    std::fflush(stdout);
}

void steady(int reps) {
    const auto workloads = steady_workloads();
    for (int rep = 0; rep < reps; ++rep) {
        for (const auto& w : workloads) {
            for (const auto threads : THREADS) {
                for (const auto policy : STEADY_POLICIES) {
                    const auto r = run_steady(w.phase, policy, threads);
                    row("steady", w.name, "total", "all", policy, threads, rep, r.seconds, r.all,
                        r.switches);
                    if (w.alt_class) {
                        row("steady", w.name, "total", w.main_class, policy, threads, rep,
                            r.seconds, r.by_shape[0], r.switches);
                        row("steady", w.name, "total", w.alt_class, policy, threads, rep,
                            r.seconds, r.by_shape[1], r.switches);
                    }
                }
            }
        }
    }
}

void crossover(int reps) {
    for (int rep = 0; rep < reps; ++rep) {
        for (const std::size_t keys : {300, 500, 700, 1000, 1500, 2000, 3000, 6000, 12000}) {
            for (const auto threads : THREADS) {
                for (const auto policy : CROSSOVER_POLICIES) {
                    const auto r = run_steady(ph(keys, 0, HOT_WARM_SHAPE), policy, threads);
                    row("crossover", std::to_string(keys), "total", "all", policy, threads, rep,
                        r.seconds, r.all, 0);
                }
            }
        }
    }
}

void phased(int reps) {
    auto all = scenarios();
    for (const auto threads : PHASED_THREADS) {
        // Each distinct phase steady in O and P; the faster median is its oracle mode.
        std::map<std::string, Mode> best;
        for (const auto& s : all) {
            for (const auto& phase : s.phases) {
                if (best.contains(phase.name)) {
                    continue;
                }
                double median[2];
                for (int m = 0; m < 2; ++m) {
                    const Policy policy = m == 0 ? Policy::Optimistic : Policy::Pessimistic;
                    std::vector<double> rates;
                    for (int rep = 0; rep < reps; ++rep) {
                        const auto r = run_steady(phase, policy, threads);
                        rates.push_back(static_cast<double>(r.all.commits) / r.seconds);
                        row("calibration", phase.name, "total", "all", policy, threads, rep,
                            r.seconds, r.all, 0);
                    }
                    std::ranges::sort(rates);
                    median[m] = rates[rates.size() / 2];
                }
                best[phase.name] = median[1] > median[0] ? Mode::Pessimistic : Mode::Optimistic;
            }
        }
        for (auto& s : all) {
            for (auto& phase : s.phases) {
                phase.best_mode = best[phase.name];
            }
        }

        for (int rep = 0; rep < reps; ++rep) {
            for (const auto& s : all) {
                const PhasedConfig config{.threads = threads, .phases = s.phases, .cycles = s.cycles,
                                          .adaptive = {}};
                for (const auto policy : PHASED_POLICIES) {
                    const auto r = run_phased(config, policy);
                    // Per phase, summed over phases with the same workload.
                    std::map<std::string, std::pair<WorkloadResult, double>> by_name;
                    for (std::size_t p = 0; p < s.phases.size(); ++p) {
                        auto& [result, seconds] = by_name[s.phases[p].name];
                        result += r.per_phase[p];
                        seconds += std::chrono::duration<double>(s.phases[p].duration).count() * s.cycles;
                    }
                    for (const auto& [name, v] : by_name) {
                        row("phased", s.name, name, "all", policy, threads, rep, v.second, v.first,
                            r.switches);
                    }
                    WorkloadResult total;
                    for (const auto& p : r.per_phase) {
                        total += p;
                    }
                    row("phased", s.name, "total", "all", policy, threads, rep, r.elapsed_seconds, total,
                        r.switches);
                }
            }
        }
    }
}
}

int main(int argc, char** argv) {
    const std::string_view which = argc > 1 ? argv[1] : "";
    const int reps = argc > 2 ? std::atoi(argv[2]) : 3;
    if (argc > 3) {
        cell = std::chrono::milliseconds(std::atol(argv[3]));
    }
    if (which != "steady" && which != "crossover" && which != "phased" && which != "all") {
        std::fprintf(stderr, "usage: %s steady|crossover|phased|all [reps [cell_ms]]\n", argv[0]);
        return 2;
    }
    std::printf("experiment,workload,phase,class,policy,threads,rep,seconds,commits,aborts,"
                "write_conflict,validation,read_miss,lock_failed,wait_timeout,p50_us,p99_us,switches\n");
    if (which == "steady" || which == "all") {
        steady(reps);
    }
    if (which == "crossover" || which == "all") {
        crossover(reps);
    }
    if (which == "phased" || which == "all") {
        phased(reps);
    }
}
