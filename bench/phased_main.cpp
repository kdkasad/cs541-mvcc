// Runs a workload whose contention changes over time under each policy and compares commits.
#include "phased.hpp"

#include <cstdio>
#include <cstring>
#include <string_view>

using namespace cs541_mvcc;
using namespace cs541_mvcc::bench;
using namespace std::chrono_literals;

namespace {
// Same transaction shape in both phases; only the size of the hot set changes. Found by sweeping
// work/op x keys x reads/writes at 8 threads. With 5 us of work per operation, optimistic wins
// on 300 hot keys (~1.7x: pessimistic deadlocks) and pessimistic wins on 3000 (~1.16x:
// optimistic wastes work on aborts).
PhasedConfig hot_cold_config() {
    const TxnShape shape{16, 8, 5000};
    return PhasedConfig{
        .threads = 8,
        .phases = {{"hot (300 keys)", 500ms, 300, shape, Mode::Optimistic},
                   {"warm (3000 keys)", 500ms, 3000, shape, Mode::Pessimistic}},
        .cycles = 4,
        .adaptive = {},
    };
}

void print_timeline(const PhasedResult& result) {
    for (const auto& event : result.timeline) {
        std::printf("  %8.1f ms  %-11s %s (previous window %.0f commits/s)\n",
                    std::chrono::duration<double, std::milli>(event.at).count(),
                    event.mode == Mode::Optimistic ? "optimistic" : "pessimistic",
                    event.probe ? "probe" : "chosen", event.rate);
    }
}
}

int main(int argc, char** argv) {
    bool csv = false;
    bool timeline = false;
    int repetitions = 3;
    std::size_t threads = 8;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--csv") {
            csv = true;
        } else if (arg == "--timeline") {
            timeline = true;
        } else if (arg == "--reps" && i + 1 < argc) {
            repetitions = std::atoi(argv[++i]);
        } else if (arg == "--threads" && i + 1 < argc) {
            threads = std::stoul(argv[++i]);
        } else {
            std::fprintf(stderr, "usage: %s [--csv] [--timeline] [--reps N] [--threads N]\n", argv[0]);
            return 2;
        }
    }
    auto config = hot_cold_config();
    config.threads = threads;
    if (csv) {
        std::printf("rep,policy,phase,commits,aborts,commits_per_s,switches\n");
    }
    for (int rep = 0; rep < repetitions; ++rep) {
        for (const auto policy :
             {Policy::Optimistic, Policy::Pessimistic, Policy::Adaptive, Policy::Oracle}) {
            const auto result = run_phased(config, policy);
            const double phase_seconds = result.elapsed_seconds / config.phases.size();
            if (csv) {
                for (std::size_t p = 0; p < config.phases.size(); ++p) {
                    const auto& r = result.per_phase[p];
                    std::printf("%d,%s,%s,%llu,%llu,%.0f,%zu\n", rep, policy_name(policy),
                                config.phases[p].name.c_str(),
                                static_cast<unsigned long long>(r.commits),
                                static_cast<unsigned long long>(r.aborts()),
                                r.commits / phase_seconds, result.switches);
                }
                std::printf("%d,%s,total,%llu,%llu,%.0f,%zu\n", rep, policy_name(policy),
                            static_cast<unsigned long long>(result.commits()),
                            static_cast<unsigned long long>(result.aborts()),
                            result.commits() / result.elapsed_seconds, result.switches);
            } else {
                std::printf("rep %d  %-11s  %8.0f commits/s", rep, policy_name(policy),
                            result.commits() / result.elapsed_seconds);
                for (std::size_t p = 0; p < config.phases.size(); ++p) {
                    std::printf("  | %s: %7.0f/s", config.phases[p].name.c_str(),
                                result.per_phase[p].commits / phase_seconds);
                }
                if (policy == Policy::Adaptive) {
                    std::printf("  | %zu switches", result.switches);
                }
                std::printf("\n");
                if (timeline && policy == Policy::Adaptive) {
                    print_timeline(result);
                }
            }
            std::fflush(stdout);
        }
    }
}
