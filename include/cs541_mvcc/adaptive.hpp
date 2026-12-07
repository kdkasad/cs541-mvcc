#pragma once

#include "cs541_mvcc/transaction.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace cs541_mvcc {
/// Chooses the concurrency control mode (optimistic or pessimistic) for new transactions at run
/// time, by measuring commit throughput. Runs the current mode, and every `probe_every` windows 
/// it runs the other mode for one window and keeps whichever committed faster. A large change in 
/// throughput (up or down) suggests conditions changed, so it also triggers a probe immediately.
class AdaptiveController {
public:
    struct Options {
        /// Length of one measurement window.
        std::chrono::milliseconds window{10};
        /// Start of a window that isn't measured, so transactions still running in the previous
        /// mode don't count toward the new one.
        std::chrono::milliseconds settle{2};
        /// Probe the other mode after this many windows in the current one, used to address changes 
        /// too gradual to trip change_trigger.
        unsigned probe_every = 40;
        /// Switch only if the other mode is at least this much faster (hysteresis against noise).
        double switch_margin = 0.05;
        /// Probe early if throughput moves this far (up or down, as a fraction) from the current
        /// mode's recent average.
        double change_trigger = 0.25;
        Mode initial = Mode::Optimistic;
    };

    /// One per worker thread, on its own cache line, written only by that thread.
    struct alignas(128) ThreadCounter {
        std::atomic<std::uint64_t> commits{0};
        void record_commit() {
            commits.store(commits.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
        }
    };

    struct Event {
        std::chrono::nanoseconds at; // since start()
        Mode mode;                   // mode in effect from this point on
        bool probe;                  // trying the other mode for one window
        double rate;                 // commits/s measured in the window that led to this event
    };

    AdaptiveController();
    explicit AdaptiveController(Options options);
    ~AdaptiveController();
    AdaptiveController(const AdaptiveController&) = delete;
    AdaptiveController& operator=(const AdaptiveController&) = delete;

    void start();
    void stop();
    [[nodiscard]] Mode mode() const { return mode_.load(std::memory_order_relaxed); }
    ThreadCounter& register_thread();
    /// Mode changes and probes, in order. Read after stop().
    [[nodiscard]] const std::vector<Event>& timeline() const { return timeline_; }
    /// Number of times the chosen mode changed (probes that were reverted don't count).
    [[nodiscard]] std::size_t switches() const;

private:
    void run();
    std::uint64_t total_commits();
    /// Commits per second over one window (after the settle time). Returns < 0 if stopped.
    double measure();
    void set_mode(Mode mode, bool probe, double rate);

    Options options_;
    alignas(128) std::atomic<Mode> mode_;
    std::mutex counters_mutex_;
    std::vector<std::unique_ptr<ThreadCounter>> counters_;
    std::atomic<bool> stop_{false};
    std::thread thread_;
    std::chrono::steady_clock::time_point started_;
    std::vector<Event> timeline_;
};
}
