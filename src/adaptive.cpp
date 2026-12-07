#include "cs541_mvcc/adaptive.hpp"

#include <cmath>
#include <stdexcept>

namespace cs541_mvcc {
namespace {
Mode other(Mode mode) { return mode == Mode::Optimistic ? Mode::Pessimistic : Mode::Optimistic; }
}

AdaptiveController::AdaptiveController() : AdaptiveController(Options{}) {}

AdaptiveController::AdaptiveController(Options options)
    : options_(options), mode_(options.initial) {
    if (options_.settle >= options_.window) {
        throw std::invalid_argument("settle must be shorter than window");
    }
}

AdaptiveController::~AdaptiveController() { stop(); }

void AdaptiveController::start() {
    started_ = std::chrono::steady_clock::now();
    timeline_.push_back({std::chrono::nanoseconds(0), options_.initial, false, 0});
    thread_ = std::thread([this] { run(); });
}

void AdaptiveController::stop() {
    stop_ = true;
    if (thread_.joinable()) {
        thread_.join();
    }
}

AdaptiveController::ThreadCounter& AdaptiveController::register_thread() {
    std::lock_guard guard(counters_mutex_);
    return *counters_.emplace_back(std::make_unique<ThreadCounter>());
}

std::size_t AdaptiveController::switches() const {
    std::size_t count = 0;
    Mode chosen = options_.initial;
    for (const auto& event : timeline_) {
        if (!event.probe && event.mode != chosen) {
            ++count;
            chosen = event.mode;
        }
    }
    return count;
}

std::uint64_t AdaptiveController::total_commits() {
    std::lock_guard guard(counters_mutex_);
    std::uint64_t total = 0;
    for (const auto& counter : counters_) {
        total += counter->commits.load(std::memory_order_relaxed);
    }
    return total;
}

double AdaptiveController::measure() {
    std::this_thread::sleep_for(options_.settle);
    const auto start_commits = total_commits();
    const auto start_time = std::chrono::steady_clock::now();
    std::this_thread::sleep_for(options_.window - options_.settle);
    if (stop_) {
        return -1;
    }
    const auto commits = total_commits() - start_commits;
    const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start_time;
    return static_cast<double>(commits) / elapsed.count();
}

void AdaptiveController::set_mode(Mode mode, bool probe, double rate) {
    mode_.store(mode, std::memory_order_relaxed);
    timeline_.push_back({std::chrono::steady_clock::now() - started_, mode, probe, rate});
}

void AdaptiveController::run() {
    Mode current = options_.initial;
    double average = -1; // recent throughput of the current mode
    unsigned windows_since_probe = 0;
    while (!stop_) {
        const double rate = measure();
        if (rate < 0) {
            return;
        }
        const bool changed =
            average > 0 && std::abs(rate - average) > average * options_.change_trigger;
        average = average < 0 ? rate : 0.7 * average + 0.3 * rate;
        if (++windows_since_probe < options_.probe_every && !changed) {
            continue;
        }
        // run the other mode for one window and compare against the window just measured
        windows_since_probe = 0;
        set_mode(other(current), true, rate);
        const double other_rate = measure();
        if (other_rate < 0) {
            // if stopped mid-probe, leave the chosen mode in effect
            set_mode(current, false, rate);
            return;
        }
        if (other_rate > rate * (1 + options_.switch_margin)) {
            current = other(current);
            average = other_rate;
        }
        set_mode(current, false, other_rate);
    }
}
}
