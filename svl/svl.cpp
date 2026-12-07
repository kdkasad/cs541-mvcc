#include "svl.hpp"

#include <algorithm>
#include <thread>
#include <utility>

namespace svl {
namespace {
/// Calls take(), with the slot's mutex held, until it returns true or `timeout` passes.
template <class Slot, class Take>
bool acquire(Slot& s, std::chrono::microseconds timeout, Take take) {
    const auto attempt = [&] {
        std::lock_guard lock(s.m);
        return take();
    };
    if (attempt()) {
        return true;
    }
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (true) {
        for (int i = 0; i < 64; i++) {
            if (attempt()) {
                return true;
            }
        }
        if (std::chrono::steady_clock::now() > deadline) {
            return false;
        }
        std::this_thread::yield();
    }
}
}

Store::Store(const std::vector<Value>& values, std::chrono::microseconds wait_timeout)
    : slots_(values.size()), wait_timeout_(wait_timeout) {
    for (std::size_t i = 0; i < values.size(); ++i) {
        slots_[i].value = values[i];
    }
}

Transaction Store::begin() { return Transaction(*this); }

std::expected<Value, Error> Transaction::read(Key key) {
    if (key >= store_->slots_.size()) {
        return std::unexpected(Error::KeyOutOfRange);
    }
    auto& s = store_->slots_[key];
    if (std::ranges::find(held_, key, &Held::key) == held_.end()) {
        const bool locked = acquire(s, store_->wait_timeout_, [&] {
            if (s.writer) {
                return false;
            }
            ++s.readers;
            return true;
        });
        if (!locked) {
            return std::unexpected(Error::LockTimeout);
        }
        held_.push_back({key, false, 0});
    }
    return s.value;
}

std::expected<void, Error> Transaction::write(Key key, Value value) {
    if (key >= store_->slots_.size()) {
        return std::unexpected(Error::KeyOutOfRange);
    }
    auto& s = store_->slots_[key];
    auto held = std::ranges::find(held_, key, &Held::key);
    if (held == held_.end() || !held->exclusive) {
        const bool upgrade = held != held_.end();
        // An upgrade waits until we're the only reader; two upgraders deadlock and time out.
        const bool locked = acquire(s, store_->wait_timeout_, [&] {
            if (s.writer || s.readers != (upgrade ? 1 : 0)) {
                return false;
            }
            s.readers = 0;
            s.writer = true;
            return true;
        });
        if (!locked) {
            return std::unexpected(Error::LockTimeout);
        }
        if (upgrade) {
            *held = {key, true, s.value};
        } else {
            held_.push_back({key, true, s.value});
        }
    }
    s.value = value;
    return {};
}

void Transaction::release_all() {
    for (const auto& held : std::exchange(held_, {})) {
        auto& s = store_->slots_[held.key];
        std::lock_guard lock(s.m);
        if (held.exclusive) {
            s.writer = false;
        } else {
            --s.readers;
        }
    }
}

void Transaction::commit() { release_all(); }

void Transaction::abort() {
    for (const auto& held : held_) {
        if (held.exclusive) {
            store_->slots_[held.key].value = held.old;
        }
    }
    release_all();
}
}
