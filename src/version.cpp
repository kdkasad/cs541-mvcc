#include "cs541_mvcc/version.hpp"
#include "cs541_mvcc/transaction.hpp"

#include <iostream>

namespace cs541_mvcc {
Version::Version(Key key, Value value, std::uint64_t begin, std::uint64_t end,
                 const Version* previous)
    : key(key), value(value), begin(begin), end(end), previous(previous) {}

// Begin and End are read with atomic loads. When a field holds a transaction ID, we
// look that transaction up. If it has already left the transaction table it has finalized the
// field (replaced its ID with a timestamp, or with infinity on abort), so we reread the field.
bool Version::is_visible_at(Timestamp ts, TxnId reader,
                            const TransactionManager& txn_manager) const {
    const bool visible_according_to_begin = [&] {
        auto b = begin.load(std::memory_order_acquire);
        while (true) {
            if (!word::is_txn(b)) {
                // Infinity (aborted version) is larger than any read time.
                return word::ts(b) <= ts;
            }
            const auto writer = word::txn(b);
            if (writer == reader) {
                return end.load(std::memory_order_acquire) == word::INFINITE;
            }
            const auto status = txn_manager.status_of(writer);
            if (!status) {
                b = begin.load(std::memory_order_acquire);
                continue;
            }
            if (const auto* committed = std::get_if<Committed>(&*status)) {
                return committed->end_ts <= ts;
            }
            if (const auto* preparing = std::get_if<Preparing>(&*status)) {
                if (preparing->end_ts > ts) {
                    // Even if the writer commits, the version begins after our read time.
                    return false;
                }
#ifndef NDEBUG
                std::cerr << "Making version invisible because the writer is preparing\n";
#endif
                return false;
            }
            // Active: its end timestamp will be after our read time. Aborted: garbage.
            return false;
        }
    }();
    if (!visible_according_to_begin) {
        return false;
    }

    auto e = end.load(std::memory_order_acquire);
    while (true) {
        if (!word::is_txn(e)) {
            // Infinity is larger than any read time.
            return ts < word::ts(e);
        }
        if (!word::has_writer(e)) {
            // Only read locked: still infinity.
            return true;
        }
        const auto writer = word::txn(e);
        const auto status = txn_manager.status_of(writer);
        if (!status) {
            e = end.load(std::memory_order_acquire);
            continue;
        }
        if (std::holds_alternative<Active>(*status)) {
            // See errata for this case. Larson paper is wrong.
            return writer != reader;
        }
        if (std::holds_alternative<Aborted>(*status)) {
            return true;
        }
        if (const auto* committed = std::get_if<Committed>(&*status)) {
            return ts < committed->end_ts;
        }
        const auto end_ts = std::get<Preparing>(*status).end_ts;
        if (ts < end_ts) {
            // Table 2: visible whether the writer commits or aborts.
            return true;
        }
#ifndef NDEBUG
        std::cerr << "Making version invisible because the writer is preparing\n";
#endif
        return false;
    }
}
}
