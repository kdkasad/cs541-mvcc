#pragma once

#include "cs541_mvcc/timestamp.hpp"

#include <atomic>
#include <compare>
#include <cstdint>
#include <variant>

namespace cs541_mvcc {
struct TxnId {
    std::uint64_t value;
    auto operator<=>(const TxnId&) const = default;
};
struct Infinity {
    bool operator==(const Infinity&) const = default;
};
using TxnIdOrTimestamp = std::variant<Infinity, Timestamp, TxnId>;
using Key = std::uint64_t;
using Value = std::uint64_t;
class TransactionManager;

/// A version's Begin and End fields are each one 64-bit word, so they can be 
/// read and updated atomically without locks.
///
/// Top bit clear: the rest is a timestamp. The largest timestamp means infinity.
/// Top bit set:
///   - Begin: the rest is the ID of the transaction that created the version.
///   - End: the rest is the ID of the transaction updating the version.
namespace word {
inline constexpr std::uint64_t TXN_BIT = std::uint64_t{1} << 63;
inline constexpr std::uint64_t INFINITE = TXN_BIT - 1;

constexpr bool is_txn(std::uint64_t w) { return (w & TXN_BIT) != 0; }
constexpr std::uint64_t of(TxnId id) { return id.value | TXN_BIT; }
constexpr std::uint64_t of(Timestamp ts) { return ts.value; }
constexpr TxnId txn(std::uint64_t w) { return TxnId{w & ~TXN_BIT}; }
constexpr Timestamp ts(std::uint64_t w) { return Timestamp{w}; }

constexpr TxnIdOrTimestamp decode(std::uint64_t w) {
    if (is_txn(w)) {
        return txn(w);
    }
    if (w == INFINITE) {
        return Infinity{};
    }
    return ts(w);
}
}

struct Version {
    const Key key;
    std::atomic<Value> value;
    std::atomic<std::uint64_t> begin;
    std::atomic<std::uint64_t> end;
    /// The next-older version. Fixed when the version is created. Versions are never freed
    /// while the Store is alive (GC is unimplemented), so readers can follow this without locks.
    const Version* const previous;
    /// Link in the Store's list of versions unlinked by aborts, so the Store can free them.
    Version* next_retired = nullptr;

    Version(Key key, Value value, std::uint64_t begin, std::uint64_t end, const Version* previous);
    bool is_visible_at(Timestamp ts, TxnId reader, const TransactionManager& txn_manager) const;
};
}
