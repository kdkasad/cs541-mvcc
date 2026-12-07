#pragma once

#include "cs541_mvcc/timestamp.hpp"

#include <atomic>
#include <compare>
#include <cstdint>
#include <optional>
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
///   - End: the rest is a record lock:
///       bit 62      NoMoreReadLocks
///       bits 54-61  ReadLockCount
///       bits 0-53   WriteLock: ID of the transaction updating the version, or NO_WRITER.
/// A write lock with no read locks has the same encoding as a Begin transaction ID.
namespace word {
inline constexpr std::uint64_t TXN_BIT = std::uint64_t{1} << 63;
inline constexpr std::uint64_t INFINITE = TXN_BIT - 1;
inline constexpr std::uint64_t NO_MORE_READ_LOCKS = std::uint64_t{1} << 62;
inline constexpr int READ_COUNT_SHIFT = 54;
inline constexpr std::uint64_t READ_COUNT_ONE = std::uint64_t{1} << READ_COUNT_SHIFT;
inline constexpr std::uint64_t READ_COUNT_MAX = 255;
inline constexpr std::uint64_t WRITER_MASK = READ_COUNT_ONE - 1;
inline constexpr std::uint64_t NO_WRITER = WRITER_MASK;

constexpr bool is_txn(std::uint64_t w) { return (w & TXN_BIT) != 0; }
constexpr std::uint64_t of(TxnId id) { return id.value | TXN_BIT; }
constexpr std::uint64_t of(Timestamp ts) { return ts.value; }
/// Transaction ID in a Begin word, or the write lock holder in an End word.
constexpr TxnId txn(std::uint64_t w) { return TxnId{w & WRITER_MASK}; }
constexpr Timestamp ts(std::uint64_t w) { return Timestamp{w}; }

constexpr std::uint64_t lock(std::optional<TxnId> writer, std::uint64_t read_count,
                             bool no_more_read_locks) {
    return TXN_BIT | (no_more_read_locks ? NO_MORE_READ_LOCKS : 0) |
           (read_count << READ_COUNT_SHIFT) | (writer ? writer->value : NO_WRITER);
}
constexpr bool has_writer(std::uint64_t end) {
    return is_txn(end) && (end & WRITER_MASK) != NO_WRITER;
}
constexpr std::uint64_t read_count(std::uint64_t end) {
    return is_txn(end) ? (end >> READ_COUNT_SHIFT) & READ_COUNT_MAX : 0;
}
constexpr bool no_more_read_locks(std::uint64_t end) {
    return is_txn(end) && (end & NO_MORE_READ_LOCKS) != 0;
}

constexpr TxnIdOrTimestamp decode(std::uint64_t w) {
    if (is_txn(w)) {
        if ((w & WRITER_MASK) == NO_WRITER) {
            return Infinity{}; // read locked only
        }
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
    mutable std::atomic<std::uint64_t> end;
    /// The next-older version. Fixed when the version is created. Versions are never freed
    /// while the Store is alive (GC is unimplemented), so readers can follow this without locks.
    const Version* const previous;
    /// Link in the Store's list of versions unlinked by aborts, so the Store can free them.
    Version* next_retired = nullptr;

    Version(Key key, Value value, std::uint64_t begin, std::uint64_t end, const Version* previous);
    bool is_visible_at(Timestamp ts, TxnId reader, const TransactionManager& txn_manager) const;
};
}
