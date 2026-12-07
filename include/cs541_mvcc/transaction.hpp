#pragma once

#include "cs541_mvcc/mutex_wrapper/mutex.hpp"
#include "cs541_mvcc/version.hpp"

#include <array>
#include <atomic>
#include <expected>
#include <memory>
#include <optional>
#include <unordered_map>
#include <variant>
#include <vector>

namespace cs541_mvcc {
class Store;
struct Active {};
struct Aborted {};
struct Preparing {
    Timestamp end_ts;
};
struct Committed {
    Timestamp end_ts;
};
using TxnStatus = std::variant<Active, Aborted, Preparing, Committed>;

class TxnMetadata {
    /// State in the top 2 bits, end timestamp in the rest.
    std::atomic<std::uint64_t> status_;
    friend class Transaction;
    friend class TransactionManager;

public:
    const TxnId id;
    const Timestamp begin_ts;
    TxnMetadata(TxnId id, Timestamp begin_ts);
    [[nodiscard]] TxnStatus status() const;
};

struct WriteEntry {
    Version* old;
    Version* new_version;
};

enum class WriteError {
    /// The given key is not in the range covered by the store.
    KeyOutOfRange,
    /// A write-write conflict happened.
    /// Another transaction updated the same key during our transaction.
    Conflict,
};
enum class CommitError {
    /// Optimistic validation failed. The transaction was aborted.
    NotSerializable,
};

class Transaction;
class TransactionManager {
    static constexpr std::size_t SHARDS = 64;
    /// Each thread takes transaction IDs in blocks of this size, so it doesn't touch a shared
    /// counter on every begin(). A block maps to one shard, so a thread mostly uses its own shard.
    static constexpr std::uint64_t ID_BLOCK = 1024;

    /// The global timestamp counter, which gets its own cache line.
    alignas(128) std::atomic<std::uint64_t> next_timestamp_{1};
    struct alignas(128) Shard {
        mutex_wrapper::Mutex<std::unordered_map<std::uint64_t, std::shared_ptr<TxnMetadata>>> txns;
    };
    std::array<Shard, SHARDS> shards_;

    TransactionManager() = default;
    Shard& shard(TxnId id) const;
    void remove(TxnId id);
    friend class Transaction;

public:
    static std::shared_ptr<TransactionManager> create();
    /// The manager must outlive every Transaction it creates.
    Transaction begin();
    /// Status of a transaction, or nullopt if it has terminated (left the transaction table).
    /// Never returns Preparing with a pending end timestamp, waits for the timestamp instead.
    std::optional<TxnStatus> status_of(TxnId id) const;
};

class Transaction {
    std::shared_ptr<TxnMetadata> metadata_;
    /// Versions read by optimistic reads, validated at commit.
    std::vector<const Version*> read_set_;
    std::unordered_map<Key, WriteEntry> write_set_;
    /// Plain pointer: a shared_ptr would bump one shared refcount on every begin and end.
    TransactionManager* manager_;
    Transaction(std::shared_ptr<TxnMetadata> metadata, TransactionManager* manager);
    friend class TransactionManager;
    /// Panic if called on an aborted/committed transaction
    void panic_if_not_active() const;
    std::optional<Value> optimistic_read_impl(const Store& store, Key key);
    std::expected<void, CommitError> commit(const Store& store);

public:
    // allow move but not copy
    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;
    Transaction(Transaction&&) noexcept = default;
    Transaction& operator=(Transaction&&) noexcept = default;

    std::optional<Value> optimistic_read(const Store& store, Key key);
    std::optional<std::vector<Value>> optimistic_scan(const Store& store);
    std::expected<void, CommitError> optimistic_commit(const Store& store);

    /// A conflict doesn't abort the transaction, the caller decides.
    std::expected<void, WriteError> write(const Store& store, Key key, Value value);
    void abort(const Store& store);
};
}
