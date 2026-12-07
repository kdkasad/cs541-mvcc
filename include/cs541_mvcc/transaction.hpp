#pragma once

#include "cs541_mvcc/mutex_wrapper/mutex.hpp"
#include "cs541_mvcc/version.hpp"

#include <array>
#include <atomic>
#include <chrono>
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

enum class Mode { Optimistic, Pessimistic };

class TxnMetadata {
    /// State in the top 2 bits, end timestamp in the rest.
    std::atomic<std::uint64_t> status_;
    /// Incoming wait-for dependencies: count in the low bits, NoMoreWaitFors in
    /// the top bit.
    std::atomic<std::uint64_t> wait_for_{0};
    friend class Transaction;
    friend class TransactionManager;

public:
    const TxnId id;
    const Timestamp begin_ts;
    TxnMetadata(TxnId id, Timestamp begin_ts);
    [[nodiscard]] TxnStatus status() const;
    /// Add an incoming wait-for dependency. Fails once the transaction has started to precommit.
    bool try_add_wait_for();
    void release_wait_for();
};

struct WriteEntry {
    Version* old;
    Version* new_version;
    /// The writer held a read lock on `old`, which the write lock replaced.
    bool upgraded_read_lock;
};

enum class WriteError {
    /// The given key is not in the range covered by the store.
    KeyOutOfRange,
    /// A write-write conflict happened.
    /// Another transaction updated the same key during our transaction.
    Conflict,
};
enum class ReadError {
    /// The key is out of range, or no version is visible. The transaction should abort.
    NotFound,
    /// The read lock couldn't be taken. The transaction should abort.
    LockFailed,
};
enum class CommitError {
    /// Optimistic validation failed. The transaction was aborted.
    NotSerializable,
    /// Waited too long for wait-for dependencies (likely a deadlock). The transaction was aborted.
    WaitTimeout,
};

class Transaction;
class TransactionManager {
    static constexpr std::size_t SHARDS = 64;
    /// Each thread takes transaction IDs in blocks of this size, so it doesn't touch a shared
    /// counter on every begin(). A block maps to one shard, so a thread mostly uses its own shard.
    static constexpr std::uint64_t ID_BLOCK = 1024;

    /// The global timestamp counter. It gets its own cache line.
    alignas(128) std::atomic<std::uint64_t> next_timestamp_{1};
    struct alignas(128) Shard {
        mutex_wrapper::Mutex<std::unordered_map<std::uint64_t, std::shared_ptr<TxnMetadata>>> txns;
    };
    std::array<Shard, SHARDS> shards_;
    std::chrono::microseconds wait_timeout_;

    explicit TransactionManager(std::chrono::microseconds wait_timeout);
    Shard& shard(TxnId id) const;
    void remove(TxnId id);
    friend class Transaction;

public:
    static constexpr std::chrono::microseconds DEFAULT_WAIT_TIMEOUT{100};
    /// How long a committing transaction waits for its wait-for dependencies
    /// before assuming a deadlock and aborting (the paper uses deadlock detection instead).
    static std::shared_ptr<TransactionManager>
    create(std::chrono::microseconds wait_timeout = DEFAULT_WAIT_TIMEOUT);
    /// The manager must outlive every Transaction it creates.
    Transaction begin(Mode mode = Mode::Optimistic);
    /// Status of a transaction, or nullopt if it has terminated (left the transaction table).
    /// Never returns Preparing with a pending end timestamp, waits for the timestamp instead.
    std::optional<TxnStatus> status_of(TxnId id) const;
    /// The logical read time of a pessimistic read: later than every timestamp handed out so far.
    Timestamp current_time() const;

    enum class AddWaitFor { Added, Refused, NotFound };
    AddWaitFor add_wait_for(TxnId id) const;
    void release_wait_for(TxnId id) const;
};

class Transaction {
    std::shared_ptr<TxnMetadata> metadata_;
    Mode mode_;
    /// Versions read by optimistic reads, validated at commit.
    std::vector<const Version*> read_set_;
    /// Versions read locked by pessimistic reads, released after precommit.
    std::vector<const Version*> read_locks_;
    std::unordered_map<Key, WriteEntry> write_set_;
    /// Plain pointer: a shared_ptr would bump one shared refcount on every begin and end.
    TransactionManager* manager_;
    Transaction(std::shared_ptr<TxnMetadata> metadata, Mode mode, TransactionManager* manager);
    friend class TransactionManager;
    /// Panic if called on an aborted/committed transaction
    void panic_if_not_active() const;
    void panic_if_not_mode(Mode mode) const;
    std::optional<Value> optimistic_read_impl(const Store& store, Key key);
    std::expected<Value, ReadError> pessimistic_read_impl(const Store& store, Key key);
    enum class LockResult { Locked, NotLatest, Failed };
    LockResult acquire_read_lock(const Version* version) const;
    void release_read_lock(const Version* version) const;
    void release_read_locks();
    /// Wait until no incoming wait-for dependencies remain, then refuse new ones.
    bool wait_for_dependencies() const;
    std::expected<void, CommitError> commit(const Store& store);

public:
    // allow move but not copy
    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;
    Transaction(Transaction&&) noexcept = default;
    Transaction& operator=(Transaction&&) noexcept = default;

    [[nodiscard]] Mode mode() const { return mode_; }

    std::optional<Value> optimistic_read(const Store& store, Key key);
    std::optional<std::vector<Value>> optimistic_scan(const Store& store);
    std::expected<void, CommitError> optimistic_commit(const Store& store);

    std::expected<Value, ReadError> pessimistic_read(const Store& store, Key key);
    std::expected<std::vector<Value>, ReadError> pessimistic_scan(const Store& store);
    std::expected<void, CommitError> pessimistic_commit(const Store& store);

    /// A conflict doesn't abort the transaction, the caller decides.
    std::expected<void, WriteError> write(const Store& store, Key key, Value value);
    void abort(const Store& store);
};
}
