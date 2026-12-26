#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

enum class BackendType
{
	FileSystem,
	SQLite,
	Hybrid
};

enum class MessageState
{
	Ready,
	Inflight,
	Delayed,
	Dlq,
	Archived
};

struct RetryPolicy
{
	int32_t limit = 0;
	std::string backoff;
	int32_t initial_delay_sec = 0;
	int32_t max_delay_sec = 0;
};

struct DlqPolicy
{
	bool enabled = false;
	std::string queue;
	int32_t retention_days = 0;
	bool restart_ttl_on_reprocess = true;
};

struct QueuePolicy
{
	int32_t visibility_timeout_sec = 0;
	int32_t ttl_sec = 0;             // 0 = disabled (no TTL)
	RetryPolicy retry;
	DlqPolicy dlq;
};

struct FileSystemConfig
{
	std::string root;
	std::string inbox_dir;
	std::string processing_dir;
	std::string archive_dir;
	std::string dlq_dir;
	std::string meta_dir;
	int64_t max_messages_per_queue = 0;  // 0 = unlimited
};

struct SQLiteConfig
{
	std::string db_path;
	std::string kv_table;
	std::string message_index_table;
	int32_t busy_timeout_ms = 0;
	std::string journal_mode;
	std::string synchronous;
};

struct BackendConfig
{
	BackendType type = BackendType::SQLite;
	FileSystemConfig filesystem;
	SQLiteConfig sqlite;
	std::string failed_root;
};

struct MessageEnvelope
{
	std::string key;
	std::string message_id;
	std::string queue;
	std::string payload_json;
	std::string attributes_json;
	int32_t priority = 0;
	int32_t attempt = 0;
	int64_t created_at_ms = 0;
	int64_t available_at_ms = 0;
	int64_t expired_at_ms = 0;       // 0 = no TTL (unlimited)
	std::string target_consumer_id;  // empty = any consumer, value = specific consumer only
};

struct LeaseToken
{
	std::string lease_id;
	std::string message_key;
	std::string consumer_id;
	int64_t lease_until_ms = 0;
};

struct LeaseResult
{
	bool leased = false;
	std::optional<MessageEnvelope> message;
	std::optional<LeaseToken> lease;
	std::optional<std::string> error;
};

struct QueueMetrics
{
	uint64_t ready = 0;
	uint64_t inflight = 0;
	uint64_t delayed = 0;
	uint64_t dlq = 0;
};

struct ExpiredLeaseInfo
{
	std::string message_key;
	std::string queue;
	int32_t attempt = 0;
};

struct DlqMessageInfo
{
	std::string message_key;
	std::string queue;
	std::string reason;
	int64_t dlq_at_ms = 0;
	int32_t attempt = 0;
};

// Consistency check structures for Hybrid/FileSystem backends
enum class ConsistencyIssueType
{
	OrphanPayload,    // Payload file exists but no index entry
	MissingPayload,   // Index entry exists but payload file missing
	InvalidState,     // Index entry has invalid state
	StaleArchive      // Old archive file that can be cleaned
};

struct ConsistencyIssue
{
	ConsistencyIssueType type;
	std::string queue;
	std::string message_key;
	std::string payload_path;
	std::string description;
};

struct ConsistencyReport
{
	int32_t orphan_payloads = 0;
	int32_t missing_payloads = 0;
	int32_t invalid_states = 0;
	int32_t stale_archives = 0;
	std::vector<ConsistencyIssue> issues;
};

// The error of ack(), nack() and extend_lease() if the caller does not hold the lease. The consumer gives the message up then,
// so a store must be certain. After any other error the consumer may try again.
constexpr const char* lease_not_held = "lease not held, already expired, or held by another consumer";

// The error of enqueue() and batch_enqueue() starts with this if the queue has no room. Nothing has been stored then.
constexpr const char* queue_full = "queue is full";

class BackendAdapter
{
public:
	virtual ~BackendAdapter(void) = default;

	virtual auto open(const BackendConfig& config) -> std::tuple<bool, std::optional<std::string>> = 0;
	virtual auto close(void) -> void = 0;

	virtual auto enqueue(const MessageEnvelope& message) -> std::tuple<bool, std::optional<std::string>> = 0;
	virtual auto lease_next(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec)
		-> LeaseResult = 0;
	virtual auto ack(const LeaseToken& lease) -> std::tuple<bool, std::optional<std::string>> = 0;
	// retry_limit >= 0 caps explicit requeue: when the message's attempt has reached it, the
	// nack is routed to DLQ instead of ready, preventing a poison-message loop. -1 disables
	// the cap, which the daemon never does. (Defect D-06) Without dlq_enabled such a message is saved as by move_to_file() instead.
	// A nack with requeue = false goes to the DLQ even without dlq_enabled.
	virtual auto nack(const LeaseToken& lease, const std::string& reason, const bool& requeue, int32_t retry_limit = -1,
		bool dlq_enabled = true) -> std::tuple<bool, std::optional<std::string>> = 0;
	virtual auto extend_lease(const LeaseToken& lease, const int32_t& visibility_timeout_sec)
		-> std::tuple<bool, std::optional<std::string>> = 0;

	virtual auto load_policy(const std::string& queue) -> std::tuple<std::optional<QueuePolicy>, std::optional<std::string>> = 0;
	virtual auto save_policy(const std::string& queue, const QueuePolicy& policy) -> std::tuple<bool, std::optional<std::string>> = 0;

	virtual auto metrics(const std::string& queue) -> std::tuple<QueueMetrics, std::optional<std::string>> = 0;

	virtual auto recover_expired_leases(void) -> std::tuple<int32_t, std::optional<std::string>> = 0;
	virtual auto process_delayed_messages(void) -> std::tuple<int32_t, std::optional<std::string>> = 0;

	// Methods for QueueManager retry/DLQ handling
	virtual auto get_expired_inflight_messages(void) -> std::tuple<std::vector<ExpiredLeaseInfo>, std::optional<std::string>> = 0;
	// delay_message() and move_to_dlq() are only for messages from get_expired_inflight_messages(). A store may refuse one that
	// has been leased again since then.
	virtual auto delay_message(const std::string& message_key, int64_t delay_ms) -> std::tuple<bool, std::optional<std::string>> = 0;
	virtual auto move_to_dlq(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>> = 0;
	// Removes an inflight message whose lease has expired, after it has been saved as a file under failed_root. If it cannot be
	// saved, it stays. A damaged message goes to the DLQ, and a request that was cut short is finished instead.
	virtual auto move_to_file(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>>
	{
		(void)message_key;
		(void)reason;
		return { false, "saving messages as files is not supported" };
	}

	// DLQ management
	virtual auto list_dlq_messages(const std::string& queue, int32_t limit) -> std::tuple<std::vector<DlqMessageInfo>, std::optional<std::string>> = 0;
	// restart_ttl_sec >= 0 restarts the TTL of the message with this many seconds (0 = no TTL). -1 keeps its expiry, and a
	// message that has expired is refused.
	virtual auto reprocess_dlq_message(const std::string& message_key, int32_t restart_ttl_sec = -1)
		-> std::tuple<bool, std::optional<std::string>> = 0;

	// TTL: purge expired messages (ready/delayed only, not inflight)
	virtual auto purge_expired_messages(void) -> std::tuple<int32_t, std::optional<std::string>> = 0;

	// DLQ retention: purge DLQ messages whose dlq_at is at or before older_than_ms for a queue.
	// Non-pure with a no-op default so backends without DLQ-retention support (and test mocks)
	// remain valid; real backends override it. Returns the number purged. (Defect D-07)
	virtual auto purge_dlq_messages(const std::string& queue, int64_t older_than_ms)
		-> std::tuple<int32_t, std::optional<std::string>>
	{
		(void)queue;
		(void)older_than_ms;
		return { 0, std::nullopt };
	}

	// Batch operations (default: iterate single operations)
	virtual auto batch_enqueue(const std::vector<MessageEnvelope>& messages)
		-> std::tuple<int32_t, std::optional<std::string>>
	{
		int32_t success_count = 0;
		std::optional<std::string> first_error;
		for (const auto& msg : messages)
		{
			auto [ok, error] = enqueue(msg);
			if (ok)
			{
				success_count++;
			}
			else if (!first_error.has_value())
			{
				// Surface the first backend failure instead of silently swallowing it, so
				// callers can distinguish a failed batch from a fully-published one. (D-21)
				first_error = error.value_or("enqueue failed");
			}
		}
		return { success_count, first_error };
	}

	virtual auto batch_lease_next(const std::string& queue, const std::string& consumer_id,
		const int32_t& visibility_timeout_sec, int32_t max_messages)
		-> std::tuple<std::vector<LeaseResult>, std::optional<std::string>>
	{
		std::vector<LeaseResult> results;
		for (int32_t i = 0; i < max_messages; ++i)
		{
			auto result = lease_next(queue, consumer_id, visibility_timeout_sec);
			if (result.error.has_value())
			{
				return { results, result.error };
			}
			if (!result.leased)
			{
				break;
			}
			results.push_back(result);
		}
		return { results, std::nullopt };
	}

	// Consistency check and repair (optional, for Hybrid/FileSystem backends)
	virtual auto check_consistency(const std::string& queue = "")
		-> std::tuple<ConsistencyReport, std::optional<std::string>>
	{
		return { ConsistencyReport{}, "not supported" };
	}

	virtual auto repair_consistency(const ConsistencyReport& report)
		-> std::tuple<int32_t, std::optional<std::string>>
	{
		return { 0, "not supported" };
	}
};
