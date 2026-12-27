#pragma once

#include "BackendAdapter.h"

#include <filesystem>
#include <functional>
#include <map>
#include <mutex>
#include <string>

class FileSystemAdapter : public BackendAdapter
{
public:
	FileSystemAdapter(void);
	~FileSystemAdapter(void) override;

	auto open(const BackendConfig& config) -> std::tuple<bool, std::optional<std::string>> override;
	auto close(void) -> void override;

	auto enqueue(const MessageEnvelope& message) -> std::tuple<bool, std::optional<std::string>> override;
	auto batch_enqueue(const std::vector<MessageEnvelope>& messages) -> std::tuple<int32_t, std::optional<std::string>> override;
	auto lease_next(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec)
		-> LeaseResult override;
	auto batch_lease_next(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec,
		int32_t max_messages) -> std::tuple<std::vector<LeaseResult>, std::optional<std::string>> override;
	auto ack(const LeaseToken& lease) -> std::tuple<bool, std::optional<std::string>> override;
	auto nack(const LeaseToken& lease, const std::string& reason, const bool& requeue, int32_t retry_limit = -1,
		bool dlq_enabled = true) -> std::tuple<bool, std::optional<std::string>> override;
	auto extend_lease(const LeaseToken& lease, const int32_t& visibility_timeout_sec)
		-> std::tuple<bool, std::optional<std::string>> override;

	auto load_policy(const std::string& queue) -> std::tuple<std::optional<QueuePolicy>, std::optional<std::string>> override;
	auto save_policy(const std::string& queue, const QueuePolicy& policy) -> std::tuple<bool, std::optional<std::string>> override;

	auto metrics(const std::string& queue) -> std::tuple<QueueMetrics, std::optional<std::string>> override;

	auto recover_expired_leases(void) -> std::tuple<int32_t, std::optional<std::string>> override;
	auto process_delayed_messages(void) -> std::tuple<int32_t, std::optional<std::string>> override;

	auto get_expired_inflight_messages(void) -> std::tuple<std::vector<ExpiredLeaseInfo>, std::optional<std::string>> override;
	auto delay_message(const std::string& message_key, int64_t delay_ms) -> std::tuple<bool, std::optional<std::string>> override;
	auto move_to_dlq(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>> override;
	auto move_to_file(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>> override;

	auto list_dlq_messages(const std::string& queue, int32_t limit) -> std::tuple<std::vector<DlqMessageInfo>, std::optional<std::string>> override;
	auto reprocess_dlq_message(const std::string& message_key, int32_t restart_ttl_sec = -1) -> std::tuple<bool, std::optional<std::string>> override;

	auto purge_expired_messages(void) -> std::tuple<int32_t, std::optional<std::string>> override;
	auto purge_dlq_messages(const std::string& queue, int64_t older_than_ms) -> std::tuple<int32_t, std::optional<std::string>> override;

private:
	// Directory structure
	auto ensure_directories(void) -> std::tuple<bool, std::optional<std::string>>;
	auto ensure_queue_directories(const std::string& queue) -> std::tuple<bool, std::optional<std::string>>;
	auto build_queue_path(const std::string& queue, const std::string& sub_dir, const std::string& filename = "") -> std::string;
	auto build_meta_path(const std::string& filename = "") -> std::string;
	auto build_lease_path(const std::string& message_key) -> std::string;
	auto list_queue_names(void) -> std::tuple<std::vector<std::string>, std::optional<std::string>>;

	// File operations (atomic write)
	auto atomic_write(const std::string& target_path, const std::string& content) -> std::tuple<bool, std::optional<std::string>>;
	auto read_file(const std::string& file_path) -> std::tuple<std::optional<std::string>, std::optional<std::string>>;
	auto move_file(const std::string& src, const std::string& dest) -> std::tuple<bool, std::optional<std::string>>;
	auto delete_file(const std::string& file_path) -> std::tuple<bool, std::optional<std::string>>;
	auto is_missing(const std::string& file_path) -> bool;
	enum class Record
	{
		Message,
		Lease
	};
	auto visit_json_files(const std::string& dir_path, const std::function<void(const std::filesystem::path&)>& visit, Record record = Record::Message)
		-> std::optional<std::string>;
	auto list_json_files(const std::string& dir_path, Record record = Record::Message)
		-> std::tuple<std::vector<std::string>, std::optional<std::string>>;

	// Message serialization
	auto serialize_envelope(const MessageEnvelope& envelope) -> std::string;
	auto deserialize_envelope(const std::string& json_content, const std::string& file_path) -> std::tuple<std::optional<MessageEnvelope>, std::optional<std::string>>;

	// Lease meta operations
	struct LeaseMeta
	{
		std::string message_key;
		std::string consumer_id;
		std::string lease_id;
		int64_t lease_until_ms = 0;
		int32_t attempt = 0;
		std::string queue;
	};

	auto list_expired_leases(void) -> std::tuple<std::vector<ExpiredLeaseInfo>, std::optional<std::string>>;
	auto write_lease_meta(const LeaseMeta& meta) -> std::tuple<bool, std::optional<std::string>>;
	auto read_lease_meta(const std::string& meta_file, const std::string& expected_key = {})
		-> std::tuple<std::optional<LeaseMeta>, std::optional<std::string>>;
	auto read_held_lease_meta(const LeaseToken& lease) -> std::tuple<std::optional<LeaseMeta>, std::optional<std::string>>;
	auto read_expired_lease_meta(const std::string& message_key) -> std::tuple<std::optional<LeaseMeta>, std::optional<std::string>>;
	auto delete_lease_meta(const std::string& message_key) -> std::tuple<bool, std::optional<std::string>>;
	auto remove_stale_lease(const std::string& message_key) -> std::tuple<bool, std::optional<std::string>>;

	// Expect mutex_ to be held. reserve_room() refuses messages that would take the queue beyond its limit.
	auto count_messages(const std::string& queue) -> std::tuple<QueueMetrics, std::optional<std::string>>;
	auto reserve_room(const std::string& queue, int64_t count) -> std::tuple<bool, std::optional<std::string>>;
	auto store_message(const MessageEnvelope& message) -> std::tuple<bool, std::optional<std::string>>;

	// A message in inbox that the consumer may get
	struct Candidate
	{
		std::string file_path;
		MessageEnvelope envelope;
	};

	// Both expect mutex_ to be held. The candidates are in the order of delivery, and the error names a problem beside them.
	auto find_candidates(const std::string& queue, const std::string& consumer_id)
		-> std::tuple<std::vector<Candidate>, std::optional<std::string>>;
	auto lease_candidate(const Candidate& candidate, const std::string& queue, const std::string& consumer_id,
		const int32_t& visibility_timeout_sec) -> LeaseResult;

	// Expect mutex_ to be held and the lease to have been checked.
	auto move_message_to_dlq(const std::string& message_key, const std::string& queue, const std::string& reason, bool remove_stale = false)
		-> std::tuple<bool, std::optional<std::string>>;
	auto move_message_to_file(const std::string& message_key, const LeaseMeta& meta, const std::string& reason)
		-> std::tuple<bool, std::optional<std::string>>;

	// Moves messages back to inbox if the daemon stopped in the middle of lease_next(), before it wrote their lease.
	auto requeue_messages_without_lease(void) -> void;

	// Delayed message meta
	struct DelayedMeta
	{
		std::string message_key;
		std::string queue;
		int64_t available_at_ms = 0;
		int32_t attempt = 0;
	};

	auto write_delayed_meta(const std::string& message_key, const DelayedMeta& meta) -> std::tuple<bool, std::optional<std::string>>;
	auto delete_delayed_meta(const std::string& message_key) -> std::tuple<bool, std::optional<std::string>>;

	// Utilities
	auto current_time_ms(void) -> int64_t;
	auto generate_uuid(void) -> std::string;
	auto extract_queue_from_key(const std::string& message_key) -> std::string;

private:
	bool is_open_;
	FileSystemConfig fs_config_;
	std::string failed_root_;
	std::map<std::string, QueuePolicy> policies_;
	std::map<std::string, int64_t> most_messages_; // no queue has more than this; a queue that is missing here is counted at its next publish
	mutable std::mutex mutex_;
};
