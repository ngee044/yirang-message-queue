#include "FileSystemAdapter.h"

#include "FailedMessage.h"
#include "File.h"

#include "Generator.h"
#include "Logger.h"
#include "StoredMessage.h"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <format>
#include <fstream>
#include <limits>

using json = nlohmann::json;

using namespace Utilities;

namespace
{
	// A file name may have 255 bytes, and atomic_write() adds ".tmp".
	constexpr size_t max_meta_name = 251;

	auto is_metadata_name(const std::filesystem::path& path) -> bool
	{
		const auto name = path.filename().string();
		return name.starts_with("msg_") || name.starts_with("policy_") || name.starts_with("long_");
	}

	// A partially damaged envelope still takes up a place in the queue. Validation happens on delivery.
	auto has_message_fields(const json& data) -> bool
	{
		return !data.contains("messageKey") && (data.contains("messageId") || data.contains("key") || data.contains("payload"));
	}

	// Leases outlive the daemon, so every build must find the same name. std::hash does not promise that, 64-bit FNV-1a does.
	auto shorten_meta_name(const std::string& name) -> std::string
	{
		uint64_t hash = 0xcbf29ce484222325;
		for (const unsigned char byte : name)
		{
			hash = (hash ^ byte) * 0x100000001b3;
		}

		// Other names start with msg_ or policy_. The scans look for ".json" at the end. The 25 bytes before it are "_" and the
		// message ID of a lease or a delayed message, by which people can find the file.
		return std::format("long_{:016x}{}", hash, name.substr(name.size() - 30));
	}
}

FileSystemAdapter::FileSystemAdapter(void)
	: is_open_(false)
{
}

FileSystemAdapter::~FileSystemAdapter(void)
{
	close();
}

auto FileSystemAdapter::open(const BackendConfig& config) -> std::tuple<bool, std::optional<std::string>>
{
	if (is_open_)
	{
		return { false, "already open" };
	}

	fs_config_ = config.filesystem;
	failed_root_ = config.failed_root;

	auto [ok, error] = ensure_directories();
	if (!ok)
	{
		return { false, error };
	}

	is_open_ = true;

	Logger::handle().write(
		LogTypes::Information,
		std::format("FileSystemAdapter opened (root: {}, maxMessagesPerQueue: {})", fs_config_.root, fs_config_.max_messages_per_queue)
	);

	requeue_messages_without_lease();

	return { true, std::nullopt };
}

auto FileSystemAdapter::close(void) -> void
{
	if (!is_open_)
	{
		return;
	}

	is_open_ = false;
	policies_.clear();
	most_messages_.clear();
}

auto FileSystemAdapter::ensure_directories(void) -> std::tuple<bool, std::optional<std::string>>
{
	std::vector<std::string> dirs = {
		fs_config_.root,
		build_meta_path()
	};

	for (const auto& dir : dirs)
	{
		std::error_code ec;
		if (!std::filesystem::exists(dir, ec))
		{
			std::filesystem::create_directories(dir, ec);
			if (ec)
			{
				return { false, std::format("failed to create directory {}: {}", dir, ec.message()) };
			}
		}
	}

	return { true, std::nullopt };
}

auto FileSystemAdapter::ensure_queue_directories(const std::string& queue) -> std::tuple<bool, std::optional<std::string>>
{
	std::vector<std::string> dirs = {
		build_queue_path(queue, fs_config_.inbox_dir),
		build_queue_path(queue, fs_config_.processing_dir),
		build_queue_path(queue, fs_config_.archive_dir),
		build_queue_path(queue, fs_config_.dlq_dir),
		build_queue_path(queue, "delayed")
	};

	for (const auto& dir : dirs)
	{
		std::error_code ec;
		if (!std::filesystem::exists(dir, ec))
		{
			std::filesystem::create_directories(dir, ec);
			if (ec)
			{
				return { false, std::format("failed to create directory {}: {}", dir, ec.message()) };
			}
		}
	}

	return { true, std::nullopt };
}

auto FileSystemAdapter::build_queue_path(const std::string& queue, const std::string& sub_dir, const std::string& filename) -> std::string
{
	std::filesystem::path path = fs_config_.root;
	path /= queue;
	path /= sub_dir;
	if (!filename.empty())
	{
		path /= filename;
	}
	return path.string();
}

auto FileSystemAdapter::build_meta_path(const std::string& filename) -> std::string
{
	std::filesystem::path path = fs_config_.root;
	path /= fs_config_.meta_dir;
	if (!filename.empty())
	{
		path /= filename;
		if (const auto name = path.filename().string(); name.size() > max_meta_name)
		{
			path.replace_filename(shorten_meta_name(name));
		}
	}
	return path.string();
}

auto FileSystemAdapter::build_lease_path(const std::string& message_key) -> std::string
{
	// Use URL-safe encoding for filename
	std::string safe_key = message_key;
	std::replace(safe_key.begin(), safe_key.end(), ':', '_');
	return build_meta_path(std::format("leases/{}.json", safe_key));
}

auto FileSystemAdapter::enqueue(const MessageEnvelope& message) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto [has_room, room_error] = reserve_room(message.queue, 1);
	if (!has_room)
	{
		return { false, room_error };
	}

	return store_message(message);
}

auto FileSystemAdapter::batch_enqueue(const std::vector<MessageEnvelope>& messages) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	std::map<std::string, int64_t> counts;
	for (const auto& message : messages)
	{
		++counts[message.queue];
	}
	for (const auto& [queue, count] : counts)
	{
		auto [has_room, room_error] = reserve_room(queue, count);
		if (!has_room)
		{
			return { 0, room_error };
		}
	}

	int32_t stored_count = 0;
	std::optional<std::string> first_error;
	for (const auto& message : messages)
	{
		auto [stored, store_error] = store_message(message);
		if (stored)
		{
			stored_count++;
		}
		else if (!first_error.has_value())
		{
			first_error = store_error;
		}
	}

	return { stored_count, first_error };
}

auto FileSystemAdapter::reserve_room(const std::string& queue, int64_t count) -> std::tuple<bool, std::optional<std::string>>
{
	const auto limit = fs_config_.max_messages_per_queue;
	if (limit <= 0)
	{
		return { true, std::nullopt };
	}

	// Counting reads four folders, which takes too long for every message of a large queue. Only a publish makes a queue larger,
	// so its folders are counted again only when the messages published since the last count could have filled it.
	auto most = most_messages_.find(queue);
	if (most == most_messages_.end() || most->second + count > limit)
	{
		const auto [metrics, count_error] = count_messages(queue);
		if (count_error.has_value())
		{
			// The answer goes to the client, which must not see the path.
			Logger::handle().write(LogTypes::Error, std::format("Cannot count the messages in queue {}: {}", queue, *count_error));
			return { false, "cannot count the messages in the queue" };
		}

		const auto total = static_cast<int64_t>(metrics.ready + metrics.inflight + metrics.delayed + metrics.dlq);
		if (total + count > limit)
		{
			return { false, std::format("{}: {} more would exceed filesystem.maxMessagesPerQueue ({}) with ready {}, inflight {}, delayed {}, dlq {}",
				queue_full, count, limit, metrics.ready, metrics.inflight, metrics.delayed, metrics.dlq) };
		}
		most = most_messages_.insert_or_assign(queue, total).first;
	}
	most->second += count;

	return { true, std::nullopt };
}

auto FileSystemAdapter::store_message(const MessageEnvelope& message) -> std::tuple<bool, std::optional<std::string>>
{
	auto [dirs_ok, dirs_error] = ensure_queue_directories(message.queue);
	if (!dirs_ok)
	{
		return { false, dirs_error };
	}

	auto now = current_time_ms();
	auto filename = std::format("{}.json", message.message_id);

	// IDs can repeat, and atomic_write() or a later move would replace the message that has this one.
	const std::vector<std::string> dirs = { fs_config_.inbox_dir, fs_config_.processing_dir, "delayed", fs_config_.dlq_dir };
	for (const auto& dir : dirs)
	{
		const auto path = build_queue_path(message.queue, dir, filename);
		if (!is_message_file_missing(path))
		{
			std::error_code ec;
			const bool exists = std::filesystem::exists(std::filesystem::symlink_status(path, ec));
			return { false, exists ? "message ID already exists" : std::format("cannot look for the message ID in {}", dir) };
		}
	}

	// Determine destination based on available_at
	std::string target_path;
	if (message.available_at_ms > now)
	{
		// Delayed message
		target_path = build_queue_path(message.queue, "delayed", filename);

		// Write delayed meta
		DelayedMeta meta;
		meta.message_key = message.key;
		meta.queue = message.queue;
		meta.available_at_ms = message.available_at_ms;
		meta.attempt = message.attempt;
		write_delayed_meta(message.key, meta);
	}
	else
	{
		// Ready message - goes to inbox
		target_path = build_queue_path(message.queue, fs_config_.inbox_dir, filename);
	}

	auto content = serialize_envelope(message);
	return atomic_write(target_path, content);
}

auto FileSystemAdapter::lease_next(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec)
	-> LeaseResult
{
	std::lock_guard<std::mutex> lock(mutex_);

	LeaseResult result;
	result.leased = false;

	if (!is_open_)
	{
		result.error = "adapter not open";
		return result;
	}

	const auto [candidates, scan_error] = find_candidates(queue, consumer_id);
	if (candidates.empty())
	{
		result.error = scan_error;
		return result;
	}

	return lease_candidate(candidates.front(), queue, consumer_id, visibility_timeout_sec);
}

auto FileSystemAdapter::batch_lease_next(const std::string& queue, const std::string& consumer_id,
	const int32_t& visibility_timeout_sec, int32_t max_messages)
	-> std::tuple<std::vector<LeaseResult>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	std::vector<LeaseResult> results;

	if (!is_open_)
	{
		return { results, "adapter not open" };
	}

	// With many messages waiting, reading all of them for each lease would hold up every other request for seconds.
	const auto [candidates, scan_error] = find_candidates(queue, consumer_id);
	for (const auto& candidate : candidates)
	{
		if (static_cast<int32_t>(results.size()) >= max_messages)
		{
			return { results, std::nullopt };
		}

		auto result = lease_candidate(candidate, queue, consumer_id, visibility_timeout_sec);
		if (!result.leased)
		{
			return { results, result.error };
		}
		results.push_back(result);
	}

	return { results, static_cast<int32_t>(results.size()) < max_messages ? scan_error : std::nullopt };
}

auto FileSystemAdapter::find_candidates(const std::string& queue, const std::string& consumer_id)
	-> std::tuple<std::vector<Candidate>, std::optional<std::string>>
{
	std::vector<Candidate> candidates;

	auto inbox_dir = build_queue_path(queue, fs_config_.inbox_dir);
	auto [files, list_error] = list_json_files(inbox_dir);
	if (list_error.has_value())
	{
		return { candidates, list_error };
	}

	// Collect all eligible candidates, then sort by priority DESC, available_at ASC
	// to match SQLite/Hybrid backend ordering (FR-STR-03)
	std::optional<std::string> scan_error;

	auto check_now = current_time_ms();

	for (const auto& file_path : files)
	{
		auto [content, read_error] = read_file(file_path);
		if (!content.has_value())
		{
			scan_error = "failed to read stored message";
			continue;
		}

		auto [envelope_opt, parse_error] = deserialize_envelope(content.value(), file_path);
		if (!envelope_opt || envelope_opt->queue != queue || envelope_opt->attempt == std::numeric_limits<int32_t>::max())
		{
			scan_error = "invalid stored envelope";
			continue;
		}

		auto& envelope = envelope_opt.value();

		// Check available_at: skip messages not yet available
		if (envelope.available_at_ms > check_now)
		{
			continue;
		}

		// Check target_consumer_id filter
		if (!envelope.target_consumer_id.empty() && envelope.target_consumer_id != consumer_id)
		{
			continue;
		}

		// Check TTL: skip expired messages
		if (envelope.expired_at_ms > 0 && envelope.expired_at_ms <= check_now)
		{
			continue;
		}

		candidates.push_back({ file_path, envelope });
	}

	// Sort: priority DESC (higher value first), then available_at ASC (older first)
	std::sort(candidates.begin(), candidates.end(), [](const Candidate& a, const Candidate& b)
	{
		if (a.envelope.priority != b.envelope.priority)
		{
			return a.envelope.priority > b.envelope.priority;
		}
		return a.envelope.available_at_ms < b.envelope.available_at_ms;
	});

	return { std::move(candidates), scan_error };
}

auto FileSystemAdapter::lease_candidate(const Candidate& candidate, const std::string& queue, const std::string& consumer_id,
	const int32_t& visibility_timeout_sec) -> LeaseResult
{
	LeaseResult result;
	auto envelope = candidate.envelope;

	// Move to processing before the lease is touched: of two daemons on one store, the move decides which gets the message.
	std::filesystem::path src_path(candidate.file_path);
	auto filename = src_path.filename().string();
	auto processing_path = build_queue_path(queue, fs_config_.processing_dir, filename);

	auto [moved, move_error] = move_file(candidate.file_path, processing_path);
	if (!moved)
	{
		result.error = move_error;
		return result;
	}

	// Create lease token
	auto lease_id = generate_uuid();
	auto now = current_time_ms();
	auto lease_until = now + (static_cast<int64_t>(visibility_timeout_sec) * 1000);

	LeaseToken lease;
	lease.lease_id = lease_id;
	lease.message_key = envelope.key;
	lease.consumer_id = consumer_id;
	lease.lease_until_ms = lease_until;

	// Write lease meta
	LeaseMeta meta;
	meta.message_key = envelope.key;
	meta.consumer_id = consumer_id;
	meta.lease_id = lease_id;
	meta.lease_until_ms = lease_until;
	meta.attempt = envelope.attempt + 1;
	meta.queue = queue;

	auto [meta_ok, meta_error] = write_lease_meta(meta);
	if (!meta_ok)
	{
		// Rollback: move back to inbox
		move_file(processing_path, candidate.file_path);
		result.error = meta_error;
		return result;
	}

	// A requeue retains the envelope, so a lease without its attempt would bypass the retry limit.
	envelope.attempt = meta.attempt;
	auto [saved, save_error] = atomic_write(processing_path, serialize_envelope(envelope));
	if (!saved)
	{
		auto [restored, restore_error] = move_file(processing_path, candidate.file_path);
		if (restored)
		{
			std::tie(restored, restore_error) = delete_lease_meta(envelope.key);
		}
		Logger::handle().write(LogTypes::Error, std::format("Cannot save delivery of {}: {}", envelope.key, save_error.value_or("unknown")));
		if (!restored)
		{
			Logger::handle().write(LogTypes::Error, std::format("Cannot restore {}: {}", envelope.key, restore_error.value_or("unknown")));
		}
		result.error = "cannot save delivery attempt";
		return result;
	}

	result.leased = true;
	result.message = envelope;
	result.lease = lease;

	return result;
}

auto FileSystemAdapter::ack(const LeaseToken& lease) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto [meta_opt, meta_error] = read_held_lease_meta(lease);
	if (!meta_opt.has_value())
	{
		return { false, meta_error };
	}

	auto& meta = meta_opt.value();

	// Extract filename from message key
	auto parts = lease.message_key.rfind(':');
	if (parts == std::string::npos)
	{
		return { false, "invalid message key format" };
	}
	auto message_id = lease.message_key.substr(parts + 1);
	auto filename = std::format("{}.json", message_id);

	// Move from processing to archive
	auto processing_path = build_queue_path(meta.queue, fs_config_.processing_dir, filename);
	auto archive_path = build_queue_path(meta.queue, fs_config_.archive_dir, filename);

	auto [moved, move_error] = move_file(processing_path, archive_path);
	if (!moved)
	{
		return { false, move_error };
	}

	// Delete lease meta
	delete_lease_meta(lease.message_key);

	return { true, std::nullopt };
}

auto FileSystemAdapter::nack(const LeaseToken& lease, const std::string& reason, const bool& requeue, int32_t retry_limit, bool dlq_enabled)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto [meta_opt, meta_error] = read_held_lease_meta(lease);
	if (!meta_opt.has_value())
	{
		return { false, meta_error };
	}

	auto& meta = meta_opt.value();

	// Cap explicit requeue: a message that has reached the retry limit goes to DLQ (to a file if the DLQ is off) instead of
	// back to inbox, preventing an infinite nack-requeue loop on a poison message. (Defect D-06)
	bool effective_requeue = requeue;
	if (requeue && retry_limit >= 0 && meta.attempt >= retry_limit)
	{
		effective_requeue = false;
	}

	if (requeue && !effective_requeue && !dlq_enabled)
	{
		return move_message_to_file(lease.message_key, meta, reason);
	}

	if (!effective_requeue)
	{
		return move_message_to_dlq(lease.message_key, meta.queue, reason);
	}

	// Extract filename from message key
	auto parts = lease.message_key.rfind(':');
	if (parts == std::string::npos)
	{
		return { false, "invalid message key format" };
	}
	auto message_id = lease.message_key.substr(parts + 1);
	auto filename = std::format("{}.json", message_id);

	auto processing_path = build_queue_path(meta.queue, fs_config_.processing_dir, filename);

	// The message goes behind those that are waiting. A failure costs only its place, so it does not stop the requeue.
	auto [content, read_error] = read_message_file(processing_path);
	if (content.has_value())
	{
		try
		{
			json envelope = json::parse(content.value());
			envelope["availableAt"] = current_time_ms();
			atomic_write(processing_path, envelope.dump(2));
		}
		catch (const json::exception&)
		{
		}
	}

	auto inbox_path = build_queue_path(meta.queue, fs_config_.inbox_dir, filename);
	auto [moved, move_error] = move_file(processing_path, inbox_path);
	if (!moved)
	{
		return { false, move_error };
	}

	// Delete lease meta
	delete_lease_meta(lease.message_key);

	return { true, std::nullopt };
}

auto FileSystemAdapter::extend_lease(const LeaseToken& lease, const int32_t& visibility_timeout_sec)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto [meta_opt, meta_error] = read_held_lease_meta(lease);
	if (!meta_opt.has_value())
	{
		return { false, meta_error };
	}

	auto& meta = meta_opt.value();

	// Extend lease
	meta.lease_until_ms = current_time_ms() + (static_cast<int64_t>(visibility_timeout_sec) * 1000);

	return write_lease_meta(meta);
}

auto FileSystemAdapter::load_policy(const std::string& queue) -> std::tuple<std::optional<QueuePolicy>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	auto it = policies_.find(queue);
	if (it != policies_.end())
	{
		return { it->second, std::nullopt };
	}

	// Try to load from file
	auto policy_file = build_meta_path(std::format("policy_{}.json", queue));
	auto [content, read_error] = read_file(policy_file);

	if (!content.has_value())
	{
		return { std::nullopt, std::nullopt };
	}

	try
	{
		json j = json::parse(content.value());

		QueuePolicy policy;
		policy.visibility_timeout_sec = j.value("visibilityTimeoutSec", 30);
		policy.ttl_sec = j.value("ttlSec", 0);

		if (j.contains("retry") && j["retry"].is_object())
		{
			auto& r = j["retry"];
			policy.retry.limit = r.value("limit", 5);
			policy.retry.backoff = r.value("backoff", "exponential");
			policy.retry.initial_delay_sec = r.value("initialDelaySec", 1);
			policy.retry.max_delay_sec = r.value("maxDelaySec", 60);
		}

		if (j.contains("dlq") && j["dlq"].is_object())
		{
			auto& d = j["dlq"];
			policy.dlq.enabled = d.value("enabled", true);
			policy.dlq.queue = d.value("queue", "");
			policy.dlq.retention_days = d.value("retentionDays", 14);
			policy.dlq.restart_ttl_on_reprocess = d.value("restartTtlOnReprocess", true);
		}

		policies_[queue] = policy;
		return { policy, std::nullopt };
	}
	catch (const json::exception& e)
	{
		return { std::nullopt, std::format("policy parse error: {}", e.what()) };
	}
}

auto FileSystemAdapter::save_policy(const std::string& queue, const QueuePolicy& policy) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	ensure_queue_directories(queue);

	json j;
	j["visibilityTimeoutSec"] = policy.visibility_timeout_sec;
	j["ttlSec"] = policy.ttl_sec;
	j["retry"] = {
		{ "limit", policy.retry.limit },
		{ "backoff", policy.retry.backoff },
		{ "initialDelaySec", policy.retry.initial_delay_sec },
		{ "maxDelaySec", policy.retry.max_delay_sec }
	};
	j["dlq"] = {
		{ "enabled", policy.dlq.enabled },
		{ "queue", policy.dlq.queue },
		{ "retentionDays", policy.dlq.retention_days },
		{ "restartTtlOnReprocess", policy.dlq.restart_ttl_on_reprocess }
	};

	auto policy_file = build_meta_path(std::format("policy_{}.json", queue));
	auto [saved, error] = atomic_write(policy_file, j.dump(2));
	if (saved)
	{
		policies_[queue] = policy;
	}
	return { saved, error };
}

auto FileSystemAdapter::metrics(const std::string& queue) -> std::tuple<QueueMetrics, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { QueueMetrics{}, "adapter not open" };
	}

	return count_messages(queue);
}

auto FileSystemAdapter::count_messages(const std::string& queue) -> std::tuple<QueueMetrics, std::optional<std::string>>
{
	QueueMetrics m;

	for (const auto& [dir, count] : { std::pair{ fs_config_.inbox_dir, &m.ready }, std::pair{ fs_config_.processing_dir, &m.inflight },
			 std::pair{ std::string("delayed"), &m.delayed }, std::pair{ fs_config_.dlq_dir, &m.dlq } })
	{
		const auto list_error = visit_json_files(build_queue_path(queue, dir), [&count](const std::filesystem::path&) -> void { ++*count; });
		if (list_error.has_value())
		{
			return { QueueMetrics{}, list_error };
		}
	}

	return { m, std::nullopt };
}

auto FileSystemAdapter::recover_expired_leases(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	int32_t recovered = 0;
	auto [expired, list_error] = list_expired_leases();
	for (const auto& info : expired)
	{
		const auto filename = info.message_key.substr(info.message_key.rfind(':') + 1) + ".json";
		const auto processing_path = build_queue_path(info.queue, fs_config_.processing_dir, filename);
		if (!is_message_file_missing(processing_path))
		{
			auto [moved, move_error] = move_file(processing_path, build_queue_path(info.queue, fs_config_.inbox_dir, filename));
			if (!moved)
			{
				list_error = move_error;
				continue;
			}
			recovered++;
		}

		auto [deleted, delete_error] = delete_lease_meta(info.message_key);
		if (!deleted)
		{
			list_error = delete_error;
		}
	}

	return { recovered, list_error };
}

auto FileSystemAdapter::process_delayed_messages(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	auto now = current_time_ms();
	int32_t processed = 0;

	// Scan all queue directories for delayed messages
	auto [queue_names, first_error] = list_queue_names();
	std::error_code ec;
	for (const auto& queue_name : queue_names)
	{
		auto delayed_dir = build_queue_path(queue_name, "delayed");
		if (!std::filesystem::exists(delayed_dir, ec))
		{
			continue;
		}

		auto [files, list_error] = list_json_files(delayed_dir);
		if (list_error.has_value() && !first_error.has_value())
		{
			first_error = list_error;
		}

		for (const auto& file_path : files)
		{
			auto [content, read_error] = read_file(file_path);
			if (!content.has_value())
			{
				continue;
			}

			try
			{
				json envelope = json::parse(content.value());
				int64_t available_at = envelope.value("availableAt", static_cast<int64_t>(0));

				if (now >= available_at)
				{
					// Move to inbox
					std::filesystem::path src_path(file_path);
					auto filename = src_path.filename().string();
					auto inbox_path = build_queue_path(queue_name, fs_config_.inbox_dir, filename);

					std::filesystem::rename(file_path, inbox_path, ec);
					if (!ec)
					{
						processed++;

						// Delete delayed meta if exists
						std::string message_key = envelope.value("key", "");
						if (!message_key.empty())
						{
							delete_delayed_meta(message_key);
						}
					}
				}
			}
			catch (...)
			{
				continue;
			}
		}
	}

	return { processed, first_error };
}

auto FileSystemAdapter::get_expired_inflight_messages(void) -> std::tuple<std::vector<ExpiredLeaseInfo>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { std::vector<ExpiredLeaseInfo>{}, "adapter not open" };
	}

	return list_expired_leases();
}

auto FileSystemAdapter::list_expired_leases(void) -> std::tuple<std::vector<ExpiredLeaseInfo>, std::optional<std::string>>
{
	std::vector<ExpiredLeaseInfo> expired;
	const auto now = current_time_ms();
	auto [lease_files, list_error] = list_json_files(build_meta_path("leases"), Record::Lease);
	for (const auto& lease_file : lease_files)
	{
		auto [meta, read_error] = read_lease_meta(lease_file);
		if (!meta)
		{
			if (!list_error)
			{
				list_error = read_error;
			}
			continue;
		}
		if (now >= meta->lease_until_ms)
		{
			expired.push_back({ meta->message_key, meta->queue, meta->attempt });
		}
	}

	return { expired, list_error };
}

auto FileSystemAdapter::delay_message(const std::string& message_key, int64_t delay_ms) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	// Read lease meta to get queue info
	auto [meta_opt, meta_error] = read_expired_lease_meta(message_key);
	if (!meta_opt.has_value())
	{
		return { false, meta_error };
	}

	auto& meta = meta_opt.value();
	auto queue = meta.queue;

	auto parts = message_key.rfind(':');
	if (parts == std::string::npos)
	{
		return { false, "invalid message key format" };
	}
	auto message_id = message_key.substr(parts + 1);
	auto filename = std::format("{}.json", message_id);

	auto processing_path = build_queue_path(queue, fs_config_.processing_dir, filename);
	if (is_message_file_missing(processing_path))
	{
		return remove_stale_lease(message_key);
	}

	if (delay_ms <= 0)
	{
		// Move directly to inbox
		auto inbox_path = build_queue_path(queue, fs_config_.inbox_dir, filename);
		auto [moved, move_error] = move_file(processing_path, inbox_path);
		if (!moved)
		{
			return { false, move_error };
		}
	}
	else
	{
		// Move to delayed folder
		auto delayed_path = build_queue_path(queue, "delayed", filename);

		// The delayed sweep reads the envelope, not the separate metadata file.
		const auto available_at = current_time_ms() + delay_ms;
		auto [content, read_error] = read_message_file(processing_path);
		if (!content.has_value())
		{
			return { false, read_error->message };
		}
		try
		{
			json envelope = json::parse(*content);
			envelope["availableAt"] = available_at;
			auto [saved, save_error] = atomic_write(processing_path, envelope.dump(2));
			if (!saved)
			{
				return { false, save_error };
			}
		}
		catch (const json::exception& e)
		{
			return { false, std::format("cannot update retry time: json error {}", e.id) };
		}

		auto [moved, move_error] = move_file(processing_path, delayed_path);
		if (!moved)
		{
			return { false, move_error };
		}

		// Write delayed meta
		DelayedMeta delayed_meta;
		delayed_meta.message_key = message_key;
		delayed_meta.queue = queue;
		delayed_meta.available_at_ms = available_at;
		delayed_meta.attempt = meta.attempt;
		write_delayed_meta(message_key, delayed_meta);
	}

	// Delete lease meta
	delete_lease_meta(message_key);

	return { true, std::nullopt };
}

auto FileSystemAdapter::move_to_dlq(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto [meta_opt, meta_error] = read_expired_lease_meta(message_key);
	if (!meta_opt.has_value())
	{
		return { false, meta_error };
	}

	return move_message_to_dlq(message_key, meta_opt->queue, reason, true);
}

auto FileSystemAdapter::move_to_file(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto [meta, meta_error] = read_expired_lease_meta(message_key);
	if (!meta.has_value())
	{
		return { false, meta_error };
	}

	return move_message_to_file(message_key, *meta, reason);
}

auto FileSystemAdapter::move_message_to_file(const std::string& message_key, const LeaseMeta& meta, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>
{
	const auto message_id = message_key.substr(message_key.rfind(':') + 1);
	const auto processing_path = build_queue_path(meta.queue, fs_config_.processing_dir, std::format("{}.json", message_id));
	if (is_message_file_missing(processing_path))
	{
		return remove_stale_lease(message_key);
	}

	auto [content, read_error] = read_message_file(processing_path);
	if (read_error.has_value() && !read_error->damaged)
	{
		return { false, read_error->message };
	}

	std::optional<MessageEnvelope> message;
	std::optional<std::string> damage;
	if (content.has_value())
	{
		std::tie(message, damage) = deserialize_envelope(*content, processing_path);
	}
	else
	{
		damage = read_error->message;
	}

	if (!message.has_value())
	{
		const auto dlq_reason = std::format("damaged message: {}", damage.value_or("unknown"));
		auto [moved, move_error] = move_message_to_dlq(message_key, meta.queue, dlq_reason);
		if (moved)
		{
			Logger::handle().write(LogTypes::Error, std::format("Moved message {} to the DLQ: {}", message_key, dlq_reason));
		}
		return { moved, move_error };
	}

	message->key = message_key;
	message->message_id = message_id;
	message->queue = meta.queue;
	message->attempt = meta.attempt;

	auto [saved, save_error] = save_failed_message(failed_root_, *message, reason);
	if (!saved)
	{
		return { false, save_error };
	}

	auto [deleted, delete_error] = delete_file(processing_path);
	if (!deleted)
	{
		return { false, delete_error };
	}

	delete_lease_meta(message_key);

	return { true, std::nullopt };
}

auto FileSystemAdapter::move_message_to_dlq(const std::string& message_key, const std::string& queue, const std::string& reason, bool remove_stale)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto parts = message_key.rfind(':');
	if (parts == std::string::npos)
	{
		return { false, "invalid message key format" };
	}
	auto message_id = message_key.substr(parts + 1);
	auto filename = std::format("{}.json", message_id);

	auto processing_path = build_queue_path(queue, fs_config_.processing_dir, filename);
	auto dlq_path = build_queue_path(queue, fs_config_.dlq_dir, filename);
	if (remove_stale && is_message_file_missing(processing_path))
	{
		return remove_stale_lease(message_key);
	}

	// Update message with DLQ info
	auto [content, read_error] = read_message_file(processing_path);
	if (read_error.has_value() && !read_error->damaged)
	{
		return { false, read_error->message };
	}
	if (content.has_value())
	{
		try
		{
			json envelope = json::parse(content.value());
			envelope["dlqReason"] = reason;
			envelope["dlqAt"] = current_time_ms();
			auto [saved, save_error] = atomic_write(processing_path, envelope.dump(2));
			if (!saved)
			{
				Logger::handle().write(LogTypes::Error, std::format("Cannot save DLQ details of {}: {}", message_key, save_error.value_or("unknown")));
				return { false, "cannot save DLQ details" };
			}
		}
		catch (const json::exception&)
		{
			// Keep damaged files available for repair even if they cannot carry a reason.
		}
	}

	auto [moved, move_error] = move_file(processing_path, dlq_path);
	if (!moved)
	{
		return { false, move_error };
	}

	delete_lease_meta(message_key);

	return { true, std::nullopt };
}

auto FileSystemAdapter::atomic_write(const std::string& target_path, const std::string& content)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto temp_path = target_path + ".tmp";

	// Write the temp file durably and verify every step. If the write cannot complete
	// (e.g. ENOSPC on a full flash), abort WITHOUT renaming: a partial temp must never be
	// promoted over a valid target. The original file is left untouched. (Defect D-02)
	auto write_result = write_file_durable(temp_path, content);
	if (!write_result)
	{
		std::error_code ec;
		std::filesystem::remove(temp_path, ec);
		return { false, write_result.error() };
	}

	std::error_code ec;
	std::filesystem::rename(temp_path, target_path, ec);
	if (ec)
	{
		std::error_code cleanup_error;
		std::filesystem::remove(temp_path, cleanup_error);
		return { false, std::format("rename failed: {}", ec.message()) };
	}

	// Best-effort durability of the rename itself; the new content is already visible.
	fsync_parent_directory(target_path);

	return { true, std::nullopt };
}

auto FileSystemAdapter::read_file(const std::string& file_path)
	-> std::tuple<std::optional<std::string>, std::optional<std::string>>
{
	std::ifstream file(file_path);
	if (!file.is_open())
	{
		return { std::nullopt, std::format("cannot open file: {}", file_path) };
	}

	std::string content;
	try
	{
		content.assign(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
	}
	catch (const std::ios_base::failure& e)
	{
		// libstdc++ throws when a read fails, for example with EIO.
		return { std::nullopt, std::format("cannot read file: {}: {}", file_path, e.what()) };
	}
	file.close();

	return { content, std::nullopt };
}

auto FileSystemAdapter::move_file(const std::string& src, const std::string& dest)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::error_code ec;
	std::filesystem::rename(src, dest, ec);
	if (ec)
	{
		return { false, std::format("move failed: {}", ec.message()) };
	}
	return { true, std::nullopt };
}

auto FileSystemAdapter::delete_file(const std::string& file_path)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::error_code ec;
	std::filesystem::remove(file_path, ec);
	if (ec)
	{
		return { false, std::format("delete failed: {}", ec.message()) };
	}
	return { true, std::nullopt };
}

auto FileSystemAdapter::is_missing(const std::string& file_path) -> bool
{
	// Any other result, such as a permission or I/O error, does not tell whether the file exists.
	std::error_code ec;
	return std::filesystem::symlink_status(file_path, ec).type() == std::filesystem::file_type::not_found;
}

auto FileSystemAdapter::visit_json_files(const std::string& dir_path, const std::function<void(const std::filesystem::path&)>& visit, Record record)
	-> std::optional<std::string>
{
	std::error_code ec;
	if (!std::filesystem::exists(dir_path, ec) && !ec)
	{
		return std::nullopt;
	}

	// Only shared folders require looking inside files. Compare directories, since different paths may name the same one.
	std::error_code status_ec;
	const auto matches = [&](const std::string& path) { return std::filesystem::equivalent(dir_path, path, status_ec); };
	const bool shared = record == Record::Message
		&& (matches(build_meta_path()) || matches(build_meta_path("delayed")) || matches(build_meta_path("leases")));
	std::optional<std::string> first_error;
	for (std::filesystem::directory_iterator entry(dir_path, ec), end; entry != end; entry.increment(ec))
	{
		if (!entry->is_regular_file(status_ec) || entry->path().extension() != ".json")
		{
			continue;
		}
		if (shared && is_metadata_name(entry->path()))
		{
			const auto [content, error] = read_file(entry->path().string());
			if (!content)
			{
				if (!first_error)
				{
					first_error = error;
				}
				continue;
			}
			if (!has_message_fields(json::parse(*content, nullptr, false)))
			{
				continue;
			}
		}
		visit(entry->path());
	}

	if (ec)
	{
		return std::format("cannot list {}: {}", dir_path, ec.message());
	}

	return first_error;
}

auto FileSystemAdapter::list_json_files(const std::string& dir_path, Record record)
	-> std::tuple<std::vector<std::string>, std::optional<std::string>>
{
	std::vector<std::string> files;

	const auto list_error = visit_json_files(dir_path, [&files](const std::filesystem::path& path) -> void { files.push_back(path.string()); }, record);
	if (list_error.has_value())
	{
		return { files, list_error };
	}

	// Sort by filename (oldest first)
	std::sort(files.begin(), files.end());

	return { files, std::nullopt };
}

auto FileSystemAdapter::list_queue_names(void) -> std::tuple<std::vector<std::string>, std::optional<std::string>>
{
	std::vector<std::string> names;

	std::error_code ec;
	if (!std::filesystem::exists(fs_config_.root, ec) && !ec)
	{
		return { names, std::nullopt };
	}

	std::error_code status_ec;
	for (std::filesystem::directory_iterator entry(fs_config_.root, ec), end; entry != end; entry.increment(ec))
	{
		if (!entry->is_directory(status_ec))
		{
			continue;
		}
		auto name = entry->path().filename().string();
		// Publishing creates both folders. Do not scan every delay record when metaDir only holds metadata.
		if (name == fs_config_.meta_dir && is_missing(build_queue_path(name, fs_config_.inbox_dir))
			&& is_missing(build_queue_path(name, fs_config_.processing_dir)))
		{
			continue;
		}
		names.push_back(name);
	}

	if (ec)
	{
		return { names, std::format("cannot list {}: {}", fs_config_.root, ec.message()) };
	}

	return { names, std::nullopt };
}

auto FileSystemAdapter::requeue_messages_without_lease(void) -> void
{
	// If the leases cannot be listed, the messages that consumers still hold would look like they have none.
	auto [lease_files, lease_error] = list_json_files(build_meta_path("leases"), Record::Lease);
	if (lease_error.has_value())
	{
		Logger::handle().write(
			LogTypes::Error,
			std::format("Skipped requeueing messages without a lease: {}", lease_error.value())
		);
		return;
	}

	auto [queue_names, root_error] = list_queue_names();
	if (root_error.has_value())
	{
		Logger::handle().write(
			LogTypes::Error,
			std::format("Failed to look for messages without a lease: {}", root_error.value())
		);
	}

	for (const auto& queue_name : queue_names)
	{
		// The daemon may not be allowed to enter a folder that is not a queue, such as lost+found.
		auto processing_dir = build_queue_path(queue_name, fs_config_.processing_dir);
		std::error_code ec;
		if (!std::filesystem::exists(processing_dir, ec))
		{
			continue;
		}

		int32_t requeued = 0;
		auto [files, first_error] = list_json_files(processing_dir);
		for (const auto& file_path : files)
		{
			// The lease is named after the key in the envelope. lease_next() cannot deliver a message without a valid one.
			auto [content, read_error] = read_file(file_path);
			auto [envelope, parse_error] = deserialize_envelope(content.value_or(""), file_path);
			if (!envelope.has_value())
			{
				if (!first_error.has_value())
				{
					first_error = read_error.value_or(std::format("{}: {}", file_path, parse_error.value_or("unknown")));
				}
				continue;
			}

			if (!is_missing(build_lease_path(envelope->key)))
			{
				continue;
			}

			auto filename = std::filesystem::path(file_path).filename().string();
			auto [moved, move_error] = move_file(file_path, build_queue_path(queue_name, fs_config_.inbox_dir, filename));
			if (moved)
			{
				requeued++;
			}
			else if (!first_error.has_value())
			{
				first_error = move_error;
			}
		}

		if (first_error.has_value())
		{
			Logger::handle().write(
				LogTypes::Error,
				std::format("Failed to look for messages without a lease in queue {}: {}", queue_name, first_error.value())
			);
		}

		if (requeued > 0)
		{
			Logger::handle().write(
				LogTypes::Information,
				std::format("Requeued {} messages without a lease in queue {}", requeued, queue_name)
			);
		}
	}
}

auto FileSystemAdapter::serialize_envelope(const MessageEnvelope& envelope) -> std::string
{
	json j;
	j["key"] = envelope.key;
	j["messageId"] = envelope.message_id;
	j["queue"] = envelope.queue;
	j["payload"] = envelope.payload_json;
	j["attributes"] = envelope.attributes_json;
	j["priority"] = envelope.priority;
	j["attempt"] = envelope.attempt;
	j["createdAt"] = envelope.created_at_ms;
	j["availableAt"] = envelope.available_at_ms;
	j["expiredAt"] = envelope.expired_at_ms;
	j["targetConsumerId"] = envelope.target_consumer_id;
	return j.dump(2);
}

auto FileSystemAdapter::deserialize_envelope(const std::string& json_content, const std::string& file_path)
	-> std::tuple<std::optional<MessageEnvelope>, std::optional<std::string>>
{
	try
	{
		json j = json::parse(json_content);

		MessageEnvelope envelope;
		envelope.key = j.value("key", "");
		envelope.message_id = j.value("messageId", "");
		envelope.queue = j.value("queue", "");
		if (!is_safe_message_key(envelope.key) || envelope.key != std::format("msg:{}:{}", envelope.queue, envelope.message_id)
			|| std::filesystem::path(file_path).filename() != envelope.message_id + ".json")
		{
			return { std::nullopt, "invalid stored message identity" };
		}
		const auto& attempt = j.at("attempt");
		if (!attempt.is_number_integer() || attempt < 0 || attempt > std::numeric_limits<int32_t>::max())
		{
			return { std::nullopt, "invalid stored attempt" };
		}
		envelope.payload_json = j.at("payload").get<std::string>();
		envelope.attributes_json = j.value("attributes", "{}");
		envelope.priority = j.value("priority", 0);
		envelope.attempt = attempt.get<int32_t>();
		envelope.created_at_ms = j.value("createdAt", static_cast<int64_t>(0));
		envelope.available_at_ms = j.value("availableAt", static_cast<int64_t>(0));
		envelope.expired_at_ms = j.value("expiredAt", static_cast<int64_t>(0));
		envelope.target_consumer_id = j.value("targetConsumerId", "");

		return { envelope, std::nullopt };
	}
	catch (const json::exception& e)
	{
		// The text of the exception quotes the stored message.
		return { std::nullopt, std::format("envelope parse error: json error {}", e.id) };
	}
}

auto FileSystemAdapter::write_lease_meta(const LeaseMeta& meta)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto leases_dir = build_meta_path("leases");
	std::error_code ec;
	if (!std::filesystem::exists(leases_dir, ec))
	{
		std::filesystem::create_directories(leases_dir, ec);
	}

	auto meta_file = build_lease_path(meta.message_key);

	json j;
	j["messageKey"] = meta.message_key;
	j["consumerId"] = meta.consumer_id;
	j["leaseId"] = meta.lease_id;
	j["leaseUntil"] = meta.lease_until_ms;
	j["attempt"] = meta.attempt;
	j["queue"] = meta.queue;

	return atomic_write(meta_file, j.dump(2));
}

auto FileSystemAdapter::read_lease_meta(const std::string& meta_file, const std::string& expected_key)
	-> std::tuple<std::optional<LeaseMeta>, std::optional<std::string>>
{
	auto [content, read_error] = read_file(meta_file);
	if (!content.has_value())
	{
		return { std::nullopt, read_error };
	}

	try
	{
		json j = json::parse(content.value());

		// An archive or another queue folder may share the lease directory. A direct lease lookup must still fail on a mismatch.
		if (expected_key.empty() && has_message_fields(j))
		{
			return { std::nullopt, std::nullopt };
		}

		LeaseMeta meta;
		meta.message_key = j.at("messageKey").get<std::string>();
		meta.queue = j.at("queue").get<std::string>();
		if (!is_safe_message_key(meta.message_key) || meta.queue != extract_queue_from_key(meta.message_key)
			|| (!expected_key.empty() && meta.message_key != expected_key) || meta_file != build_lease_path(meta.message_key))
		{
			return { std::nullopt, std::format("inconsistent lease identity: {}", meta_file) };
		}
		const auto& attempt = j.at("attempt");
		const auto& until = j.at("leaseUntil");
		if (!attempt.is_number_integer() || attempt < 1 || attempt > std::numeric_limits<int32_t>::max()
			|| !until.is_number_integer() || until < 0 || until > std::numeric_limits<int64_t>::max())
		{
			return { std::nullopt, std::format("invalid lease attempt or expiry: {}", meta_file) };
		}
		meta.consumer_id = j.at("consumerId").get<std::string>();
		meta.lease_id = j.at("leaseId").get<std::string>();
		meta.lease_until_ms = until.get<int64_t>();
		meta.attempt = attempt.get<int32_t>();

		return { meta, std::nullopt };
	}
	catch (const json::exception& e)
	{
		// The text of the exception quotes the lease record.
		return { std::nullopt, std::format("lease meta parse error: {}: json error {}", meta_file, e.id) };
	}
}

auto FileSystemAdapter::read_held_lease_meta(const LeaseToken& lease)
	-> std::tuple<std::optional<LeaseMeta>, std::optional<std::string>>
{
	auto [meta, read_error] = read_lease_meta(build_lease_path(lease.message_key), lease.message_key);
	if (!meta.has_value())
	{
		// The file is deleted once the message has left processing. If the message is still there, or that cannot be checked,
		// the record was lost and the lease may be valid. That the lease folder exists proves nothing: the next lease
		// creates it again.
		const auto message_id = lease.message_key.substr(lease.message_key.rfind(':') + 1);
		const auto processing_path = build_queue_path(extract_queue_from_key(lease.message_key), fs_config_.processing_dir, std::format("{}.json", message_id));
		if (is_message_file_missing(build_lease_path(lease.message_key)) && is_message_file_missing(processing_path))
		{
			return { std::nullopt, lease_not_held };
		}

		// The answer goes to the client, which must not see the path.
		Logger::handle().write(
			LogTypes::Error,
			std::format("Cannot read the lease of message {}: {}", lease.message_key, read_error.value_or("unknown"))
		);
		return { std::nullopt, "cannot read lease" };
	}

	// Without this fence, a timed-out holder could settle a message now owned by another
	// consumer, causing double delivery or wrongful DLQ. (Defect D-03)
	if ((!lease.lease_id.empty() && meta->lease_id != lease.lease_id)
		|| meta->consumer_id != lease.consumer_id
		|| current_time_ms() >= meta->lease_until_ms)
	{
		return { std::nullopt, lease_not_held };
	}

	return { meta, std::nullopt };
}

auto FileSystemAdapter::read_expired_lease_meta(const std::string& message_key)
	-> std::tuple<std::optional<LeaseMeta>, std::optional<std::string>>
{
	auto [meta, read_error] = read_lease_meta(build_lease_path(message_key), message_key);

	// A new lease can have been issued since the list of expired ones was made.
	if (meta.has_value() && current_time_ms() < meta->lease_until_ms)
	{
		return { std::nullopt, "message has no expired lease" };
	}

	return { meta, read_error };
}

auto FileSystemAdapter::delete_lease_meta(const std::string& message_key)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto meta_file = build_lease_path(message_key);

	return delete_file(meta_file);
}

auto FileSystemAdapter::remove_stale_lease(const std::string& message_key)
	-> std::tuple<bool, std::optional<std::string>>
{
	// The daemon stopped after it had moved the message out of processing and before it deleted the lease.
	auto [deleted, delete_error] = delete_lease_meta(message_key);
	if (!deleted)
	{
		return { false, delete_error };
	}

	Logger::handle().write(
		LogTypes::Information,
		std::format("Removed the stale lease of message {}, which is no longer in processing", message_key)
	);

	return { true, std::nullopt };
}

auto FileSystemAdapter::write_delayed_meta(const std::string& message_key, const DelayedMeta& meta)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto delayed_dir = build_meta_path("delayed");
	std::error_code ec;
	if (!std::filesystem::exists(delayed_dir, ec))
	{
		std::filesystem::create_directories(delayed_dir, ec);
	}

	std::string safe_key = message_key;
	std::replace(safe_key.begin(), safe_key.end(), ':', '_');
	auto meta_file = build_meta_path(std::format("delayed/{}.json", safe_key));

	json j;
	j["messageKey"] = message_key;
	j["queue"] = meta.queue;
	j["availableAt"] = meta.available_at_ms;
	j["attempt"] = meta.attempt;

	return atomic_write(meta_file, j.dump(2));
}

auto FileSystemAdapter::delete_delayed_meta(const std::string& message_key)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::string safe_key = message_key;
	std::replace(safe_key.begin(), safe_key.end(), ':', '_');
	auto meta_file = build_meta_path(std::format("delayed/{}.json", safe_key));

	return delete_file(meta_file);
}

auto FileSystemAdapter::current_time_ms(void) -> int64_t
{
	return std::chrono::duration_cast<std::chrono::milliseconds>(
		std::chrono::system_clock::now().time_since_epoch()
	).count();
}

auto FileSystemAdapter::generate_uuid(void) -> std::string
{
	return Generator::guid();
}

auto FileSystemAdapter::extract_queue_from_key(const std::string& message_key) -> std::string
{
	// Format: msg:{queue}:{message_id}
	auto first = message_key.find(':');
	if (first == std::string::npos)
	{
		return "";
	}

	auto second = message_key.find(':', first + 1);
	if (second == std::string::npos)
	{
		return "";
	}

	return message_key.substr(first + 1, second - first - 1);
}

auto FileSystemAdapter::list_dlq_messages(const std::string& queue, int32_t limit)
	-> std::tuple<std::vector<DlqMessageInfo>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	std::vector<DlqMessageInfo> dlq_list;

	if (!is_open_)
	{
		return { dlq_list, "adapter not open" };
	}

	auto dlq_dir = build_queue_path(queue, fs_config_.dlq_dir);
	auto [files, list_error] = list_json_files(dlq_dir);
	if (list_error.has_value())
	{
		return { dlq_list, list_error };
	}

	// A message is written just before it is moved here, so the files changed last are the latest entries. Reading only as
	// many as needed keeps a large DLQ from holding up other requests. A time that cannot be read is the earliest possible one.
	std::vector<std::pair<std::filesystem::file_time_type, std::string>> latest_files;
	for (const auto& file_path : files)
	{
		std::error_code ec;
		latest_files.emplace_back(std::filesystem::last_write_time(file_path, ec), file_path);
	}
	std::sort(latest_files.rbegin(), latest_files.rend());

	for (size_t i = 0; i < latest_files.size(); ++i)
	{
		// Some file systems keep the time only to two seconds, so any of the files with the same time can be the latest.
		const auto& [changed_at, file_path] = latest_files[i];
		const bool enough = limit >= 0 && dlq_list.size() >= static_cast<size_t>(limit);
		if (enough && (i == 0 || changed_at != latest_files[i - 1].first))
		{
			break;
		}

		auto [content, read_error] = read_file(file_path);
		if (!content.has_value())
		{
			continue;
		}

		try
		{
			json j = json::parse(content.value());

			DlqMessageInfo info;
			info.message_key = j.value("key", "");
			info.queue = j.value("queue", queue);
			info.reason = j.value("dlqReason", "");
			info.dlq_at_ms = j.value("dlqAt", static_cast<int64_t>(0));
			info.attempt = j.value("attempt", 0);

			dlq_list.push_back(info);
		}
		catch (...)
		{
			continue;
		}
	}

	// Latest first, and a negative limit means all, as in the other stores
	std::sort(dlq_list.begin(), dlq_list.end(), [](const DlqMessageInfo& a, const DlqMessageInfo& b) -> bool { return a.dlq_at_ms > b.dlq_at_ms; });
	if (limit >= 0 && dlq_list.size() > static_cast<size_t>(limit))
	{
		dlq_list.resize(limit);
	}

	return { dlq_list, std::nullopt };
}

auto FileSystemAdapter::reprocess_dlq_message(const std::string& message_key, int32_t restart_ttl_sec)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto queue = extract_queue_from_key(message_key);
	if (queue.empty())
	{
		return { false, "invalid message key format" };
	}

	auto parts = message_key.rfind(':');
	if (parts == std::string::npos)
	{
		return { false, "invalid message key format" };
	}
	auto message_id = message_key.substr(parts + 1);
	auto filename = std::format("{}.json", message_id);

	auto dlq_path = build_queue_path(queue, fs_config_.dlq_dir, filename);
	auto inbox_path = build_queue_path(queue, fs_config_.inbox_dir, filename);

	if (is_message_file_missing(dlq_path))
	{
		return { false, "DLQ message not found" };
	}

	// Read and update message
	auto [content, read_error] = read_message_file(dlq_path);
	if (!content.has_value())
	{
		return { false, std::format("cannot read DLQ message: {}", read_error->message) };
	}

	auto [envelope, parse_error] = deserialize_envelope(*content, dlq_path);
	if (!envelope)
	{
		return { false, parse_error };
	}
	if (envelope->key != message_key)
	{
		return { false, "DLQ message does not match its key" };
	}

	const auto now = current_time_ms();
	if (restart_ttl_sec >= 0)
	{
		envelope->expired_at_ms = restart_ttl_sec > 0 ? now + static_cast<int64_t>(restart_ttl_sec) * 1000 : 0;
	}
	if (envelope->expired_at_ms > 0 && envelope->expired_at_ms <= now)
	{
		return { false, "DLQ message has expired" };
	}
	if (!is_message_file_missing(inbox_path))
	{
		return { false, "cannot reserve inbox path for DLQ message" };
	}
	std::error_code ec;
	const auto modified = std::filesystem::last_write_time(dlq_path, ec);
	if (ec)
	{
		return { false, std::format("cannot read DLQ file time: {}", ec.message()) };
	}

	envelope->attempt = 0;
	envelope->available_at_ms = now;
	auto [write_ok, write_error] = atomic_write(dlq_path, serialize_envelope(*envelope));
	if (!write_ok)
	{
		return { false, write_error };
	}

	auto [moved, move_error] = move_file(dlq_path, inbox_path);
	if (!moved)
	{
		auto [restored, restore_error] = atomic_write(dlq_path, *content);
		if (!restored)
		{
			Logger::handle().write(LogTypes::Error, std::format("Cannot restore DLQ entry {}: {}", message_key, restore_error.value_or("unknown")));
			return { false, "failed to move the message and restore its DLQ details" };
		}
		// A short DLQ listing uses the file time to locate the latest entries.
		std::filesystem::last_write_time(dlq_path, modified, ec);
		if (ec)
		{
			return { false, std::format("failed to move the message and restore its DLQ file time: {}", ec.message()) };
		}
		return { false, move_error };
	}

	return { true, std::nullopt };
}

auto FileSystemAdapter::purge_expired_messages(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	auto now = current_time_ms();
	int32_t purged = 0;

	// Scan all queue directories for inbox (ready) and delayed messages
	auto [queue_names, first_error] = list_queue_names();
	std::error_code ec;
	for (const auto& queue_name : queue_names)
	{
		// Check inbox (ready messages)
		auto inbox_dir = build_queue_path(queue_name, fs_config_.inbox_dir);

		// The daemon may not be allowed to enter a folder that is not a queue, such as lost+found.
		if (!std::filesystem::exists(inbox_dir, ec) && ec)
		{
			continue;
		}

		auto [inbox_files, inbox_error] = list_json_files(inbox_dir);
		if (inbox_error.has_value() && !first_error.has_value())
		{
			first_error = inbox_error;
		}

		for (const auto& file_path : inbox_files)
		{
			auto [content, read_error] = read_file(file_path);
			if (!content.has_value())
			{
				continue;
			}

			try
			{
				json j = json::parse(content.value());
				int64_t expired_at = j.value("expiredAt", static_cast<int64_t>(0));
				if (expired_at > 0 && expired_at <= now)
				{
					std::filesystem::remove(file_path, ec);
					if (!ec)
					{
						purged++;
					}
				}
			}
			catch (...)
			{
				continue;
			}
		}

		// Check delayed messages
		auto delayed_dir = build_queue_path(queue_name, "delayed");
		auto [delayed_files, delayed_error] = list_json_files(delayed_dir);
		if (delayed_error.has_value() && !first_error.has_value())
		{
			first_error = delayed_error;
		}

		for (const auto& file_path : delayed_files)
		{
			auto [content, read_error] = read_file(file_path);
			if (!content.has_value())
			{
				continue;
			}

			try
			{
				json j = json::parse(content.value());
				int64_t expired_at = j.value("expiredAt", static_cast<int64_t>(0));
				if (expired_at > 0 && expired_at <= now)
				{
					std::filesystem::remove(file_path, ec);
					if (!ec)
					{
						purged++;

						// Also delete delayed meta if exists
						std::string message_key = j.value("key", "");
						if (!message_key.empty())
						{
							delete_delayed_meta(message_key);
						}
					}
				}
			}
			catch (...)
			{
				continue;
			}
		}
	}

	return { purged, first_error };
}

auto FileSystemAdapter::purge_dlq_messages(const std::string& queue, int64_t older_than_ms) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	auto dlq_dir = build_queue_path(queue, fs_config_.dlq_dir);

	int32_t purged = 0;
	auto [files, list_error] = list_json_files(dlq_dir);
	for (const auto& file_path : files)
	{
		auto [content, read_error] = read_file(file_path);
		if (!content.has_value())
		{
			continue;
		}

		int64_t dlq_at = 0;
		try
		{
			json envelope = json::parse(content.value());
			dlq_at = envelope.value("dlqAt", static_cast<int64_t>(0));
		}
		catch (...)
		{
			continue;
		}

		// dlq_at at or before the cutoff means the entry is past its retention window. (D-07)
		if (dlq_at > 0 && dlq_at <= older_than_ms)
		{
			std::error_code rm_ec;
			std::filesystem::remove(file_path, rm_ec);
			if (!rm_ec)
			{
				purged++;
			}
		}
	}

	return { purged, list_error };
}
