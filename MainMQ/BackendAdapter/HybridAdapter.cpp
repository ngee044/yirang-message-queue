#include "HybridAdapter.h"

#include "Converter.h"
#include "FailedMessage.h"
#include "File.h"
#include "Generator.h"
#include "Logger.h"
#include "MessagePurge.h"

#include <nlohmann/json.hpp>
#include <sqlite3.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <format>
#include <fstream>
#include <utility>

using json = nlohmann::json;

using namespace Utilities;

namespace
{
	auto current_time_ms_helper() -> int64_t
	{
		return std::chrono::duration_cast<std::chrono::milliseconds>(
			std::chrono::system_clock::now().time_since_epoch()
		).count();
	}

	auto step_error(int step_result) -> std::string
	{
		return std::format("cannot read database : {}", sqlite3_errstr(step_result));
	}

	// A payload is moved before the rows are committed, so a crash or a failed commit can leave it moved with the old rows.
	// Only a source that certainly does not exist proves that. One that cannot be read may still belong to a live message.
	auto was_moved(const std::string& source, const std::string& target) -> bool
	{
		std::error_code ec;
		return std::filesystem::symlink_status(source, ec).type() == std::filesystem::file_type::not_found
			&& std::filesystem::is_regular_file(target, ec);
	}

	auto log_finished_move(const std::string& move, const std::string& message_key) -> void
	{
		Logger::handle().write(
			LogTypes::Information,
			std::format("Finished an interrupted {}: {}", move, message_key)
		);
	}
}

HybridAdapter::HybridAdapter(const std::string& schema_path)
	: is_open_(false)
	, schema_path_(schema_path)
	, payload_root_("./data/payloads")
{
}

HybridAdapter::~HybridAdapter(void)
{
	close();
}

auto HybridAdapter::open(const BackendConfig& config) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (is_open_)
	{
		return { false, "already open" };
	}

	sqlite_config_ = config.sqlite;
	failed_root_ = config.failed_root;

	std::filesystem::path db_path(sqlite_config_.db_path);
	auto parent_path = db_path.parent_path();
	if (!parent_path.empty())
	{
		std::error_code ec;
		std::filesystem::create_directories(parent_path, ec);
	}

	std::error_code ec;
	std::filesystem::create_directories(payload_root_, ec);
	if (ec)
	{
		return { false, std::format("failed to create directory {}: {}", payload_root_, ec.message()) };
	}

	auto open_result = db_.open(sqlite_config_.db_path);
	if (!open_result)
	{
		return { false, open_result.error() };
	}

	auto [pragmas_ok, pragmas_error] = apply_pragmas();
	if (!pragmas_ok)
	{
		db_.close();
		return { false, pragmas_error };
	}

	auto [schema_ok, schema_error] = ensure_schema();
	if (!schema_ok)
	{
		db_.close();
		return { false, schema_error };
	}

	is_open_ = true;

	Logger::handle().write(
		LogTypes::Information,
		std::format("HybridAdapter opened (db: {}, payloads: {})", sqlite_config_.db_path, payload_root_)
	);

	return { true, std::nullopt };
}

auto HybridAdapter::close(void) -> void
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return;
	}

	db_.close();
	is_open_ = false;
}

auto HybridAdapter::apply_pragmas(void) -> std::tuple<bool, std::optional<std::string>>
{
	auto fk_result = db_.execute("PRAGMA foreign_keys = ON;");
	if (!fk_result)
	{
		return { false, std::format("failed to set foreign_keys: {}", fk_result.error()) };
	}

	std::string journal_pragma = std::format("PRAGMA journal_mode = {};", sqlite_config_.journal_mode);
	auto j_result = db_.execute(journal_pragma);
	if (!j_result)
	{
		return { false, std::format("failed to set journal_mode: {}", j_result.error()) };
	}

	std::string sync_pragma = std::format("PRAGMA synchronous = {};", sqlite_config_.synchronous);
	auto s_result = db_.execute(sync_pragma);
	if (!s_result)
	{
		return { false, std::format("failed to set synchronous: {}", s_result.error()) };
	}

	std::string timeout_pragma = std::format("PRAGMA busy_timeout = {};", sqlite_config_.busy_timeout_ms);
	auto t_result = db_.execute(timeout_pragma);
	if (!t_result)
	{
		return { false, std::format("failed to set busy_timeout: {}", t_result.error()) };
	}

	return { true, std::nullopt };
}

auto HybridAdapter::ensure_schema(void) -> std::tuple<bool, std::optional<std::string>>
{
	auto [schema_sql, load_error] = load_schema_sql();
	if (!schema_sql.has_value())
	{
		return { false, load_error };
	}

	std::string sql = schema_sql.value();
	size_t pos = 0;
	while ((pos = sql.find("{{kv_table}}", pos)) != std::string::npos)
	{
		sql.replace(pos, 12, sqlite_config_.kv_table);
	}
	pos = 0;
	while ((pos = sql.find("{{msg_index_table}}", pos)) != std::string::npos)
	{
		sql.replace(pos, 19, sqlite_config_.message_index_table);
	}

	auto exec_result = db_.execute(sql);
	if (!exec_result)
	{
		return { false, std::format("schema execution failed: {}", exec_result.error()) };
	}

	// Pre-fencing databases lack the column; rows inflight across the upgrade get an empty owner,
	// so their ack is rejected once and the lease sweep redelivers them. (D-55)
	auto migrate_result = db_.ensure_column(
		sqlite_config_.message_index_table, "lease_consumer_id", "TEXT NOT NULL DEFAULT ''"
	);
	if (!migrate_result)
	{
		return { false, std::format("lease ownership migration failed: {}", migrate_result.error()) };
	}

	return { true, std::nullopt };
}

auto HybridAdapter::load_schema_sql(void) -> std::tuple<std::optional<std::string>, std::optional<std::string>>
{
	File source;
	auto open_result = source.open(schema_path_, std::ios::in | std::ios::binary);
	if (!open_result)
	{
		return { std::nullopt, std::format("cannot open schema file: {}", open_result.error()) };
	}

	auto read_result = source.read_bytes();
	source.close();
	if (!read_result)
	{
		return { std::nullopt, read_result.error() };
	}

	return { Converter::to_string(read_result.value()), std::nullopt };
}

auto HybridAdapter::ensure_payload_directories(const std::string& queue) -> std::tuple<bool, std::optional<std::string>>
{
	std::vector<std::string> dirs = {
		std::format("{}/{}/active", payload_root_, queue),
		std::format("{}/{}/archive", payload_root_, queue),
		std::format("{}/{}/dlq", payload_root_, queue)
	};

	// In a new and empty active/, every message whose payload may still come back would look damaged.
	std::error_code ec;
	const bool active_exists = std::filesystem::exists(dirs.front(), ec);
	if (ec)
	{
		return { false, std::format("cannot check {}: {}", dirs.front(), ec.message()) };
	}
	if (!active_exists)
	{
		auto stmt_result = db_.prepare(std::format("SELECT 1 FROM {} WHERE queue = ? AND state != 'dlq' LIMIT 1", sqlite_config_.message_index_table));
		if (!stmt_result)
		{
			return { false, stmt_result.error() };
		}
		auto stmt = *stmt_result;
		stmt->bind_text(1, queue);

		int step_result = stmt->step();
		if (step_result == SQLITE_ROW)
		{
			// The path is relative to the working folder, which may be the wrong one.
			const auto folder = (std::filesystem::current_path(ec) / dirs.front()).lexically_normal().string();
			return { false, std::format("cannot find {}, but queue {} has messages: restore the folder, or create it by hand if it is lost", folder, queue) };
		}
		if (step_result != SQLITE_DONE)
		{
			return { false, step_error(step_result) };
		}
	}

	for (const auto& dir : dirs)
	{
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

auto HybridAdapter::build_payload_path(const std::string& queue, const std::string& message_id) -> std::string
{
	return std::format("{}/{}/active/{}.json", payload_root_, queue, message_id);
}

auto HybridAdapter::build_archive_path(const std::string& queue, const std::string& message_id) -> std::string
{
	return std::format("{}/{}/archive/{}.json", payload_root_, queue, message_id);
}

auto HybridAdapter::build_dlq_path(const std::string& queue, const std::string& message_id) -> std::string
{
	return std::format("{}/{}/dlq/{}.json", payload_root_, queue, message_id);
}

auto HybridAdapter::enqueue(const MessageEnvelope& message) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto [dirs_ok, dirs_error] = ensure_payload_directories(message.queue);
	if (!dirs_ok)
	{
		return { false, dirs_error };
	}

	auto now = current_time_ms();
	std::string state = (message.available_at_ms > now) ? "delayed" : "ready";

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	auto payload_path = build_payload_path(message.queue, message.message_id);

	json envelope;
	envelope["messageId"] = message.message_id;
	envelope["queue"] = message.queue;
	envelope["payloadPath"] = payload_path;
	envelope["priority"] = message.priority;
	envelope["attempt"] = message.attempt;
	envelope["createdAt"] = message.created_at_ms;

	std::string insert_kv_sql = std::format(
		"INSERT INTO {} (key, value, value_type, created_at, updated_at) VALUES (?, ?, 'message', ?, ?)",
		sqlite_config_.kv_table
	);

	auto kv_stmt_result = db_.prepare(insert_kv_sql);
	if (!kv_stmt_result)
	{
		db_.rollback();
		return { false, std::format("kv insert prepare failed: {}", kv_stmt_result.error()) };
	}
	auto kv_stmt = *kv_stmt_result;
	kv_stmt->bind_text(1, message.key);
	kv_stmt->bind_text(2, envelope.dump());
	kv_stmt->bind_int64(3, now);
	kv_stmt->bind_int64(4, now);

	if (kv_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "kv insert failed" };
	}

	std::string insert_idx_sql = std::format(
		"INSERT INTO {} (queue, state, priority, available_at, lease_until, attempt, target_consumer_id, message_key, expired_at) "
		"VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?)",
		sqlite_config_.message_index_table
	);

	auto idx_stmt_result = db_.prepare(insert_idx_sql);
	if (!idx_stmt_result)
	{
		db_.rollback();
		return { false, std::format("index insert prepare failed: {}", idx_stmt_result.error()) };
	}
	auto idx_stmt = *idx_stmt_result;
	idx_stmt->bind_text(1, message.queue);
	idx_stmt->bind_text(2, state);
	idx_stmt->bind_int(3, message.priority);
	idx_stmt->bind_int64(4, message.available_at_ms);
	idx_stmt->bind_int(5, message.attempt);
	idx_stmt->bind_text(6, message.target_consumer_id);
	idx_stmt->bind_text(7, message.key);
	idx_stmt->bind_int64(8, message.expired_at_ms);

	if (idx_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "index insert failed" };
	}

	// Write payload file AFTER successful SQLite inserts
	json payload_json;
	payload_json["payload"] = message.payload_json;
	payload_json["attributes"] = message.attributes_json;

	auto [write_ok, write_error] = atomic_write(payload_path, payload_json.dump(2));
	if (!write_ok)
	{
		db_.rollback();
		return { false, write_error };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		std::error_code ec;
		std::filesystem::remove(payload_path, ec);
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto HybridAdapter::lease_next(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec)
	-> LeaseResult
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		LeaseResult result;
		result.error = "adapter not open";
		return result;
	}

	std::optional<std::string> moved_key;
	for (int32_t moved = 0;; ++moved)
	{
		auto [result, damaged_key] = lease_first_ready(queue, consumer_id, visibility_timeout_sec);

		// A message that is still the first one after it was moved would be picked forever, for example with a damaged index.
		if (!damaged_key.has_value() || damaged_key == moved_key)
		{
			return result;
		}

		if (moved == max_moves_per_lease)
		{
			result.error = std::format("moved {} messages out of the way, consume again to go on", moved);
			return result;
		}

		auto [ok, move_error] = move_damaged_message(queue, *damaged_key, result.error.value_or("unknown"));
		if (!ok)
		{
			result.error = move_error;
			return result;
		}
		moved_key = damaged_key;
	}
}

auto HybridAdapter::lease_first_ready(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec)
	-> std::tuple<LeaseResult, std::optional<std::string>>
{
	LeaseResult result;
	result.leased = false;

	auto now = current_time_ms();
	auto lease_until = now + (static_cast<int64_t>(visibility_timeout_sec) * 1000);
	auto lease_id = Generator::guid();

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		result.error = tx_result.error();
		return { result, std::nullopt };
	}

	std::string select_sql = std::format(
		"SELECT message_key, attempt FROM {} "
		"WHERE queue = ? AND state = 'ready' AND available_at <= ? "
		"AND (target_consumer_id = '' OR target_consumer_id = ?) "
		"AND (expired_at = 0 OR expired_at > ?) "
		"ORDER BY priority DESC, available_at ASC LIMIT 1",
		sqlite_config_.message_index_table
	);

	auto select_stmt_result = db_.prepare(select_sql);
	if (!select_stmt_result)
	{
		db_.rollback();
		result.error = select_stmt_result.error();
		return { result, std::nullopt };
	}
	auto select_stmt = *select_stmt_result;
	select_stmt->bind_text(1, queue);
	select_stmt->bind_int64(2, now);
	select_stmt->bind_text(3, consumer_id);
	select_stmt->bind_int64(4, now);

	int step_result = select_stmt->step();
	if (step_result != SQLITE_ROW)
	{
		db_.rollback();
		if (step_result != SQLITE_DONE)
		{
			result.error = step_error(step_result);
		}
		return { result, std::nullopt };
	}

	std::string message_key = select_stmt->column_text(0);
	int32_t attempt = select_stmt->column_int(1);
	// A commit while this statement is open skips the automatic checkpoint, and the write-ahead log would keep growing.
	select_stmt->reset();

	std::string update_sql = std::format(
		"UPDATE {} SET state = 'inflight', lease_until = ?, attempt = ?, lease_id = ?, lease_consumer_id = ? WHERE message_key = ?",
		sqlite_config_.message_index_table
	);

	auto update_stmt_result = db_.prepare(update_sql);
	if (!update_stmt_result)
	{
		db_.rollback();
		result.error = update_stmt_result.error();
		return { result, std::nullopt };
	}
	auto update_stmt = *update_stmt_result;
	update_stmt->bind_int64(1, lease_until);
	update_stmt->bind_int(2, attempt + 1);
	update_stmt->bind_text(3, lease_id);
	update_stmt->bind_text(4, consumer_id);
	update_stmt->bind_text(5, message_key);

	if (update_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		result.error = "update inflight failed";
		return { result, std::nullopt };
	}

	auto path = build_payload_path(queue, extract_message_id_from_key(message_key));
	auto [message, read_error] = read_message(queue, message_key, path);
	if (!message)
	{
		db_.rollback();
		result.error = read_error->message;
		return { result, read_error->damaged ? std::optional(message_key) : std::nullopt };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		result.error = commit_result.error();
		return { result, std::nullopt };
	}

	LeaseToken lease;
	lease.lease_id = lease_id;
	lease.message_key = message_key;
	lease.consumer_id = consumer_id;
	lease.lease_until_ms = lease_until;

	message->attempt = attempt + 1;
	result.leased = true;
	result.message = std::move(message);
	result.lease = lease;

	return { result, std::nullopt };
}

auto HybridAdapter::ack(const LeaseToken& lease) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	std::string check_sql = std::format(
		"SELECT queue FROM {} WHERE message_key = ? AND state = 'inflight' AND (? = '' OR lease_id = ?) AND lease_consumer_id = ? AND lease_until > ?",
		sqlite_config_.message_index_table
	);

	auto check_stmt_result = db_.prepare(check_sql);
	if (!check_stmt_result)
	{
		db_.rollback();
		return { false, check_stmt_result.error() };
	}
	auto check_stmt = *check_stmt_result;
	check_stmt->bind_text(1, lease.message_key);
	check_stmt->bind_text(2, lease.lease_id);
	check_stmt->bind_text(3, lease.lease_id);
	check_stmt->bind_text(4, lease.consumer_id);
	check_stmt->bind_int64(5, current_time_ms());

	if (check_stmt->step() != SQLITE_ROW)
	{
		db_.rollback();
		return { false, "ack rejected: lease not held, already expired, or held by another consumer" };
	}

	std::string queue = check_stmt->column_text(0);

	auto [deleted, delete_error] = delete_rows(lease.message_key);
	if (!deleted)
	{
		db_.rollback();
		return { false, delete_error };
	}

	auto message_id = extract_message_id_from_key(lease.message_key);
	return move_payload_and_commit(queue, message_id, build_archive_path(queue, message_id));
}

auto HybridAdapter::delete_rows(const std::string& message_key) -> std::tuple<bool, std::optional<std::string>>
{
	std::string delete_idx_sql = std::format(
		"DELETE FROM {} WHERE message_key = ?",
		sqlite_config_.message_index_table
	);

	auto del_idx_stmt_result = db_.prepare(delete_idx_sql);
	if (!del_idx_stmt_result)
	{
		return { false, del_idx_stmt_result.error() };
	}
	auto del_idx_stmt = *del_idx_stmt_result;
	del_idx_stmt->bind_text(1, message_key);

	if (del_idx_stmt->step() != SQLITE_DONE)
	{
		return { false, "delete index failed" };
	}

	std::string delete_kv_sql = std::format(
		"DELETE FROM {} WHERE key = ?",
		sqlite_config_.kv_table
	);

	auto del_kv_stmt_result = db_.prepare(delete_kv_sql);
	if (!del_kv_stmt_result)
	{
		return { false, del_kv_stmt_result.error() };
	}
	auto del_kv_stmt = *del_kv_stmt_result;
	del_kv_stmt->bind_text(1, message_key);

	if (del_kv_stmt->step() != SQLITE_DONE)
	{
		return { false, "delete kv failed" };
	}

	return { true, std::nullopt };
}

auto HybridAdapter::nack(const LeaseToken& lease, const std::string& reason, const bool& requeue, int32_t retry_limit, bool dlq_enabled)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto now = current_time_ms();

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	std::string check_sql = std::format(
		"SELECT queue, attempt FROM {} WHERE message_key = ? AND state = 'inflight' AND (? = '' OR lease_id = ?) AND lease_consumer_id = ? AND lease_until > ?",
		sqlite_config_.message_index_table
	);

	auto check_stmt_result = db_.prepare(check_sql);
	if (!check_stmt_result)
	{
		db_.rollback();
		return { false, check_stmt_result.error() };
	}
	auto check_stmt = *check_stmt_result;
	check_stmt->bind_text(1, lease.message_key);
	check_stmt->bind_text(2, lease.lease_id);
	check_stmt->bind_text(3, lease.lease_id);
	check_stmt->bind_text(4, lease.consumer_id);
	check_stmt->bind_int64(5, current_time_ms());

	if (check_stmt->step() != SQLITE_ROW)
	{
		db_.rollback();
		return { false, "nack rejected: lease not held, already expired, or held by another consumer" };
	}

	std::string queue = check_stmt->column_text(0);
	int32_t attempt = check_stmt->column_int(1);

	// Cap explicit requeue: a message that has reached the retry limit goes to DLQ (to a file if the DLQ is off) instead of
	// ready, preventing an infinite nack-requeue loop on a poison message. (Defect D-06)
	bool effective_requeue = requeue;
	if (requeue && retry_limit >= 0 && attempt >= retry_limit)
	{
		effective_requeue = false;
	}

	if (requeue && !effective_requeue && !dlq_enabled)
	{
		return move_message_to_file(queue, lease.message_key, reason);
	}

	auto message_id = extract_message_id_from_key(lease.message_key);
	auto target_path = effective_requeue ? build_payload_path(queue, message_id) : build_dlq_path(queue, message_id);
	if (effective_requeue)
	{
		std::string update_sql = std::format(
			"UPDATE {} SET state = 'ready', lease_until = NULL, lease_id = '', lease_consumer_id = '', available_at = ? WHERE message_key = ?",
			sqlite_config_.message_index_table
		);

		auto update_stmt_result = db_.prepare(update_sql);
		if (!update_stmt_result)
		{
			db_.rollback();
			return { false, update_stmt_result.error() };
		}
		auto update_stmt = *update_stmt_result;
		update_stmt->bind_int64(1, now);
		update_stmt->bind_text(2, lease.message_key);

		if (update_stmt->step() != SQLITE_DONE)
		{
			db_.rollback();
			return { false, "update to ready failed" };
		}
	}
	else
	{
		std::string update_sql = std::format(
			"UPDATE {} SET state = 'dlq', lease_until = NULL, lease_consumer_id = '', dlq_reason = ?, dlq_at = ? WHERE message_key = ?",
			sqlite_config_.message_index_table
		);

		auto update_stmt_result = db_.prepare(update_sql);
		if (!update_stmt_result)
		{
			db_.rollback();
			return { false, update_stmt_result.error() };
		}
		auto update_stmt = *update_stmt_result;
		update_stmt->bind_text(1, reason);
		update_stmt->bind_int64(2, current_time_ms());
		update_stmt->bind_text(3, lease.message_key);

		if (update_stmt->step() != SQLITE_DONE)
		{
			db_.rollback();
			return { false, "update to dlq failed" };
		}

		std::string update_kv_sql = std::format(
			"UPDATE {} SET value = json_set(value, '$.dlqReason', ?, '$.dlqAt', ?), updated_at = ? WHERE key = ?",
			sqlite_config_.kv_table
		);

		auto kv_stmt_result = db_.prepare(update_kv_sql);
		auto kv_stmt = kv_stmt_result.value_or(nullptr);
		if (kv_stmt)
		{
			kv_stmt->bind_text(1, reason);
			kv_stmt->bind_int64(2, now);
			kv_stmt->bind_int64(3, now);
			kv_stmt->bind_text(4, lease.message_key);
			kv_stmt->step();
		}
	}

	return move_payload_and_commit(queue, message_id, target_path);
}

auto HybridAdapter::extend_lease(const LeaseToken& lease, const int32_t& visibility_timeout_sec)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto now = current_time_ms();
	auto new_lease_until = now + (static_cast<int64_t>(visibility_timeout_sec) * 1000);

	std::string update_sql = std::format(
		"UPDATE {} SET lease_until = ? WHERE message_key = ? AND state = 'inflight' AND lease_until > ? AND (? = '' OR lease_id = ?) AND lease_consumer_id = ?",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(update_sql);
	if (!stmt_result)
	{
		return { false, stmt_result.error() };
	}
	auto stmt = *stmt_result;
	stmt->bind_int64(1, new_lease_until);
	stmt->bind_text(2, lease.message_key);
	stmt->bind_int64(3, now);
	stmt->bind_text(4, lease.lease_id);
	stmt->bind_text(5, lease.lease_id);
	stmt->bind_text(6, lease.consumer_id);

	if (stmt->step() != SQLITE_DONE)
	{
		return { false, "extend lease failed" };
	}

	auto changes_stmt_result = db_.prepare("SELECT changes();");
	auto changes_stmt = changes_stmt_result.value_or(nullptr);
	int32_t changed = 0;
	if (changes_stmt && changes_stmt->step() == SQLITE_ROW)
	{
		changed = changes_stmt->column_int(0);
	}
	if (changed == 0)
	{
		return { false, "extend_lease rejected: lease not held, already expired, or held by another consumer" };
	}

	return { true, std::nullopt };
}

auto HybridAdapter::load_policy(const std::string& queue)
	-> std::tuple<std::optional<QueuePolicy>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { std::nullopt, "adapter not open" };
	}

	std::string policy_key = std::format("policy:{}", queue);
	std::string select_sql = std::format(
		"SELECT value FROM {} WHERE key = ?",
		sqlite_config_.kv_table
	);

	auto stmt_result = db_.prepare(select_sql);
	if (!stmt_result)
	{
		return { std::nullopt, stmt_result.error() };
	}
	auto stmt = *stmt_result;
	stmt->bind_text(1, policy_key);

	int step_result = stmt->step();
	if (step_result == SQLITE_DONE)
	{
		return { std::nullopt, std::nullopt };
	}
	if (step_result != SQLITE_ROW)
	{
		return { std::nullopt, step_error(step_result) };
	}

	std::string value_json = stmt->column_text(0);

	try
	{
		json j = json::parse(value_json);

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

		return { policy, std::nullopt };
	}
	catch (const json::exception& e)
	{
		return { std::nullopt, std::format("policy parse error: {}", e.what()) };
	}
}

auto HybridAdapter::save_policy(const std::string& queue, const QueuePolicy& policy)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	// The policy does not need the folders, and enqueue() reports the error again.
	auto [dirs_ok, dirs_error] = ensure_payload_directories(queue);
	if (!dirs_ok)
	{
		Logger::handle().write(LogTypes::Error, dirs_error.value_or("unknown"));
	}

	std::string policy_key = std::format("policy:{}", queue);
	auto now = current_time_ms();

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

	std::string upsert_sql = std::format(
		"INSERT INTO {} (key, value, value_type, created_at, updated_at) VALUES (?, ?, 'policy', ?, ?) "
		"ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
		sqlite_config_.kv_table
	);

	auto stmt_result = db_.prepare(upsert_sql);
	if (!stmt_result)
	{
		return { false, stmt_result.error() };
	}
	auto stmt = *stmt_result;
	stmt->bind_text(1, policy_key);
	stmt->bind_text(2, j.dump());
	stmt->bind_int64(3, now);
	stmt->bind_int64(4, now);

	if (stmt->step() != SQLITE_DONE)
	{
		return { false, "save policy failed" };
	}

	return { true, std::nullopt };
}

auto HybridAdapter::metrics(const std::string& queue) -> std::tuple<QueueMetrics, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	QueueMetrics m;

	if (!is_open_)
	{
		return { m, "adapter not open" };
	}

	std::string sql = std::format(
		"SELECT state, COUNT(*) as cnt FROM {} WHERE queue = ? GROUP BY state",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		return { m, stmt_result.error() };
	}
	auto stmt = *stmt_result;
	stmt->bind_text(1, queue);

	int step_result = SQLITE_OK;
	while ((step_result = stmt->step()) == SQLITE_ROW)
	{
		std::string state = stmt->column_text(0);
		uint64_t count = static_cast<uint64_t>(stmt->column_int64(1));

		if (state == "ready")
		{
			m.ready = count;
		}
		else if (state == "inflight")
		{
			m.inflight = count;
		}
		else if (state == "delayed")
		{
			m.delayed = count;
		}
		else if (state == "dlq")
		{
			m.dlq = count;
		}
	}
	if (step_result != SQLITE_DONE)
	{
		return { QueueMetrics{}, step_error(step_result) };
	}

	return { m, std::nullopt };
}

auto HybridAdapter::recover_expired_leases(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	auto now = current_time_ms();

	// First count how many will be affected
	std::string count_sql = std::format(
		"SELECT COUNT(*) FROM {} WHERE state = 'inflight' AND lease_until <= ?",
		sqlite_config_.message_index_table
	);

	auto count_stmt_result = db_.prepare(count_sql);
	if (!count_stmt_result)
	{
		return { 0, count_stmt_result.error() };
	}
	auto count_stmt = *count_stmt_result;
	count_stmt->bind_int64(1, now);

	int step_result = count_stmt->step();
	if (step_result != SQLITE_ROW)
	{
		return { 0, step_error(step_result) };
	}

	int32_t count = count_stmt->column_int(0);
	if (count == 0)
	{
		return { 0, std::nullopt };
	}

	std::string update_sql = std::format(
		"UPDATE {} SET state = 'ready', lease_until = NULL, available_at = ? "
		"WHERE state = 'inflight' AND lease_until <= ?",
		sqlite_config_.message_index_table
	);

	auto update_stmt_result = db_.prepare(update_sql);
	if (!update_stmt_result)
	{
		return { 0, update_stmt_result.error() };
	}
	auto update_stmt = *update_stmt_result;
	update_stmt->bind_int64(1, now);
	update_stmt->bind_int64(2, now);

	if (update_stmt->step() != SQLITE_DONE)
	{
		return { 0, "recover expired leases failed" };
	}

	return { count, std::nullopt };
}

auto HybridAdapter::process_delayed_messages(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	auto now = current_time_ms();

	// First count how many will be affected
	std::string count_sql = std::format(
		"SELECT COUNT(*) FROM {} WHERE state = 'delayed' AND available_at <= ?",
		sqlite_config_.message_index_table
	);

	auto count_stmt_result = db_.prepare(count_sql);
	if (!count_stmt_result)
	{
		return { 0, count_stmt_result.error() };
	}
	auto count_stmt = *count_stmt_result;
	count_stmt->bind_int64(1, now);

	int step_result = count_stmt->step();
	if (step_result != SQLITE_ROW)
	{
		return { 0, step_error(step_result) };
	}

	int32_t count = count_stmt->column_int(0);
	if (count == 0)
	{
		return { 0, std::nullopt };
	}

	std::string update_sql = std::format(
		"UPDATE {} SET state = 'ready' WHERE state = 'delayed' AND available_at <= ?",
		sqlite_config_.message_index_table
	);

	auto update_stmt_result = db_.prepare(update_sql);
	if (!update_stmt_result)
	{
		return { 0, update_stmt_result.error() };
	}
	auto update_stmt = *update_stmt_result;
	update_stmt->bind_int64(1, now);

	if (update_stmt->step() != SQLITE_DONE)
	{
		return { 0, "process delayed messages failed" };
	}

	return { count, std::nullopt };
}

auto HybridAdapter::get_expired_inflight_messages(void)
	-> std::tuple<std::vector<ExpiredLeaseInfo>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	std::vector<ExpiredLeaseInfo> expired;

	if (!is_open_)
	{
		return { expired, "adapter not open" };
	}

	auto now = current_time_ms();

	std::string sql = std::format(
		"SELECT message_key, queue, attempt FROM {} WHERE state = 'inflight' AND lease_until <= ?",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		return { expired, stmt_result.error() };
	}
	auto stmt = *stmt_result;
	stmt->bind_int64(1, now);

	int step_result = SQLITE_OK;
	while ((step_result = stmt->step()) == SQLITE_ROW)
	{
		ExpiredLeaseInfo info;
		info.message_key = stmt->column_text(0);
		info.queue = stmt->column_text(1);
		info.attempt = stmt->column_int(2);
		expired.push_back(info);
	}
	if (step_result != SQLITE_DONE)
	{
		return { std::vector<ExpiredLeaseInfo>{}, step_error(step_result) };
	}

	return { expired, std::nullopt };
}

auto HybridAdapter::delay_message(const std::string& message_key, int64_t delay_ms)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto now = current_time_ms();
	auto available_at = now + delay_ms;

	std::string new_state = (delay_ms > 0) ? "delayed" : "ready";

	std::string update_sql = std::format(
		"UPDATE {} SET state = ?, lease_until = NULL, available_at = ? WHERE message_key = ?",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(update_sql);
	if (!stmt_result)
	{
		return { false, stmt_result.error() };
	}
	auto stmt = *stmt_result;
	stmt->bind_text(1, new_state);
	stmt->bind_int64(2, available_at);
	stmt->bind_text(3, message_key);

	if (stmt->step() != SQLITE_DONE)
	{
		return { false, "delay message failed" };
	}

	return { true, std::nullopt };
}

auto HybridAdapter::move_to_dlq(const std::string& message_key, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	return move_message_to_dlq(message_key, reason);
}

auto HybridAdapter::move_to_file(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	auto stmt_result = db_.prepare(std::format(
		"SELECT queue FROM {} WHERE message_key = ? AND state = 'inflight' AND lease_until <= ?",
		sqlite_config_.message_index_table
	));
	if (!stmt_result)
	{
		db_.rollback();
		return { false, stmt_result.error() };
	}
	auto stmt = *stmt_result;
	stmt->bind_text(1, message_key);
	stmt->bind_int64(2, current_time_ms());

	int step_result = stmt->step();
	if (step_result != SQLITE_ROW)
	{
		db_.rollback();
		return { false, step_result == SQLITE_DONE ? "message has no expired lease" : step_error(step_result) };
	}

	return move_message_to_file(stmt->column_text(0), message_key, reason);
}

auto HybridAdapter::move_message_to_file(const std::string& queue, const std::string& message_key, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>
{
	const auto active_path = build_payload_path(queue, extract_message_id_from_key(message_key));
	auto [message, read_error] = read_message(queue, message_key, active_path);
	if (!message)
	{
		db_.rollback();
		if (read_error->damaged)
		{
			return move_damaged_message(queue, message_key, read_error->message);
		}
		return { false, read_error->message };
	}

	auto index_stmt_result = db_.prepare(std::format(
		"SELECT priority, attempt, target_consumer_id FROM {} WHERE message_key = ?",
		sqlite_config_.message_index_table
	));
	if (!index_stmt_result)
	{
		db_.rollback();
		return { false, index_stmt_result.error() };
	}
	auto index_stmt = *index_stmt_result;
	index_stmt->bind_text(1, message_key);

	int step_result = index_stmt->step();
	if (step_result != SQLITE_ROW)
	{
		db_.rollback();
		return { false, step_error(step_result) };
	}
	message->priority = index_stmt->column_int(0);
	message->attempt = index_stmt->column_int(1);
	message->target_consumer_id = index_stmt->column_text(2);

	auto [saved, save_error] = save_failed_message(failed_root_, *message, reason);
	if (!saved)
	{
		db_.rollback();
		return { false, save_error };
	}

	auto [deleted, delete_error] = delete_rows(message_key);
	if (!deleted)
	{
		db_.rollback();
		return { false, delete_error };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	// Not before the commit: if that failed, the message would be left without its payload.
	std::error_code ec;
	std::filesystem::remove(active_path, ec);
	if (ec)
	{
		Logger::handle().write(LogTypes::Error, std::format("Failed to delete the payload of saved message {}: {}", message_key, ec.message()));
	}

	return { true, std::nullopt };
}

auto HybridAdapter::move_damaged_message(const std::string& queue, const std::string& message_key, const std::string& cause)
	-> std::tuple<bool, std::optional<std::string>>
{
	const auto message_id = extract_message_id_from_key(message_key);
	const auto active_path = build_payload_path(queue, message_id);
	if (was_moved(active_path, build_archive_path(queue, message_id)) || was_moved(active_path, build_dlq_path(queue, message_id)))
	{
		return move_message_to_dlq(message_key, "interrupted move to the DLQ, the original reason was lost");
	}

	const auto reason = std::format("damaged message: {}", cause);
	auto [moved, move_error] = move_message_to_dlq(message_key, reason);
	if (!moved)
	{
		return { false, move_error };
	}

	Logger::handle().write(LogTypes::Error, std::format("Moved message {} to the DLQ: {}", message_key, reason));
	return { true, std::nullopt };
}

auto HybridAdapter::move_message_to_dlq(const std::string& message_key, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto now = current_time_ms();

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	std::string check_sql = std::format(
		"SELECT queue FROM {} WHERE message_key = ?",
		sqlite_config_.message_index_table
	);

	auto check_stmt_result = db_.prepare(check_sql);
	if (!check_stmt_result)
	{
		db_.rollback();
		return { false, check_stmt_result.error() };
	}
	auto check_stmt = *check_stmt_result;
	check_stmt->bind_text(1, message_key);

	int step_result = check_stmt->step();
	if (step_result != SQLITE_ROW && step_result != SQLITE_DONE)
	{
		db_.rollback();
		return { false, step_error(step_result) };
	}

	std::string queue;
	if (step_result == SQLITE_ROW)
	{
		queue = check_stmt->column_text(0);
	}

	const auto message_id = extract_message_id_from_key(message_key);
	const auto active_path = build_payload_path(queue, message_id);
	if (!queue.empty() && was_moved(active_path, build_archive_path(queue, message_id)))
	{
		auto [deleted, delete_error] = delete_rows(message_key);
		if (!deleted)
		{
			db_.rollback();
			return { false, delete_error };
		}

		auto commit_result = db_.commit();
		if (!commit_result)
		{
			db_.rollback();
			return { false, commit_result.error() };
		}

		log_finished_move("ACK", message_key);
		return { true, std::nullopt };
	}

	std::string update_idx_sql = std::format(
		"UPDATE {} SET state = 'dlq', lease_until = NULL, dlq_reason = ?, dlq_at = ? WHERE message_key = ?",
		sqlite_config_.message_index_table
	);

	auto idx_stmt_result = db_.prepare(update_idx_sql);
	if (!idx_stmt_result)
	{
		db_.rollback();
		return { false, idx_stmt_result.error() };
	}
	auto idx_stmt = *idx_stmt_result;
	idx_stmt->bind_text(1, reason);
	idx_stmt->bind_int64(2, current_time_ms());
	idx_stmt->bind_text(3, message_key);

	if (idx_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "update to dlq failed" };
	}

	std::string update_kv_sql = std::format(
		"UPDATE {} SET value = json_set(value, '$.dlqReason', ?, '$.dlqAt', ?), updated_at = ? WHERE key = ?",
		sqlite_config_.kv_table
	);

	auto kv_stmt_result = db_.prepare(update_kv_sql);
	auto kv_stmt = kv_stmt_result.value_or(nullptr);
	if (kv_stmt)
	{
		kv_stmt->bind_text(1, reason);
		kv_stmt->bind_int64(2, now);
		kv_stmt->bind_int64(3, now);
		kv_stmt->bind_text(4, message_key);
		kv_stmt->step();
	}

	const auto moved_before = !queue.empty() && was_moved(active_path, build_dlq_path(queue, message_id));
	if (!queue.empty() && !moved_before && !is_message_file_missing(active_path))
	{
		auto [dlq_ok, dlq_error] = move_payload(queue, message_id, build_dlq_path(queue, message_id));
		if (!dlq_ok)
		{
			db_.rollback();
			return { false, dlq_error.value_or("failed to move payload to dlq") };
		}
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	if (moved_before)
	{
		log_finished_move("move to the DLQ", message_key);
	}

	return { true, std::nullopt };
}

auto HybridAdapter::write_payload(const std::string& queue, const std::string& message_id, const std::string& payload)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto path = build_payload_path(queue, message_id);
	return atomic_write(path, payload);
}

auto HybridAdapter::read_message(const std::string& queue, const std::string& message_key, const std::string& payload_path)
	-> std::tuple<std::optional<MessageEnvelope>, std::optional<ReadError>>
{
	auto stmt_result = db_.prepare(std::format("SELECT value FROM {} WHERE key = ?", sqlite_config_.kv_table));
	if (!stmt_result)
	{
		return { std::nullopt, ReadError{ stmt_result.error() } };
	}
	auto stmt = *stmt_result;
	stmt->bind_text(1, message_key);

	int step_result = stmt->step();
	if (step_result == SQLITE_DONE)
	{
		return { std::nullopt, ReadError{ "envelope not found", true } };
	}
	if (step_result != SQLITE_ROW)
	{
		return { std::nullopt, ReadError{ step_error(step_result) } };
	}

	try
	{
		auto envelope = json::parse(stmt->column_text(0));
		MessageEnvelope message;
		message.key = message_key;
		message.message_id = envelope.at("messageId").get<std::string>();
		message.queue = envelope.at("queue").get<std::string>();
		if (message.queue != queue || message.message_id != extract_message_id_from_key(message_key))
		{
			return { std::nullopt, ReadError{ "stored envelope does not match message index", true } };
		}
		message.priority = envelope.value("priority", 0);
		message.created_at_ms = envelope.value("createdAt", static_cast<int64_t>(0));

		auto [content, read_error] = read_message_file(payload_path);
		if (!content.has_value())
		{
			return { std::nullopt, read_error };
		}

		auto stored = json::parse(*content);
		message.payload_json = stored.at("payload").get<std::string>();
		message.attributes_json = stored.value("attributes", "{}");
		return { std::move(message), std::nullopt };
	}
	catch (const json::exception&)
	{
		return { std::nullopt, ReadError{ "invalid stored envelope or payload", true } };
	}
}

auto HybridAdapter::move_payload(const std::string& queue, const std::string& message_id, const std::string& target_path)
	-> std::tuple<bool, std::optional<std::string>>
{
	const auto active_path = build_payload_path(queue, message_id);
	auto source_path = active_path;
	for (const auto& moved_path : { build_archive_path(queue, message_id), build_dlq_path(queue, message_id) })
	{
		if (was_moved(active_path, moved_path))
		{
			source_path = moved_path;
			break;
		}
	}

	// Not checked for a payload: a consumer can give back a message whose payload is missing or cannot be read.
	if (source_path == target_path)
	{
		return { true, std::nullopt };
	}

	std::error_code ec;
	std::filesystem::rename(source_path, target_path, ec);
	if (ec)
	{
		return { false, ec.message() };
	}

	// Outside active/, the payload was left by a request that was cut short. If a power failure undid this move, that request
	// would be finished instead of this one.
	if (source_path != active_path)
	{
		fsync_parent_directory(target_path);
	}

	return { true, std::nullopt };
}

auto HybridAdapter::move_payload_and_commit(const std::string& queue, const std::string& message_id, const std::string& target_path)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto [moved, move_error] = move_payload(queue, message_id, target_path);
	if (!moved)
	{
		db_.rollback();
		return { false, move_error };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		auto [restored, restore_error] = move_payload(queue, message_id, build_payload_path(queue, message_id));
		db_.rollback();
		if (!restored)
		{
			return { false, std::format("{}; restoring the payload failed: {}", commit_result.error(), restore_error.value_or("unknown")) };
		}
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto HybridAdapter::atomic_write(const std::string& target_path, const std::string& content)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto temp_path = target_path + ".tmp";

	// Durable, fail-closed write: abort before rename if the payload temp cannot be fully
	// written (e.g. ENOSPC), so a partial payload never replaces a valid one. (Defect D-02)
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

	fsync_parent_directory(target_path);

	return { true, std::nullopt };
}

auto HybridAdapter::current_time_ms(void) -> int64_t
{
	return current_time_ms_helper();
}

auto HybridAdapter::extract_message_id_from_key(const std::string& message_key) -> std::string
{
	auto pos = message_key.rfind(':');
	if (pos == std::string::npos)
	{
		return message_key;
	}
	return message_key.substr(pos + 1);
}

auto HybridAdapter::extract_queue_from_key(const std::string& message_key) -> std::string
{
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

auto HybridAdapter::list_dlq_messages(const std::string& queue, int32_t limit)
	-> std::tuple<std::vector<DlqMessageInfo>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	std::vector<DlqMessageInfo> dlq_list;

	if (!is_open_)
	{
		return { dlq_list, "adapter not open" };
	}

	std::string sql = std::format(
		"SELECT message_key, queue, dlq_reason, dlq_at, attempt FROM {} "
		"WHERE queue = ? AND state = 'dlq' ORDER BY dlq_at DESC LIMIT ?",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		return { dlq_list, stmt_result.error() };
	}
	auto stmt = *stmt_result;
	stmt->bind_text(1, queue);
	stmt->bind_int(2, limit);

	int step_result = SQLITE_OK;
	while ((step_result = stmt->step()) == SQLITE_ROW)
	{
		DlqMessageInfo info;
		info.message_key = stmt->column_text(0);
		info.queue = stmt->column_text(1);
		info.reason = stmt->column_text(2);
		info.dlq_at_ms = stmt->column_int64(3);
		info.attempt = stmt->column_int(4);
		dlq_list.push_back(info);
	}
	if (step_result != SQLITE_DONE)
	{
		return { std::vector<DlqMessageInfo>{}, step_error(step_result) };
	}

	return { dlq_list, std::nullopt };
}

auto HybridAdapter::reprocess_dlq_message(const std::string& message_key, int32_t restart_ttl_sec)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { false, "adapter not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	auto now = current_time_ms();

	// Get queue info first
	std::string check_sql = std::format(
		"SELECT queue, expired_at FROM {} WHERE message_key = ? AND state = 'dlq'",
		sqlite_config_.message_index_table
	);

	auto check_stmt_result = db_.prepare(check_sql);
	if (!check_stmt_result)
	{
		db_.rollback();
		return { false, check_stmt_result.error() };
	}
	auto check_stmt = *check_stmt_result;
	check_stmt->bind_text(1, message_key);

	if (check_stmt->step() != SQLITE_ROW)
	{
		db_.rollback();
		return { false, "DLQ message not found" };
	}

	std::string queue = check_stmt->column_text(0);
	auto expired_at = check_stmt->column_int64(1);
	if (restart_ttl_sec >= 0)
	{
		expired_at = restart_ttl_sec > 0 ? now + static_cast<int64_t>(restart_ttl_sec) * 1000 : 0;
	}
	if (expired_at > 0 && expired_at <= now)
	{
		db_.rollback();
		return { false, "DLQ message has expired" };
	}

	// The next consume would only move a damaged message back to the DLQ.
	auto message_id = extract_message_id_from_key(message_key);
	auto dlq_path = build_dlq_path(queue, message_id);
	auto active_path = build_payload_path(queue, message_id);
	const auto moved_before = was_moved(dlq_path, active_path);
	auto [message, read_error] = read_message(queue, message_key, moved_before ? active_path : dlq_path);
	if (!message)
	{
		db_.rollback();
		return { false, read_error->message };
	}

	// Reset state to ready
	std::string update_idx_sql = std::format(
		"UPDATE {} SET state = 'ready', lease_until = NULL, available_at = ?, "
		"attempt = 0, dlq_reason = NULL, dlq_at = NULL, expired_at = ? WHERE message_key = ?",
		sqlite_config_.message_index_table
	);

	auto idx_stmt_result = db_.prepare(update_idx_sql);
	if (!idx_stmt_result)
	{
		db_.rollback();
		return { false, idx_stmt_result.error() };
	}
	auto idx_stmt = *idx_stmt_result;
	idx_stmt->bind_int64(1, now);
	idx_stmt->bind_int64(2, expired_at);
	idx_stmt->bind_text(3, message_key);

	if (idx_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "update index for reprocess failed" };
	}

	// Update KV to remove DLQ fields
	std::string update_kv_sql = std::format(
		"UPDATE {} SET value = json_remove(json_set(value, '$.attempt', 0), '$.dlqReason', '$.dlqAt'), "
		"updated_at = ? WHERE key = ?",
		sqlite_config_.kv_table
	);

	auto kv_stmt_result = db_.prepare(update_kv_sql);
	if (!kv_stmt_result)
	{
		db_.rollback();
		return { false, kv_stmt_result.error() };
	}
	auto kv_stmt = *kv_stmt_result;
	kv_stmt->bind_int64(1, now);
	kv_stmt->bind_text(2, message_key);
	if (kv_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "update envelope for reprocess failed" };
	}

	std::error_code ec;
	if (!moved_before)
	{
		if (std::filesystem::exists(active_path, ec) || ec)
		{
			db_.rollback();
			return { false, ec ? ec.message() : "active payload already exists" };
		}
		std::filesystem::rename(dlq_path, active_path, ec);
		if (ec)
		{
			db_.rollback();
			return { false, ec.message() };
		}
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		if (!moved_before)
		{
			std::filesystem::rename(active_path, dlq_path, ec);
		}
		db_.rollback();
		if (ec)
		{
			return { false, std::format("{}; restoring DLQ payload failed: {}", commit_result.error(), ec.message()) };
		}
		return { false, commit_result.error() };
	}

	if (moved_before)
	{
		log_finished_move("reprocess", message_key);
	}

	return { true, std::nullopt };
}

auto HybridAdapter::get_all_queues(void) -> std::vector<std::string>
{
	std::vector<std::string> queues;

	std::string sql = std::format(
		"SELECT DISTINCT queue FROM {}",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	auto stmt = stmt_result.value_or(nullptr);
	if (stmt)
	{
		while (stmt->step() == SQLITE_ROW)
		{
			std::string q = stmt->column_text(0);
			if (!q.empty())
			{
				queues.push_back(q);
			}
		}
	}

	// Also check filesystem for queues
	std::error_code ec;
	if (std::filesystem::exists(payload_root_, ec))
	{
		for (std::filesystem::directory_iterator entry(payload_root_, ec), end; entry != end; entry.increment(ec))
		{
			if (entry->is_directory(ec))
			{
				std::string queue_name = entry->path().filename().string();
				if (std::find(queues.begin(), queues.end(), queue_name) == queues.end())
				{
					queues.push_back(queue_name);
				}
			}
		}
	}

	return queues;
}

auto HybridAdapter::list_payload_files(const std::string& queue, const std::string& subdir)
	-> std::tuple<std::vector<std::string>, std::optional<std::string>>
{
	std::vector<std::string> message_ids;

	std::string dir_path = std::format("{}/{}/{}", payload_root_, queue, subdir);

	std::error_code ec;
	if (!std::filesystem::exists(dir_path, ec) && !ec)
	{
		return { message_ids, std::nullopt };
	}

	std::error_code status_ec;
	for (std::filesystem::directory_iterator entry(dir_path, ec), end; entry != end; entry.increment(ec))
	{
		if (entry->is_regular_file(status_ec))
		{
			std::string filename = entry->path().filename().string();
			// Remove .json extension
			if (filename.size() > 5 && filename.substr(filename.size() - 5) == ".json")
			{
				message_ids.push_back(filename.substr(0, filename.size() - 5));
			}
		}
	}
	if (ec)
	{
		return { message_ids, std::format("cannot list {}: {}", dir_path, ec.message()) };
	}

	return { message_ids, std::nullopt };
}

auto HybridAdapter::get_indexed_message_ids(const std::string& queue, const std::string& state)
	-> std::tuple<std::vector<std::string>, std::optional<std::string>>
{
	std::vector<std::string> message_ids;

	if (state.empty())
	{
		std::string sql = std::format(
			"SELECT message_key FROM {} WHERE queue = ?",
			sqlite_config_.message_index_table
		);

		auto stmt_result = db_.prepare(sql);
		if (!stmt_result)
		{
			return { message_ids, stmt_result.error() };
		}
		auto stmt = *stmt_result;
		stmt->bind_text(1, queue);

		while (stmt->step() == SQLITE_ROW)
		{
			std::string key = stmt->column_text(0);
			if (!key.empty())
			{
				auto message_id = extract_message_id_from_key(key);
				message_ids.push_back(message_id);
			}
		}
	}
	else
	{
		std::string sql = std::format(
			"SELECT message_key FROM {} WHERE queue = ? AND state = ?",
			sqlite_config_.message_index_table
		);

		auto stmt_result = db_.prepare(sql);
		if (!stmt_result)
		{
			return { message_ids, stmt_result.error() };
		}
		auto stmt = *stmt_result;
		stmt->bind_text(1, queue);
		stmt->bind_text(2, state);

		while (stmt->step() == SQLITE_ROW)
		{
			std::string key = stmt->column_text(0);
			if (!key.empty())
			{
				auto message_id = extract_message_id_from_key(key);
				message_ids.push_back(message_id);
			}
		}
	}

	return { message_ids, std::nullopt };
}

auto HybridAdapter::check_consistency(const std::string& queue)
	-> std::tuple<ConsistencyReport, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	ConsistencyReport report;

	if (!is_open_)
	{
		return { report, "adapter not open" };
	}

	std::vector<std::string> queues_to_check;
	if (queue.empty())
	{
		queues_to_check = get_all_queues();
	}
	else
	{
		queues_to_check.push_back(queue);
	}

	for (const auto& q : queues_to_check)
	{
		// Get indexed messages (ready, inflight, delayed states have payload in active/)
		auto [indexed_active, idx_error] = get_indexed_message_ids(q, "");
		if (idx_error.has_value())
		{
			Logger::handle().write(
				LogTypes::Error,
				std::format("Failed to get indexed messages for queue {}: {}", q, idx_error.value())
			);
			continue;
		}

		// Filter by state: ready, inflight, delayed should have payload in active/
		std::string active_sql = std::format(
			"SELECT message_key FROM {} WHERE queue = ? AND state IN ('ready', 'inflight', 'delayed')",
			sqlite_config_.message_index_table
		);

		auto active_stmt_result = db_.prepare(active_sql);
		auto active_stmt = active_stmt_result.value_or(nullptr);
		std::vector<std::string> indexed_active_ids;
		if (active_stmt)
		{
			active_stmt->bind_text(1, q);

			while (active_stmt->step() == SQLITE_ROW)
			{
				std::string key = active_stmt->column_text(0);
				if (!key.empty())
				{
					indexed_active_ids.push_back(extract_message_id_from_key(key));
				}
			}
		}

		// Get DLQ indexed messages
		std::string dlq_sql = std::format(
			"SELECT message_key FROM {} WHERE queue = ? AND state = 'dlq'",
			sqlite_config_.message_index_table
		);

		auto dlq_stmt_result = db_.prepare(dlq_sql);
		auto dlq_stmt = dlq_stmt_result.value_or(nullptr);
		std::vector<std::string> indexed_dlq_ids;
		if (dlq_stmt)
		{
			dlq_stmt->bind_text(1, q);

			while (dlq_stmt->step() == SQLITE_ROW)
			{
				std::string key = dlq_stmt->column_text(0);
				if (!key.empty())
				{
					indexed_dlq_ids.push_back(extract_message_id_from_key(key));
				}
			}
		}

		// Get actual payload files
		auto [active_files, active_files_error] = list_payload_files(q, "active");
		auto [dlq_files, dlq_files_error] = list_payload_files(q, "dlq");
		auto [archive_files, archive_files_error] = list_payload_files(q, "archive");
		auto list_error = active_files_error ? active_files_error : dlq_files_error;
		if (list_error.has_value())
		{
			// Payloads left out of a list would be reported as missing, and repair would move their messages to the DLQ.
			// The archive is only searched for stale files, so a part of its list does no harm.
			Logger::handle().write(
				LogTypes::Error,
				std::format("Failed to list payload files for queue {}: {}", q, list_error.value())
			);
			continue;
		}

		// Check for orphan payloads in active/ (file exists but no index)
		for (const auto& file_id : active_files)
		{
			if (std::find(indexed_active_ids.begin(), indexed_active_ids.end(), file_id) == indexed_active_ids.end())
			{
				ConsistencyIssue issue;
				issue.type = ConsistencyIssueType::OrphanPayload;
				issue.queue = q;
				issue.message_key = std::format("msg:{}:{}", q, file_id);
				issue.payload_path = build_payload_path(q, file_id);
				issue.description = std::format("Orphan payload in active/: {}", file_id);
				report.issues.push_back(issue);
				report.orphan_payloads++;
			}
		}

		// Check for orphan payloads in dlq/ (file exists but no index)
		for (const auto& file_id : dlq_files)
		{
			if (std::find(indexed_dlq_ids.begin(), indexed_dlq_ids.end(), file_id) == indexed_dlq_ids.end())
			{
				ConsistencyIssue issue;
				issue.type = ConsistencyIssueType::OrphanPayload;
				issue.queue = q;
				issue.message_key = std::format("msg:{}:{}", q, file_id);
				issue.payload_path = build_dlq_path(q, file_id);
				issue.description = std::format("Orphan payload in dlq/: {}", file_id);
				report.issues.push_back(issue);
				report.orphan_payloads++;
			}
		}

		// Check for missing payloads (index exists but no file)
		for (const auto& idx_id : indexed_active_ids)
		{
			if (std::find(active_files.begin(), active_files.end(), idx_id) == active_files.end())
			{
				ConsistencyIssue issue;
				issue.type = ConsistencyIssueType::MissingPayload;
				issue.queue = q;
				issue.message_key = std::format("msg:{}:{}", q, idx_id);
				issue.payload_path = build_payload_path(q, idx_id);
				issue.description = std::format("Missing payload for indexed message: {}", idx_id);
				report.issues.push_back(issue);
				report.missing_payloads++;
			}
		}

		for (const auto& idx_id : indexed_dlq_ids)
		{
			if (std::find(dlq_files.begin(), dlq_files.end(), idx_id) == dlq_files.end())
			{
				ConsistencyIssue issue;
				issue.type = ConsistencyIssueType::MissingPayload;
				issue.queue = q;
				issue.message_key = std::format("msg:{}:{}", q, idx_id);
				issue.payload_path = build_dlq_path(q, idx_id);
				issue.description = std::format("Missing DLQ payload for indexed message: {}", idx_id);
				report.issues.push_back(issue);
				report.missing_payloads++;
			}
		}

		// Check for stale archives (older than retention period, e.g., 7 days)
		auto retention_ms = static_cast<int64_t>(7 * 24 * 60 * 60 * 1000); // 7 days

		for (const auto& archive_id : archive_files)
		{
			auto archive_path = build_archive_path(q, archive_id);

			std::error_code ec;
			auto last_write = std::filesystem::last_write_time(archive_path, ec);
			if (!ec)
			{
				// Age must be computed with the file clock's own now(): subtracting a
				// file_clock timestamp from a system_clock one mixes epochs (they differ on
				// libstdc++) and previously mis-flagged every archive as stale. (Defect D-08)
				auto age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
					std::filesystem::file_time_type::clock::now() - last_write
				).count();

				if (age_ms > retention_ms)
				{
					ConsistencyIssue issue;
					issue.type = ConsistencyIssueType::StaleArchive;
					issue.queue = q;
					issue.message_key = std::format("msg:{}:{}", q, archive_id);
					issue.payload_path = archive_path;
					issue.description = std::format("Stale archive (older than 7 days): {}", archive_id);
					report.issues.push_back(issue);
					report.stale_archives++;
				}
			}
		}
	}

	Logger::handle().write(
		LogTypes::Information,
		std::format("Consistency check completed: {} orphan payloads, {} missing payloads, {} stale archives",
			report.orphan_payloads, report.missing_payloads, report.stale_archives)
	);

	return { report, std::nullopt };
}

auto HybridAdapter::repair_consistency(const ConsistencyReport& report)
	-> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	int32_t repaired = 0;
	auto now = current_time_ms();

	for (const auto& issue : report.issues)
	{
		switch (issue.type)
		{
		case ConsistencyIssueType::OrphanPayload:
		{
			// Create index entry for orphan payload
			std::ifstream file(issue.payload_path);
			if (file.is_open())
			{
				std::string content((std::istreambuf_iterator<char>(file)),
					std::istreambuf_iterator<char>());
				file.close();

				try
				{
					json payload_json = json::parse(content);
					std::string message_id = extract_message_id_from_key(issue.message_key);

					// Create envelope in KV
					json envelope;
					envelope["messageId"] = message_id;
					envelope["queue"] = issue.queue;
					envelope["payloadPath"] = issue.payload_path;
					envelope["priority"] = 0;
					envelope["attempt"] = 0;
					envelope["createdAt"] = now;
					envelope["repairedAt"] = now;

					std::string insert_kv_sql = std::format(
						"INSERT OR IGNORE INTO {} (key, value, value_type, created_at, updated_at) "
						"VALUES (?, ?, 'message', ?, ?)",
						sqlite_config_.kv_table
					);

					auto kv_stmt_result = db_.prepare(insert_kv_sql);
					auto kv_stmt = kv_stmt_result.value_or(nullptr);
					bool kv_ok = false;
					if (kv_stmt)
					{
						kv_stmt->bind_text(1, issue.message_key);
						kv_stmt->bind_text(2, envelope.dump());
						kv_stmt->bind_int64(3, now);
						kv_stmt->bind_int64(4, now);
						kv_ok = (kv_stmt->step() == SQLITE_DONE);
					}

					// Create index entry
					std::string insert_idx_sql = std::format(
						"INSERT OR IGNORE INTO {} (queue, state, priority, available_at, attempt, message_key) "
						"VALUES (?, 'ready', 0, ?, 0, ?)",
						sqlite_config_.message_index_table
					);

					auto idx_stmt_result = db_.prepare(insert_idx_sql);
					auto idx_stmt = idx_stmt_result.value_or(nullptr);
					bool idx_ok = false;
					if (idx_stmt)
					{
						idx_stmt->bind_text(1, issue.queue);
						idx_stmt->bind_int64(2, now);
						idx_stmt->bind_text(3, issue.message_key);
						idx_ok = (idx_stmt->step() == SQLITE_DONE);
					}

					if (kv_ok || idx_ok)
					{
						repaired++;
						Logger::handle().write(
							LogTypes::Information,
							std::format("Repaired orphan payload: {}", issue.message_key)
						);
					}
				}
				catch (const json::exception& e)
				{
					Logger::handle().write(
						LogTypes::Error,
						std::format("Failed to repair orphan payload {}: {}", issue.message_key, e.what())
					);
				}
			}
			break;
		}

		case ConsistencyIssueType::MissingPayload:
		{
			// Move to DLQ or delete index entry
			std::string update_sql = std::format(
				"UPDATE {} SET state = 'dlq', dlq_reason = 'missing_payload', dlq_at = ? "
				"WHERE message_key = ?",
				sqlite_config_.message_index_table
			);

			auto stmt_result = db_.prepare(update_sql);
			auto stmt = stmt_result.value_or(nullptr);
			if (stmt)
			{
				stmt->bind_int64(1, now);
				stmt->bind_text(2, issue.message_key);

				if (stmt->step() == SQLITE_DONE)
				{
					repaired++;
					Logger::handle().write(
						LogTypes::Information,
						std::format("Moved message with missing payload to DLQ: {}", issue.message_key)
					);
				}
			}
			break;
		}

		case ConsistencyIssueType::StaleArchive:
		{
			// Delete stale archive files
			std::error_code ec;
			if (std::filesystem::remove(issue.payload_path, ec))
			{
				repaired++;
				Logger::handle().write(
					LogTypes::Information,
					std::format("Deleted stale archive: {}", issue.payload_path)
				);
			}
			break;
		}

		case ConsistencyIssueType::InvalidState:
		{
			// Reset to ready state
			std::string update_sql = std::format(
				"UPDATE {} SET state = 'ready', available_at = ? WHERE message_key = ?",
				sqlite_config_.message_index_table
			);

			auto stmt_result = db_.prepare(update_sql);
			auto stmt = stmt_result.value_or(nullptr);
			if (stmt)
			{
				stmt->bind_int64(1, now);
				stmt->bind_text(2, issue.message_key);

				if (stmt->step() == SQLITE_DONE)
				{
					repaired++;
				}
			}
			break;
		}
		}
	}

	Logger::handle().write(
		LogTypes::Information,
		std::format("Consistency repair completed: {} issues repaired", repaired)
	);

	return { repaired, std::nullopt };
}

auto HybridAdapter::purge_expired_messages(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	auto now = current_time_ms();

	// Get expired message keys and their queues for payload file cleanup
	std::string select_sql = std::format(
		"SELECT message_key, queue FROM {} WHERE expired_at > 0 AND expired_at <= ? AND state IN ('ready', 'delayed')",
		sqlite_config_.message_index_table
	);

	auto select_stmt_result = db_.prepare(select_sql);
	if (!select_stmt_result)
	{
		return { 0, select_stmt_result.error() };
	}
	auto select_stmt = *select_stmt_result;
	select_stmt->bind_int64(1, now);

	std::vector<PurgeTarget> targets;
	int step_result = SQLITE_OK;
	while ((step_result = select_stmt->step()) == SQLITE_ROW)
	{
		auto message_key = select_stmt->column_text(0);
		auto payload_path = build_payload_path(select_stmt->column_text(1), extract_message_id_from_key(message_key));
		targets.push_back({ message_key, payload_path });
	}
	if (step_result != SQLITE_DONE)
	{
		return { 0, step_error(step_result) };
	}

	return purge_messages(targets);
}

auto HybridAdapter::purge_dlq_messages(const std::string& queue, int64_t older_than_ms) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!is_open_)
	{
		return { 0, "adapter not open" };
	}

	// DLQ entries with a recorded dlq_at at or before the cutoff are past retention. (D-07)
	std::string select_sql = std::format(
		"SELECT message_key FROM {} WHERE queue = ? AND state = 'dlq' AND dlq_at > 0 AND dlq_at <= ?",
		sqlite_config_.message_index_table
	);

	auto select_stmt_result = db_.prepare(select_sql);
	if (!select_stmt_result)
	{
		return { 0, select_stmt_result.error() };
	}
	auto select_stmt = *select_stmt_result;
	select_stmt->bind_text(1, queue);
	select_stmt->bind_int64(2, older_than_ms);

	std::vector<PurgeTarget> targets;
	int step_result = SQLITE_OK;
	while ((step_result = select_stmt->step()) == SQLITE_ROW)
	{
		auto message_key = select_stmt->column_text(0);
		targets.push_back({ message_key, build_dlq_path(queue, extract_message_id_from_key(message_key)) });
	}
	if (step_result != SQLITE_DONE)
	{
		return { 0, step_error(step_result) };
	}

	return purge_messages(targets);
}

auto HybridAdapter::purge_messages(const std::vector<PurgeTarget>& targets) -> std::tuple<int32_t, std::optional<std::string>>
{
	// Only the rows tell where the payload files are, so the rows go last: a purge cut short by a full disk or a crash is
	// taken up again by the next one, and so is a file that cannot be deleted. Deleting the files first also frees the space
	// that deleting the rows needs.
	std::vector<std::string> message_keys;
	std::optional<std::string> file_error;
	for (const auto& target : targets)
	{
		std::error_code ec;
		std::filesystem::remove(target.payload_path, ec);
		if (!ec)
		{
			message_keys.push_back(target.message_key);
		}
		else if (!file_error.has_value())
		{
			file_error = std::format("cannot delete {}: {}", target.payload_path, ec.message());
		}
	}

	auto [purged, row_error] = purge_message_rows(db_, sqlite_config_, message_keys);
	if (file_error.has_value() && row_error.has_value())
	{
		return { purged, std::format("{}; {}", file_error.value(), row_error.value()) };
	}

	return { purged, file_error.has_value() ? file_error : row_error };
}
