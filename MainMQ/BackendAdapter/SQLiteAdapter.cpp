#include "SQLiteAdapter.h"

#include "Converter.h"
#include "FailedMessage.h"
#include "File.h"
#include "Generator.h"
#include "Logger.h"
#include "MessagePurge.h"

#include <nlohmann/json.hpp>
#include <sqlite3.h>

#include <chrono>
#include <filesystem>
#include <format>
#include <set>

using json = nlohmann::json;

using namespace Utilities;

namespace
{
	auto replace_all(std::string& source, const std::string& from, const std::string& to) -> void
	{
		if (from.empty())
		{
			return;
		}

		size_t offset = 0;
		while ((offset = source.find(from, offset)) != std::string::npos)
		{
			source.replace(offset, from.length(), to);
			offset += to.length();
		}
	}

	auto current_time_ms() -> int64_t
	{
		return std::chrono::duration_cast<std::chrono::milliseconds>(
			std::chrono::system_clock::now().time_since_epoch()
		).count();
	}

	auto affected_rows(DataBase::SQLite& db) -> int32_t
	{
		auto stmt_result = db.prepare("SELECT changes();");
		if (!stmt_result)
		{
			return -1;
		}

		auto stmt = *stmt_result;
		if (stmt->step() == SQLITE_ROW)
		{
			return stmt->column_int(0);
		}

		return -1;
	}

	auto step_error(int step_result) -> std::string
	{
		return std::format("cannot read database : {}", sqlite3_errstr(step_result));
	}

	auto state_to_string(MessageState state) -> std::string
	{
		switch (state)
		{
		case MessageState::Ready: return "ready";
		case MessageState::Inflight: return "inflight";
		case MessageState::Delayed: return "delayed";
		case MessageState::Dlq: return "dlq";
		case MessageState::Archived: return "archived";
		default: return "unknown";
		}
	}

	auto string_to_state(const std::string& state) -> MessageState
	{
		if (state == "ready") return MessageState::Ready;
		if (state == "inflight") return MessageState::Inflight;
		if (state == "delayed") return MessageState::Delayed;
		if (state == "dlq") return MessageState::Dlq;
		if (state == "archived") return MessageState::Archived;
		return MessageState::Ready;
	}

	// Throws json::exception if the envelope cannot be delivered.
	auto read_envelope(const json& envelope, const std::string& queue) -> MessageEnvelope
	{
		MessageEnvelope message;
		message.message_id = envelope.value("messageId", "");
		message.queue = envelope.value("queue", queue);
		message.payload_json = envelope.at("payload").get<std::string>();
		message.attributes_json = envelope.value("attributes", "");
		message.created_at_ms = envelope.value("createdAt", static_cast<int64_t>(0));
		return message;
	}

	// The text of the exception quotes the stored value, and with it the payload.
	auto parse_error(const std::string& what, const json::exception& exception) -> std::string
	{
		return std::format("failed to parse {}: json error {}", what, exception.id);
	}
} // namespace

SQLiteAdapter::SQLiteAdapter(const std::string& schema_path)
	: is_open_(false), schema_path_(schema_path)
{
}

SQLiteAdapter::~SQLiteAdapter(void) { close(); }

auto SQLiteAdapter::open(const BackendConfig& config) -> std::tuple<bool, std::optional<std::string>>
{
	if (config.type != BackendType::SQLite)
	{
		return { false, "backend type mismatch" };
	}

	sqlite_config_ = config.sqlite;
	failed_root_ = config.failed_root;
	if (sqlite_config_.kv_table.empty())
	{
		sqlite_config_.kv_table = "kv";
	}
	if (sqlite_config_.message_index_table.empty())
	{
		sqlite_config_.message_index_table = "msg_index";
	}
	if (sqlite_config_.db_path.empty())
	{
		return { false, "sqlite db path is empty" };
	}

	std::filesystem::path db_path(sqlite_config_.db_path);
	if (!db_path.parent_path().empty())
	{
		std::error_code error_code;
		std::filesystem::create_directories(db_path.parent_path(), error_code);
		if (error_code)
		{
			return { false, error_code.message() };
		}
	}

	auto open_result = db_.open(sqlite_config_.db_path);
	if (!open_result)
	{
		return { false, open_result.error() };
	}

	if (sqlite_config_.busy_timeout_ms > 0)
	{
		auto timeout_result = db_.set_busy_timeout(sqlite_config_.busy_timeout_ms);
		if (!timeout_result)
		{
			return { false, timeout_result.error() };
		}
	}

	auto [pragma_ok, pragma_message] = apply_pragmas();
	if (!pragma_ok)
	{
		return { false, pragma_message };
	}

	auto [schema_ok, schema_message] = ensure_schema();
	if (!schema_ok)
	{
		return { false, schema_message };
	}

	is_open_ = true;
	return { true, std::nullopt };
}

auto SQLiteAdapter::close(void) -> void
{
	is_open_ = false;
	db_.close();
}

auto SQLiteAdapter::enqueue(const MessageEnvelope& message) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	auto now = current_time_ms();

	// Build envelope JSON for kv table
	json envelope;
	envelope["messageId"] = message.message_id;
	envelope["queue"] = message.queue;
	envelope["payload"] = message.payload_json;
	envelope["attributes"] = message.attributes_json;
	envelope["priority"] = message.priority;
	envelope["attempt"] = message.attempt;
	envelope["createdAt"] = message.created_at_ms > 0 ? message.created_at_ms : now;

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	// Insert into kv table
	std::string kv_sql = std::format(
		"INSERT INTO {} (key, value, value_type, created_at, updated_at) VALUES (?, ?, ?, ?, ?);",
		sqlite_config_.kv_table
	);

	auto kv_stmt_result = db_.prepare(kv_sql);
	if (!kv_stmt_result)
	{
		db_.rollback();
		return { false, kv_stmt_result.error() };
	}

	auto kv_stmt = *kv_stmt_result;
	kv_stmt->bind_text(1, message.key);
	kv_stmt->bind_text(2, envelope.dump());
	kv_stmt->bind_text(3, "message");
	kv_stmt->bind_int64(4, now);
	kv_stmt->bind_int64(5, now);

	if (kv_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "failed to insert into kv table" };
	}

	// Insert into msg_index table
	std::string idx_sql = std::format(
		"INSERT INTO {} (queue, state, priority, available_at, attempt, target_consumer_id, message_key, expired_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?);",
		sqlite_config_.message_index_table
	);

	auto idx_stmt_result = db_.prepare(idx_sql);
	if (!idx_stmt_result)
	{
		db_.rollback();
		return { false, idx_stmt_result.error() };
	}

	auto idx_stmt = *idx_stmt_result;
	auto available_at = message.available_at_ms > 0 ? message.available_at_ms : now;
	auto state = available_at > now ? MessageState::Delayed : MessageState::Ready;

	idx_stmt->bind_text(1, message.queue);
	idx_stmt->bind_text(2, state_to_string(state));
	idx_stmt->bind_int(3, message.priority);
	idx_stmt->bind_int64(4, available_at);
	idx_stmt->bind_int(5, message.attempt);
	idx_stmt->bind_text(6, message.target_consumer_id);
	idx_stmt->bind_text(7, message.key);
	idx_stmt->bind_int64(8, message.expired_at_ms);

	if (idx_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "failed to insert into msg_index table" };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::lease_next(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec)
	-> LeaseResult
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		LeaseResult result;
		result.error = "database is not open";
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

		auto [ok, move_error] = move_damaged_message(*damaged_key, result.error.value_or("unknown"));
		if (!ok)
		{
			result.error = move_error;
			return result;
		}
		moved_key = damaged_key;
	}
}

auto SQLiteAdapter::lease_first_ready(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec)
	-> std::tuple<LeaseResult, std::optional<std::string>>
{
	LeaseResult result;

	auto now = current_time_ms();
	auto lease_until = now + (static_cast<int64_t>(visibility_timeout_sec) * 1000);

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		result.error = tx_result.error();
		return { result, std::nullopt };
	}

	// Find next ready message (priority DESC, available_at ASC)
	// Filter by target_consumer_id: empty string matches any consumer, otherwise must match exactly
	// Filter expired messages: skip messages where expired_at > 0 AND expired_at <= now
	std::string select_sql = std::format(
		"SELECT message_key, priority, attempt FROM {} "
		"WHERE queue = ? AND state = 'ready' AND available_at <= ? "
		"AND (target_consumer_id = '' OR target_consumer_id = ?) "
		"AND (expired_at = 0 OR expired_at > ?) "
		"ORDER BY priority DESC, available_at ASC LIMIT 1;",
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
		// SQLITE_DONE: no message available, not an error
		if (step_result != SQLITE_DONE)
		{
			result.error = step_error(step_result);
		}
		return { result, std::nullopt };
	}

	std::string message_key = select_stmt->column_text(0);
	int32_t priority = select_stmt->column_int(1);
	int32_t attempt = select_stmt->column_int(2);

	auto lease_id = Generator::guid();
	std::string update_sql = std::format(
		"UPDATE {} SET state = 'inflight', lease_until = ?, attempt = ?, lease_id = ?, lease_consumer_id = ? WHERE message_key = ?;",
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
		result.error = "failed to update message state";
		return { result, std::nullopt };
	}

	auto [message, read_error] = read_message(queue, message_key);
	if (!message.has_value())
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

	message->priority = priority;
	message->attempt = attempt + 1;
	result.leased = true;
	result.message = message;
	result.lease = lease;

	return { result, std::nullopt };
}

auto SQLiteAdapter::read_message(const std::string& queue, const std::string& message_key)
	-> std::tuple<std::optional<MessageEnvelope>, std::optional<ReadError>>
{
	auto stmt_result = db_.prepare(std::format("SELECT value FROM {} WHERE key = ?;", sqlite_config_.kv_table));
	if (!stmt_result)
	{
		return { std::nullopt, ReadError{ stmt_result.error() } };
	}

	auto stmt = *stmt_result;
	stmt->bind_text(1, message_key);

	int step_result = stmt->step();
	if (step_result == SQLITE_DONE)
	{
		return { std::nullopt, ReadError{ "message not found in kv table", true } };
	}
	if (step_result != SQLITE_ROW)
	{
		return { std::nullopt, ReadError{ step_error(step_result) } };
	}

	try
	{
		auto message = read_envelope(json::parse(stmt->column_text(0)), queue);
		message.key = message_key;
		return { message, std::nullopt };
	}
	catch (const json::exception& e)
	{
		return { std::nullopt, ReadError{ parse_error("message", e), true } };
	}
}

auto SQLiteAdapter::ack(const LeaseToken& lease) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	// Delete from msg_index (CASCADE will not delete kv, so delete explicitly)
	std::string idx_sql = std::format(
		"DELETE FROM {} WHERE message_key = ? AND state = 'inflight' AND (? = '' OR lease_id = ?) AND lease_consumer_id = ? AND lease_until > ?;",
		sqlite_config_.message_index_table
	);

	auto idx_stmt_result = db_.prepare(idx_sql);
	if (!idx_stmt_result)
	{
		db_.rollback();
		return { false, idx_stmt_result.error() };
	}

	auto idx_stmt = *idx_stmt_result;
	idx_stmt->bind_text(1, lease.message_key);
	idx_stmt->bind_text(2, lease.lease_id);
	idx_stmt->bind_text(3, lease.lease_id);
	idx_stmt->bind_text(4, lease.consumer_id);
	idx_stmt->bind_int64(5, current_time_ms());

	if (idx_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "failed to delete from msg_index" };
	}

	if (affected_rows(db_) <= 0)
	{
		db_.rollback();
		return { false, "ack rejected: lease not held, already expired, or held by another consumer" };
	}

	// Delete from kv table
	std::string kv_sql = std::format(
		"DELETE FROM {} WHERE key = ?;",
		sqlite_config_.kv_table
	);

	auto kv_stmt_result = db_.prepare(kv_sql);
	if (!kv_stmt_result)
	{
		db_.rollback();
		return { false, kv_stmt_result.error() };
	}

	auto kv_stmt = *kv_stmt_result;
	kv_stmt->bind_text(1, lease.message_key);

	if (kv_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "failed to delete from kv table" };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::nack(const LeaseToken& lease, const std::string& reason, const bool& requeue, int32_t retry_limit, bool dlq_enabled)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	auto now = current_time_ms();

	// Cap explicit requeue: if the message has already reached the retry limit, route it to
	// DLQ (to a file if the DLQ is off) instead of ready to prevent an infinite nack-requeue loop on a poison message. (D-06)
	bool effective_requeue = requeue;
	if (requeue && retry_limit >= 0)
	{
		std::string attempt_sql = std::format(
			"SELECT attempt FROM {} WHERE message_key = ? AND state = 'inflight';",
			sqlite_config_.message_index_table
		);
		auto attempt_stmt_result = db_.prepare(attempt_sql);
		if (!attempt_stmt_result)
		{
			return { false, attempt_stmt_result.error() };
		}

		auto attempt_stmt = *attempt_stmt_result;
		attempt_stmt->bind_text(1, lease.message_key);

		int step_result = attempt_stmt->step();
		if (step_result != SQLITE_ROW && step_result != SQLITE_DONE)
		{
			return { false, step_error(step_result) };
		}

		if (step_result == SQLITE_ROW && attempt_stmt->column_int(0) >= retry_limit)
		{
			effective_requeue = false;
		}
	}

	if (effective_requeue)
	{
		auto tx_result = db_.begin_transaction();
		if (!tx_result)
		{
			return { false, tx_result.error() };
		}

		// Return to ready state
		std::string sql = std::format(
			"UPDATE {} SET state = 'ready', lease_until = NULL, lease_id = '', lease_consumer_id = '', available_at = ? WHERE message_key = ? AND state = 'inflight' AND (? = '' OR lease_id = ?) AND lease_consumer_id = ? AND lease_until > ?;",
			sqlite_config_.message_index_table
		);

		auto stmt_result = db_.prepare(sql);
		if (!stmt_result)
		{
			db_.rollback();
			return { false, stmt_result.error() };
		}

		auto stmt = *stmt_result;
		stmt->bind_int64(1, now);
		stmt->bind_text(2, lease.message_key);
		stmt->bind_text(3, lease.lease_id);
		stmt->bind_text(4, lease.lease_id);
		stmt->bind_text(5, lease.consumer_id);
		stmt->bind_int64(6, current_time_ms());

		if (stmt->step() != SQLITE_DONE)
		{
			db_.rollback();
			return { false, "failed to requeue message" };
		}

		if (affected_rows(db_) <= 0)
		{
			db_.rollback();
			return { false, "nack rejected: lease not held, already expired, or held by another consumer" };
		}

		auto commit_result = db_.commit();
		if (!commit_result)
		{
			db_.rollback();
			return { false, commit_result.error() };
		}
	}
	else if (requeue && !dlq_enabled)
	{
		auto tx_result = db_.begin_transaction();
		if (!tx_result)
		{
			return { false, tx_result.error() };
		}

		auto stmt_result = db_.prepare(std::format(
			"SELECT 1 FROM {} WHERE message_key = ? AND state = 'inflight' AND (? = '' OR lease_id = ?) AND lease_consumer_id = ? AND lease_until > ?;",
			sqlite_config_.message_index_table
		));
		if (!stmt_result)
		{
			db_.rollback();
			return { false, stmt_result.error() };
		}

		auto stmt = *stmt_result;
		stmt->bind_text(1, lease.message_key);
		stmt->bind_text(2, lease.lease_id);
		stmt->bind_text(3, lease.lease_id);
		stmt->bind_text(4, lease.consumer_id);
		stmt->bind_int64(5, now);

		int step_result = stmt->step();
		if (step_result != SQLITE_ROW)
		{
			db_.rollback();
			return { false, step_result == SQLITE_DONE
				? "nack rejected: lease not held, already expired, or held by another consumer" : step_error(step_result) };
		}

		return move_message_to_file(lease.message_key, reason);
	}
	else
	{
		// Move to DLQ
		auto tx_result = db_.begin_transaction();
		if (!tx_result)
		{
			return { false, tx_result.error() };
		}

		// Update state to dlq, recording reason and timestamp so list-dlq can show them. (D-13)
		std::string idx_sql = std::format(
			"UPDATE {} SET state = 'dlq', lease_until = NULL, lease_consumer_id = '', dlq_reason = ?, dlq_at = ? WHERE message_key = ? AND state = 'inflight' AND (? = '' OR lease_id = ?) AND lease_consumer_id = ? AND lease_until > ?;",
			sqlite_config_.message_index_table
		);

		auto idx_stmt_result = db_.prepare(idx_sql);
		if (!idx_stmt_result)
		{
			db_.rollback();
			return { false, idx_stmt_result.error() };
		}

		auto idx_stmt = *idx_stmt_result;
		idx_stmt->bind_text(1, reason);
		idx_stmt->bind_int64(2, current_time_ms());
		idx_stmt->bind_text(3, lease.message_key);
		idx_stmt->bind_text(4, lease.lease_id);
		idx_stmt->bind_text(5, lease.lease_id);
		idx_stmt->bind_text(6, lease.consumer_id);
		idx_stmt->bind_int64(7, current_time_ms());

		if (idx_stmt->step() != SQLITE_DONE)
		{
			db_.rollback();
			return { false, "failed to move message to dlq" };
		}

		if (affected_rows(db_) <= 0)
		{
			db_.rollback();
			return { false, "nack rejected: lease not held, already expired, or held by another consumer" };
		}

		// Update kv value with nack reason
		std::string kv_select_sql = std::format(
			"SELECT value FROM {} WHERE key = ?;",
			sqlite_config_.kv_table
		);

		auto kv_select_stmt_result = db_.prepare(kv_select_sql);
		if (!kv_select_stmt_result)
		{
			db_.rollback();
			return { false, kv_select_stmt_result.error() };
		}

		auto kv_select_stmt = *kv_select_stmt_result;
		kv_select_stmt->bind_text(1, lease.message_key);

		if (kv_select_stmt->step() == SQLITE_ROW)
		{
			std::string value_json = kv_select_stmt->column_text(0);
			try
			{
				json envelope = json::parse(value_json);
				envelope["dlqReason"] = reason;
				envelope["dlqAt"] = now;

				std::string kv_update_sql = std::format(
					"UPDATE {} SET value = ?, updated_at = ? WHERE key = ?;",
					sqlite_config_.kv_table
				);

				auto kv_update_stmt_result = db_.prepare(kv_update_sql);
				auto kv_update_stmt = kv_update_stmt_result.value_or(nullptr);
				if (kv_update_stmt)
				{
					kv_update_stmt->bind_text(1, envelope.dump());
					kv_update_stmt->bind_int64(2, now);
					kv_update_stmt->bind_text(3, lease.message_key);
					kv_update_stmt->step();
				}
			}
			catch (const json::exception&)
			{
				// Ignore JSON errors, message still moved to DLQ
			}
		}

		auto commit_result = db_.commit();
		if (!commit_result)
		{
			db_.rollback();
			return { false, commit_result.error() };
		}
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::extend_lease(const LeaseToken& lease, const int32_t& visibility_timeout_sec)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	auto now = current_time_ms();
	auto new_lease_until = now + (static_cast<int64_t>(visibility_timeout_sec) * 1000);

	std::string sql = std::format(
		"UPDATE {} SET lease_until = ? WHERE message_key = ? AND state = 'inflight' AND lease_until > ? AND (? = '' OR lease_id = ?) AND lease_consumer_id = ?;",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		db_.rollback();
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
		db_.rollback();
		return { false, "failed to extend lease" };
	}

	if (affected_rows(db_) <= 0)
	{
		db_.rollback();
		return { false, "extend_lease rejected: lease not held, already expired, or held by another consumer" };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::load_policy(const std::string& queue) -> std::tuple<std::optional<QueuePolicy>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { std::nullopt, "database is not open" };
	}

	std::string policy_key = "policy:" + queue;
	std::string sql = std::format(
		"SELECT value FROM {} WHERE key = ?;",
		sqlite_config_.kv_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		return { std::nullopt, stmt_result.error() };
	}

	auto stmt = *stmt_result;
	stmt->bind_text(1, policy_key);

	int step_result = stmt->step();
	if (step_result == SQLITE_DONE)
	{
		return { std::nullopt, std::nullopt }; // Not found, not an error
	}
	if (step_result != SQLITE_ROW)
	{
		return { std::nullopt, step_error(step_result) };
	}

	std::string value_json = stmt->column_text(0);

	try
	{
		json policy_json = json::parse(value_json);

		QueuePolicy policy;
		policy.visibility_timeout_sec = policy_json.value("visibilityTimeoutSec", 30);
		policy.ttl_sec = policy_json.value("ttlSec", 0);

		if (policy_json.contains("retry"))
		{
			auto& retry = policy_json["retry"];
			policy.retry.limit = retry.value("limit", 5);
			policy.retry.backoff = retry.value("backoff", "exponential");
			policy.retry.initial_delay_sec = retry.value("initialDelaySec", 1);
			policy.retry.max_delay_sec = retry.value("maxDelaySec", 60);
		}

		if (policy_json.contains("dlq"))
		{
			auto& dlq = policy_json["dlq"];
			policy.dlq.enabled = dlq.value("enabled", true);
			policy.dlq.queue = dlq.value("queue", "");
			policy.dlq.retention_days = dlq.value("retentionDays", 14);
			policy.dlq.restart_ttl_on_reprocess = dlq.value("restartTtlOnReprocess", true);
		}

		return { policy, std::nullopt };
	}
	catch (const json::exception& e)
	{
		return { std::nullopt, parse_error("policy", e) };
	}
}

auto SQLiteAdapter::save_policy(const std::string& queue, const QueuePolicy& policy) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	json policy_json;
	policy_json["visibilityTimeoutSec"] = policy.visibility_timeout_sec;
	policy_json["ttlSec"] = policy.ttl_sec;

	policy_json["retry"]["limit"] = policy.retry.limit;
	policy_json["retry"]["backoff"] = policy.retry.backoff;
	policy_json["retry"]["initialDelaySec"] = policy.retry.initial_delay_sec;
	policy_json["retry"]["maxDelaySec"] = policy.retry.max_delay_sec;

	policy_json["dlq"]["enabled"] = policy.dlq.enabled;
	policy_json["dlq"]["queue"] = policy.dlq.queue;
	policy_json["dlq"]["retentionDays"] = policy.dlq.retention_days;
	policy_json["dlq"]["restartTtlOnReprocess"] = policy.dlq.restart_ttl_on_reprocess;

	auto now = current_time_ms();
	std::string policy_key = "policy:" + queue;

	// UPSERT (INSERT OR REPLACE)
	std::string sql = std::format(
		"INSERT OR REPLACE INTO {} (key, value, value_type, created_at, updated_at) VALUES (?, ?, ?, ?, ?);",
		sqlite_config_.kv_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		return { false, stmt_result.error() };
	}

	auto stmt = *stmt_result;
	stmt->bind_text(1, policy_key);
	stmt->bind_text(2, policy_json.dump());
	stmt->bind_text(3, "policy");
	stmt->bind_int64(4, now);
	stmt->bind_int64(5, now);

	if (stmt->step() != SQLITE_DONE)
	{
		return { false, "failed to save policy" };
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::metrics(const std::string& queue) -> std::tuple<QueueMetrics, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	QueueMetrics metrics;

	if (!db_.is_open())
	{
		return { metrics, "database is not open" };
	}

	std::string sql = std::format(
		"SELECT state, COUNT(*) as count FROM {} WHERE queue = ? GROUP BY state;",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		return { metrics, stmt_result.error() };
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
			metrics.ready = count;
		}
		else if (state == "inflight")
		{
			metrics.inflight = count;
		}
		else if (state == "delayed")
		{
			metrics.delayed = count;
		}
		else if (state == "dlq")
		{
			metrics.dlq = count;
		}
	}
	if (step_result != SQLITE_DONE)
	{
		return { QueueMetrics{}, step_error(step_result) };
	}

	return { metrics, std::nullopt };
}

auto SQLiteAdapter::recover_expired_leases(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { 0, "database is not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { 0, tx_result.error() };
	}

	auto now = current_time_ms();

	std::string sql = std::format(
		"UPDATE {} SET state = 'ready', lease_until = NULL WHERE state = 'inflight' AND lease_until <= ?;",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		db_.rollback();
		return { 0, stmt_result.error() };
	}

	auto stmt = *stmt_result;
	stmt->bind_int64(1, now);

	if (stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { 0, "failed to recover expired leases" };
	}

	// Get count of affected rows
	std::string count_sql = "SELECT changes();";
	auto count_stmt_result = db_.prepare(count_sql);
	if (!count_stmt_result)
	{
		db_.rollback();
		return { 0, count_stmt_result.error() };
	}

	auto count_stmt = *count_stmt_result;
	int32_t count = 0;
	if (count_stmt->step() == SQLITE_ROW)
	{
		count = count_stmt->column_int(0);
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { 0, commit_result.error() };
	}

	return { count, std::nullopt };
}

auto SQLiteAdapter::process_delayed_messages(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { 0, "database is not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { 0, tx_result.error() };
	}

	auto now = current_time_ms();

	std::string sql = std::format(
		"UPDATE {} SET state = 'ready' WHERE state = 'delayed' AND available_at <= ?;",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		db_.rollback();
		return { 0, stmt_result.error() };
	}

	auto stmt = *stmt_result;
	stmt->bind_int64(1, now);

	if (stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { 0, "failed to process delayed messages" };
	}

	// Get count of affected rows
	std::string count_sql = "SELECT changes();";
	auto count_stmt_result = db_.prepare(count_sql);
	if (!count_stmt_result)
	{
		db_.rollback();
		return { 0, count_stmt_result.error() };
	}

	auto count_stmt = *count_stmt_result;
	int32_t count = 0;
	if (count_stmt->step() == SQLITE_ROW)
	{
		count = count_stmt->column_int(0);
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { 0, commit_result.error() };
	}

	return { count, std::nullopt };
}

auto SQLiteAdapter::get_expired_inflight_messages(void) -> std::tuple<std::vector<ExpiredLeaseInfo>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	std::vector<ExpiredLeaseInfo> expired_list;

	if (!db_.is_open())
	{
		return { expired_list, "database is not open" };
	}

	auto now = current_time_ms();

	std::string sql = std::format(
		"SELECT message_key, queue, attempt FROM {} WHERE state = 'inflight' AND lease_until <= ?;",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		return { expired_list, stmt_result.error() };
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
		expired_list.push_back(info);
	}
	if (step_result != SQLITE_DONE)
	{
		return { std::vector<ExpiredLeaseInfo>{}, step_error(step_result) };
	}

	return { expired_list, std::nullopt };
}

auto SQLiteAdapter::delay_message(const std::string& message_key, int64_t delay_ms) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	auto now = current_time_ms();
	auto available_at = now + delay_ms;

	std::string sql = std::format(
		"UPDATE {} SET state = 'delayed', lease_until = NULL, available_at = ? WHERE message_key = ?;",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		db_.rollback();
		return { false, stmt_result.error() };
	}

	auto stmt = *stmt_result;
	stmt->bind_int64(1, available_at);
	stmt->bind_text(2, message_key);

	if (stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "failed to delay message" };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::move_to_dlq(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	return move_message_to_dlq(message_key, reason);
}

auto SQLiteAdapter::move_to_file(const std::string& message_key, const std::string& reason) -> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	auto stmt_result = db_.prepare(std::format(
		"SELECT 1 FROM {} WHERE message_key = ? AND state = 'inflight' AND lease_until <= ?;",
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

	return move_message_to_file(message_key, reason);
}

auto SQLiteAdapter::move_message_to_file(const std::string& message_key, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto index_stmt_result = db_.prepare(std::format(
		"SELECT queue, priority, attempt, target_consumer_id FROM {} WHERE message_key = ?;",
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

	const auto queue = index_stmt->column_text(0);
	auto [message, read_error] = read_message(queue, message_key);
	if (!message.has_value())
	{
		db_.rollback();
		if (read_error->damaged)
		{
			return move_damaged_message(message_key, read_error->message);
		}
		return { false, read_error->message };
	}

	message->message_id = message_key.substr(message_key.rfind(':') + 1);
	message->queue = queue;
	message->priority = index_stmt->column_int(1);
	message->attempt = index_stmt->column_int(2);
	message->target_consumer_id = index_stmt->column_text(3);

	auto [saved, save_error] = save_failed_message(failed_root_, *message, reason);
	if (!saved)
	{
		db_.rollback();
		return { false, save_error };
	}

	for (const auto& sql : { std::format("DELETE FROM {} WHERE message_key = ?;", sqlite_config_.message_index_table),
			 std::format("DELETE FROM {} WHERE key = ?;", sqlite_config_.kv_table) })
	{
		auto stmt_result = db_.prepare(sql);
		if (!stmt_result)
		{
			db_.rollback();
			return { false, stmt_result.error() };
		}

		auto stmt = *stmt_result;
		stmt->bind_text(1, message_key);
		if (stmt->step() != SQLITE_DONE)
		{
			db_.rollback();
			return { false, "failed to delete the saved message" };
		}
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::move_damaged_message(const std::string& message_key, const std::string& cause)
	-> std::tuple<bool, std::optional<std::string>>
{
	const auto reason = std::format("damaged message: {}", cause);
	auto [moved, move_error] = move_message_to_dlq(message_key, reason);
	if (!moved)
	{
		return { false, move_error };
	}

	Logger::handle().write(LogTypes::Error, std::format("Moved message {} to the DLQ: {}", message_key, reason));
	return { true, std::nullopt };
}

auto SQLiteAdapter::move_message_to_dlq(const std::string& message_key, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	auto now = current_time_ms();

	// Update state to dlq with reason and timestamp in msg_index
	std::string idx_sql = std::format(
		"UPDATE {} SET state = 'dlq', lease_until = NULL, dlq_reason = ?, dlq_at = ? WHERE message_key = ?;",
		sqlite_config_.message_index_table
	);

	auto idx_stmt_result = db_.prepare(idx_sql);
	if (!idx_stmt_result)
	{
		db_.rollback();
		return { false, idx_stmt_result.error() };
	}

	auto idx_stmt = *idx_stmt_result;
	idx_stmt->bind_text(1, reason);
	idx_stmt->bind_int64(2, now);
	idx_stmt->bind_text(3, message_key);

	if (idx_stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "failed to move message to dlq" };
	}

	// Also update kv value with dlq reason for full message context
	std::string kv_select_sql = std::format(
		"SELECT value FROM {} WHERE key = ?;",
		sqlite_config_.kv_table
	);

	auto kv_select_stmt_result = db_.prepare(kv_select_sql);
	auto kv_select_stmt = kv_select_stmt_result.value_or(nullptr);
	if (kv_select_stmt)
	{
		kv_select_stmt->bind_text(1, message_key);

		if (kv_select_stmt->step() == SQLITE_ROW)
		{
			std::string value_json = kv_select_stmt->column_text(0);
			try
			{
				json envelope = json::parse(value_json);
				envelope["dlqReason"] = reason;
				envelope["dlqAt"] = now;

				std::string kv_update_sql = std::format(
					"UPDATE {} SET value = ?, updated_at = ? WHERE key = ?;",
					sqlite_config_.kv_table
				);

				auto kv_update_stmt_result = db_.prepare(kv_update_sql);
				auto kv_update_stmt = kv_update_stmt_result.value_or(nullptr);
				if (kv_update_stmt)
				{
					kv_update_stmt->bind_text(1, envelope.dump());
					kv_update_stmt->bind_int64(2, now);
					kv_update_stmt->bind_text(3, message_key);
					kv_update_stmt->step();
				}
			}
			catch (const json::exception&)
			{
				// Log but continue - index table already updated
			}
		}
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::apply_pragmas(void) -> std::tuple<bool, std::optional<std::string>>
{
	static const std::set<std::string> valid_journal_modes = {
		"DELETE", "WAL", "MEMORY", "TRUNCATE", "PERSIST", "OFF"
	};
	static const std::set<std::string> valid_synchronous_modes = {
		"OFF", "NORMAL", "FULL", "EXTRA"
	};

	auto foreign_result = db_.execute("PRAGMA foreign_keys = ON;");
	if (!foreign_result)
	{
		return { false, foreign_result.error() };
	}

	if (!sqlite_config_.journal_mode.empty())
	{
		if (valid_journal_modes.find(sqlite_config_.journal_mode) == valid_journal_modes.end())
		{
			return { false, std::format("invalid journal_mode: {}", sqlite_config_.journal_mode) };
		}

		std::string pragma = "PRAGMA journal_mode=" + sqlite_config_.journal_mode + ";";
		auto journal_result = db_.execute(pragma);
		if (!journal_result)
		{
			return { false, journal_result.error() };
		}
	}

	if (!sqlite_config_.synchronous.empty())
	{
		if (valid_synchronous_modes.find(sqlite_config_.synchronous) == valid_synchronous_modes.end())
		{
			return { false, std::format("invalid synchronous mode: {}", sqlite_config_.synchronous) };
		}

		std::string pragma = "PRAGMA synchronous=" + sqlite_config_.synchronous + ";";
		auto sync_result = db_.execute(pragma);
		if (!sync_result)
		{
			return { false, sync_result.error() };
		}
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::ensure_schema(void) -> std::tuple<bool, std::optional<std::string>>
{
	if (schema_path_.empty())
	{
		return { false, "schema path is empty" };
	}

	auto [sql_text, sql_message] = load_schema_sql();
	if (!sql_text.has_value())
	{
		return { false, sql_message };
	}

	auto apply_result = db_.execute(sql_text.value());
	if (!apply_result)
	{
		return { false, apply_result.error() };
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

auto SQLiteAdapter::load_schema_sql(void) -> std::tuple<std::optional<std::string>, std::optional<std::string>>
{
	File source;
	auto open_result = source.open(schema_path_, std::ios::in | std::ios::binary);
	if (!open_result)
	{
		return { std::nullopt, open_result.error() };
	}

	auto read_result = source.read_bytes();
	source.close();
	if (!read_result)
	{
		return { std::nullopt, read_result.error() };
	}

	std::string sql = Converter::to_string(read_result.value());
	if (sql.empty())
	{
		return { std::nullopt, "schema sql is empty" };
	}

	replace_all(sql, "{{kv_table}}", sqlite_config_.kv_table);
	replace_all(sql, "{{msg_index_table}}", sqlite_config_.message_index_table);

	return { sql, std::nullopt };
}

auto SQLiteAdapter::list_dlq_messages(const std::string& queue, int32_t limit)
	-> std::tuple<std::vector<DlqMessageInfo>, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	std::vector<DlqMessageInfo> dlq_list;

	if (!db_.is_open())
	{
		return { dlq_list, "database is not open" };
	}

	std::string sql = std::format(
		"SELECT message_key, queue, dlq_reason, dlq_at, attempt FROM {} "
		"WHERE queue = ? AND state = 'dlq' ORDER BY dlq_at DESC LIMIT ?;",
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

auto SQLiteAdapter::reprocess_dlq_message(const std::string& message_key, int32_t restart_ttl_sec)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { false, "database is not open" };
	}

	auto tx_result = db_.begin_transaction();
	if (!tx_result)
	{
		return { false, tx_result.error() };
	}

	auto now = current_time_ms();

	// Reset state to ready, clear DLQ fields, reset attempt
	std::string sql = std::format(
		"UPDATE {} SET state = 'ready', lease_until = NULL, available_at = ?, "
		"attempt = 0, dlq_reason = NULL, dlq_at = NULL, expired_at = CASE WHEN ? < 0 THEN expired_at ELSE ? END "
		"WHERE message_key = ? AND state = 'dlq';",
		sqlite_config_.message_index_table
	);

	auto stmt_result = db_.prepare(sql);
	if (!stmt_result)
	{
		db_.rollback();
		return { false, stmt_result.error() };
	}

	auto stmt = *stmt_result;
	stmt->bind_int64(1, now);
	stmt->bind_int64(2, restart_ttl_sec);
	stmt->bind_int64(3, restart_ttl_sec > 0 ? now + static_cast<int64_t>(restart_ttl_sec) * 1000 : 0);
	stmt->bind_text(4, message_key);

	if (stmt->step() != SQLITE_DONE)
	{
		db_.rollback();
		return { false, "failed to reprocess DLQ message" };
	}

	if (affected_rows(db_) <= 0)
	{
		db_.rollback();
		return { false, "DLQ message not found" };
	}

	// Also update kv to remove dlq fields
	std::string kv_select_sql = std::format(
		"SELECT value, (SELECT expired_at FROM {} WHERE message_key = key) FROM {} WHERE key = ?;",
		sqlite_config_.message_index_table, sqlite_config_.kv_table
	);

	auto kv_select_stmt_result = db_.prepare(kv_select_sql);
	if (!kv_select_stmt_result)
	{
		db_.rollback();
		return { false, kv_select_stmt_result.error() };
	}

	auto kv_select_stmt = *kv_select_stmt_result;
	kv_select_stmt->bind_text(1, message_key);

	int step_result = kv_select_stmt->step();
	if (step_result != SQLITE_ROW)
	{
		db_.rollback();
		return { false, step_result == SQLITE_DONE ? "message not found in kv table" : step_error(step_result) };
	}

	const auto expired_at = kv_select_stmt->column_int64(1);
	if (expired_at > 0 && expired_at <= now)
	{
		db_.rollback();
		return { false, "DLQ message has expired" };
	}

	std::string value_json = kv_select_stmt->column_text(0);
	try
	{
		// The next consume would only move a damaged message back to the DLQ.
		json envelope = json::parse(value_json);
		read_envelope(envelope, "");

		envelope.erase("dlqReason");
		envelope.erase("dlqAt");
		envelope["attempt"] = 0;

		std::string kv_update_sql = std::format(
			"UPDATE {} SET value = ?, updated_at = ? WHERE key = ?;",
			sqlite_config_.kv_table
		);

		auto kv_update_stmt_result = db_.prepare(kv_update_sql);
		if (!kv_update_stmt_result)
		{
			db_.rollback();
			return { false, kv_update_stmt_result.error() };
		}

		auto kv_update_stmt = *kv_update_stmt_result;
		kv_update_stmt->bind_text(1, envelope.dump());
		kv_update_stmt->bind_int64(2, now);
		kv_update_stmt->bind_text(3, message_key);
		if (kv_update_stmt->step() != SQLITE_DONE)
		{
			db_.rollback();
			return { false, "failed to update message for reprocess" };
		}
	}
	catch (const json::exception& e)
	{
		db_.rollback();
		return { false, parse_error("message", e) };
	}

	auto commit_result = db_.commit();
	if (!commit_result)
	{
		db_.rollback();
		return { false, commit_result.error() };
	}

	return { true, std::nullopt };
}

auto SQLiteAdapter::purge_expired_messages(void) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { 0, "database is not open" };
	}

	auto now = current_time_ms();

	// Get expired message keys for kv table cleanup
	std::string select_sql = std::format(
		"SELECT message_key FROM {} WHERE expired_at > 0 AND expired_at <= ? AND state IN ('ready', 'delayed');",
		sqlite_config_.message_index_table
	);

	auto select_stmt_result = db_.prepare(select_sql);
	if (!select_stmt_result)
	{
		return { 0, select_stmt_result.error() };
	}

	auto select_stmt = *select_stmt_result;
	select_stmt->bind_int64(1, now);

	std::vector<std::string> expired_keys;
	int step_result = SQLITE_OK;
	while ((step_result = select_stmt->step()) == SQLITE_ROW)
	{
		expired_keys.push_back(select_stmt->column_text(0));
	}
	if (step_result != SQLITE_DONE)
	{
		return { 0, step_error(step_result) };
	}

	return purge_message_rows(db_, sqlite_config_, expired_keys);
}

auto SQLiteAdapter::purge_dlq_messages(const std::string& queue, int64_t older_than_ms) -> std::tuple<int32_t, std::optional<std::string>>
{
	std::lock_guard<std::mutex> lock(db_mutex_);

	if (!db_.is_open())
	{
		return { 0, "database is not open" };
	}

	// DLQ entries with a recorded dlq_at at or before the cutoff are past retention. (D-07)
	std::string select_sql = std::format(
		"SELECT message_key FROM {} WHERE queue = ? AND state = 'dlq' AND dlq_at > 0 AND dlq_at <= ?;",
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

	std::vector<std::string> keys;
	int step_result = SQLITE_OK;
	while ((step_result = select_stmt->step()) == SQLITE_ROW)
	{
		keys.push_back(select_stmt->column_text(0));
	}
	if (step_result != SQLITE_DONE)
	{
		return { 0, step_error(step_result) };
	}

	return purge_message_rows(db_, sqlite_config_, keys);
}
