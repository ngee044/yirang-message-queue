#include "MessagePurge.h"

#include <sqlite3.h>

#include <algorithm>
#include <format>
#include <span>

namespace
{
	// Messages whose rows are deleted in one transaction. A nearly full disk is more likely to have room for a small one.
	constexpr size_t purge_batch_size = 100;

	// Returns the primary SQLite error code along with the error.
	auto delete_message_rows(DataBase::SQLite& db, const SQLiteConfig& config, std::span<const std::string> message_keys)
		-> std::tuple<int, std::optional<std::string>>
	{
		auto tx_result = db.begin_transaction();
		if (!tx_result)
		{
			return { sqlite3_errcode(db.handle()), tx_result.error() };
		}

		// The rollback replaces the error code of the connection.
		const auto fail = [&db](const std::string& error) -> std::tuple<int, std::optional<std::string>>
		{
			const auto error_code = sqlite3_errcode(db.handle());
			db.rollback();
			return { error_code, error };
		};

		auto idx_stmt_result = db.prepare(std::format("DELETE FROM {} WHERE message_key = ?", config.message_index_table));
		if (!idx_stmt_result)
		{
			return fail(idx_stmt_result.error());
		}
		auto idx_stmt = *idx_stmt_result;

		auto kv_stmt_result = db.prepare(std::format("DELETE FROM {} WHERE key = ?", config.kv_table));
		if (!kv_stmt_result)
		{
			return fail(kv_stmt_result.error());
		}
		auto kv_stmt = *kv_stmt_result;

		for (const auto& message_key : message_keys)
		{
			idx_stmt->reset();
			idx_stmt->bind_text(1, message_key);
			if (idx_stmt->step() != SQLITE_DONE)
			{
				return fail(std::format("delete index failed: {}", sqlite3_errmsg(db.handle())));
			}
		}

		for (const auto& message_key : message_keys)
		{
			kv_stmt->reset();
			kv_stmt->bind_text(1, message_key);

			// A row that cannot be deleted is skipped, unless SQLite has ended the transaction, for example on a full disk.
			// Each further delete would then commit on its own.
			if (kv_stmt->step() != SQLITE_DONE && sqlite3_get_autocommit(db.handle()) != 0)
			{
				return fail(std::format("delete kv failed: {}", sqlite3_errmsg(db.handle())));
			}
		}

		// SQLite refuses this once a delete has met a damaged page, but not when an index only lacked an entry or when only the
		// last overflow page of a long value is damaged. The row of such a value then stays without its index row.
		auto commit_result = db.commit();
		if (!commit_result)
		{
			return fail(commit_result.error());
		}

		return { SQLITE_OK, std::nullopt };
	}
}

auto purge_message_rows(DataBase::SQLite& db, const SQLiteConfig& config, const std::vector<std::string>& message_keys)
	-> std::tuple<int32_t, std::optional<std::string>>
{
	int32_t purged = 0;
	std::optional<std::string> first_error;
	auto batch_size = purge_batch_size;
	for (size_t begin = 0; begin < message_keys.size();)
	{
		const auto batch = std::span(message_keys).subspan(begin, std::min(batch_size, message_keys.size() - begin));
		auto [error_code, delete_error] = delete_message_rows(db, config, batch);
		if (!delete_error.has_value())
		{
			purged += static_cast<int32_t>(batch.size());
		}
		else
		{
			if (!first_error.has_value())
			{
				first_error = delete_error;
			}

			// Any other failure would only repeat, and on a locked database each attempt waits for the busy timeout.
			if (error_code != SQLITE_CORRUPT)
			{
				break;
			}

			// A damaged row fails its whole transaction, so this batch is deleted row by row.
			if (batch.size() > 1)
			{
				batch_size = 1;
				continue;
			}
		}

		begin += batch.size();
		if (begin % purge_batch_size == 0)
		{
			batch_size = purge_batch_size;
		}
	}

	if (first_error.has_value())
	{
		// Written back, the write-ahead log can be reused by later transactions instead of growing on a full disk.
		db.execute("PRAGMA wal_checkpoint;");
	}

	return { purged, first_error };
}
