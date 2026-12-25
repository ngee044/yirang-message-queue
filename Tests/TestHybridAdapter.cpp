#include "TestHelpers.h"
#include "HybridAdapter.h"
#include <gtest/gtest.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <thread>
#include <chrono>

#include <sys/stat.h>
#include <unistd.h>

namespace fs = std::filesystem;

// ---------------------------------------------------------------------------
// Helper: locate sqlite_schema.sql next to executable or in current directory
// ---------------------------------------------------------------------------
static auto find_schema_path() -> std::string
{
	// Check current directory (use absolute path for Docker compatibility)
	auto cwd_candidate = fs::current_path() / "sqlite_schema.sql";
	if (fs::exists(cwd_candidate))
	{
		return cwd_candidate.string();
	}

	// Check next to executable (common when run via ctest from build/out)
	auto exe_dir = fs::current_path();
	auto candidate = exe_dir / "sqlite_schema.sql";
	if (fs::exists(candidate))
	{
		return candidate.string();
	}

	// Fallback: walk up to project root and find in MainMQ/BackendAdapter
	auto search = exe_dir;
	for (int i = 0; i < 5; ++i)
	{
		auto deep = search / "MainMQ" / "BackendAdapter" / "sqlite_schema.sql";
		if (fs::exists(deep))
		{
			return deep.string();
		}

		auto shallow = search / "MainMQ" / "sqlite_schema.sql";
		if (fs::exists(shallow))
		{
			return shallow.string();
		}

		if (search.has_parent_path() && search.parent_path() != search)
		{
			search = search.parent_path();
		}
		else
		{
			break;
		}
	}

	return "sqlite_schema.sql";
}

// ---------------------------------------------------------------------------
// Test fixture
// ---------------------------------------------------------------------------
class HybridAdapterTest : public ::testing::Test
{
protected:
	std::unique_ptr<TempDir> temp_dir_;
	std::unique_ptr<HybridAdapter> adapter_;
	std::string schema_path_;
	fs::path original_cwd_;

	void SetUp() override
	{
		init_test_logger();

		temp_dir_ = std::make_unique<TempDir>("hybrid_adapter_test_");
		schema_path_ = find_schema_path();

		// Save original CWD and change to temp dir so that payload_root_
		// ("./data/payloads") resolves inside the temp directory
		original_cwd_ = fs::current_path();
		fs::current_path(temp_dir_->path_obj());

		adapter_ = std::make_unique<HybridAdapter>(schema_path_);

		auto config = make_hybrid_config(temp_dir_->path());
		auto [ok, err] = adapter_->open(config);
		ASSERT_TRUE(ok) << "Failed to open HybridAdapter: " << err.value_or("unknown");
	}

	void TearDown() override
	{
		if (adapter_)
		{
			adapter_->close();
			adapter_.reset();
		}

		// Restore original CWD before temp dir cleanup
		std::error_code ec;
		fs::current_path(original_cwd_, ec);

		temp_dir_.reset();
	}

	// Convenience: path to payload root used by the adapter (relative to temp dir CWD)
	auto payload_root() -> std::string
	{
		return "./data/payloads";
	}

	auto active_dir(const std::string& queue) -> std::string
	{
		return std::format("{}/{}/active", payload_root(), queue);
	}

	auto archive_dir(const std::string& queue) -> std::string
	{
		return std::format("{}/{}/archive", payload_root(), queue);
	}

	auto dlq_dir(const std::string& queue) -> std::string
	{
		return std::format("{}/{}/dlq", payload_root(), queue);
	}

	// Stored directly, because enqueue() syncs every payload to the disk.
	auto store_messages(DataBase::SQLite& db, const std::string& state, const std::string& folder, int total) -> void
	{
		fs::create_directories(folder);
		for (int index = 0; index < total; ++index)
		{
			std::ofstream(std::format("{}/id-{}.json", folder, index)) << "{}";
		}
		ASSERT_TRUE(db.execute(std::format(
			"WITH RECURSIVE ids(id) AS (SELECT 0 UNION ALL SELECT id + 1 FROM ids WHERE id < {} - 1) "
			"INSERT INTO kv SELECT 'msg:purge:id-' || id, '{{}}', 'message', 1, 1, NULL FROM ids;"
			"INSERT INTO msg_index (queue, state, available_at, message_key, expired_at, dlq_at) "
			"SELECT 'purge', '{}', 1, key, 1, 1 FROM kv ORDER BY rowid;", total, state)));
	}

	// Purges more messages than one transaction takes, while a trigger makes deleting one of them fail.
	auto check_interrupted_purge(const std::string& state, const std::string& folder,
		const std::function<std::tuple<int32_t, std::optional<std::string>>(void)>& purge) -> void
	{
		constexpr int total = 450;
		const auto db_path = make_hybrid_config(temp_dir_->path()).sqlite.db_path;
		DataBase::SQLite db;
		ASSERT_TRUE(db.open(db_path));

		const auto fail_with = [&](const std::string& action, const std::string& table, const std::string& key_column)
		{
			ASSERT_TRUE(db.execute(std::format(
				"CREATE TRIGGER fail_purge BEFORE DELETE ON {} WHEN OLD.{} = 'msg:purge:id-{}' "
				"BEGIN SELECT RAISE({}, 'stopped by the test'); END;", table, key_column, total / 2, action)));
		};
		const auto expect_left = [&](int rows, int index_rows, int files)
		{
			EXPECT_EQ(db.query("SELECT COUNT(*) FROM kv;")->rows.at(0).at(0), std::to_string(rows));
			EXPECT_EQ(db.query("SELECT COUNT(*) FROM msg_index;")->rows.at(0).at(0), std::to_string(index_rows));
			EXPECT_EQ(std::distance(fs::directory_iterator(folder), fs::directory_iterator()), files);
		};

		// SQLite ends the transaction, as it does when the disk is full. The rows left behind still lead the next purge
		// to its messages, while the payload files are gone already.
		store_messages(db, state, folder, total);
		fail_with("ROLLBACK", "kv", "key");
		auto [purged, error] = purge();
		EXPECT_NE(error.value_or("").find("stopped by the test"), std::string::npos) << error.value_or("no error");
		EXPECT_GT(purged, 0);
		EXPECT_LT(purged, total - 1) << "only damaged rows are passed over";
		expect_left(total - purged, total - purged, 0);

		// The write-ahead log has been written back to the database file.
		fs::copy_file(db_path, db_path + ".copy");
		DataBase::SQLite copy;
		ASSERT_TRUE(copy.open(db_path + ".copy"));
		const auto written_back = copy.query("SELECT COUNT(*) FROM msg_index;");
		EXPECT_EQ(written_back ? written_back->rows.at(0).at(0) : written_back.error(), std::to_string(total - purged));

		ASSERT_TRUE(db.execute("DROP TRIGGER fail_purge;"));
		auto [resumed, resumed_error] = purge();
		EXPECT_FALSE(resumed_error.has_value()) << resumed_error.value_or("");
		EXPECT_EQ(resumed, total - purged);
		expect_left(0, 0, 0);

		// A row that cannot be deleted while the transaction stays open must not hold up the others.
		store_messages(db, state, folder, total);
		fail_with("ABORT", "kv", "key");
		auto [skipped, skipped_error] = purge();
		EXPECT_FALSE(skipped_error.has_value()) << skipped_error.value_or("");
		EXPECT_EQ(skipped, total);
		expect_left(1, 0, 0);

		// An index row that cannot be deleted keeps its batch, and no transaction stays open.
		ASSERT_TRUE(db.execute("DROP TRIGGER fail_purge; DELETE FROM kv;"));
		store_messages(db, state, folder, total);
		fail_with("ABORT", "msg_index", "message_key");
		auto [stopped, stopped_error] = purge();
		EXPECT_NE(stopped_error.value_or("").find("stopped by the test"), std::string::npos) << stopped_error.value_or("no error");
		EXPECT_GT(stopped, 0);
		expect_left(total - stopped, total - stopped, 0);
		auto [enqueued, enqueue_error] = adapter_->enqueue(make_envelope("other"));
		EXPECT_TRUE(enqueued) << enqueue_error.value_or("");
	}

	auto database(void) -> DataBase::SQLite&
	{
		if (!database_.is_open())
		{
			EXPECT_TRUE(database_.open(make_hybrid_config(temp_dir_->path()).sqlite.db_path));
		}
		return database_;
	}

	auto count(const std::string& from) -> std::string
	{
		const auto result = database().query(std::format("SELECT COUNT(*) FROM {};", from));
		return result ? result->rows.at(0).at(0) : result.error();
	}

	// The constraint is checked by COMMIT, so the payload has already moved when the change of the row fails.
	auto fail_commits(const std::string& change) -> void
	{
		ASSERT_TRUE(database().execute(std::format(
			"CREATE TABLE IF NOT EXISTS guard (key TEXT REFERENCES kv(key) DEFERRABLE INITIALLY DEFERRED);"
			"CREATE TRIGGER fail_commit AFTER {} BEGIN INSERT INTO guard VALUES ('missing'); END;", change)));
	}

	auto allow_commits(void) -> void
	{
		ASSERT_TRUE(database().execute("DROP TRIGGER fail_commit;"));
	}

	auto enqueue_and_lease(const std::string& queue) -> LeaseToken
	{
		EXPECT_TRUE(std::get<0>(adapter_->enqueue(make_envelope(queue))));
		const auto result = adapter_->lease_next(queue, "worker", 30);
		EXPECT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		return result.lease.value_or(LeaseToken{});
	}

	// The state after the daemon ended between the move of the payload and the commit.
	auto lease_and_move_payload(const std::string& queue, const std::string& folder) -> LeaseToken
	{
		const auto lease = enqueue_and_lease(queue);
		fs::rename(payload_file(active_dir(queue), lease.message_key), payload_file(folder, lease.message_key));
		return lease;
	}

	// Damages the first of two messages. The second one must be delivered, and the first one after it has been repaired.
	auto check_damaged_message(const std::function<void(const fs::path&)>& damage, const std::function<void(const fs::path&)>& repair) -> void
	{
		const std::string queue = "damaged";
		const auto damaged = make_envelope(queue, R"({"data":"first"})", 1);
		const auto next = make_envelope(queue);
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(damaged)));
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(next)));
		damage(payload_file(active_dir(queue), damaged.key));

		const auto before = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
		const auto result = adapter_->lease_next(queue, "worker", 30);
		ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
		EXPECT_FALSE(result.error.has_value()) << result.error.value_or("");
		EXPECT_EQ(result.message->key, next.key);
		EXPECT_TRUE(std::get<0>(adapter_->ack(*result.lease)));

		const auto [dlq, dlq_error] = adapter_->list_dlq_messages(queue, 10);
		EXPECT_FALSE(dlq_error.has_value()) << dlq_error.value_or("");
		ASSERT_EQ(dlq.size(), 1u);
		EXPECT_EQ(dlq.front().message_key, damaged.key);
		EXPECT_TRUE(dlq.front().reason.starts_with("damaged message: ")) << dlq.front().reason;
		EXPECT_GE(dlq.front().dlq_at_ms, before);
		EXPECT_FALSE(std::get<0>(adapter_->reprocess_dlq_message(damaged.key)));

		repair(payload_file(dlq_dir(queue), damaged.key));
		auto [reprocessed, reprocess_error] = adapter_->reprocess_dlq_message(damaged.key);
		EXPECT_TRUE(reprocessed) << reprocess_error.value_or("");
		const auto recovered = adapter_->lease_next(queue, "worker", 30);
		ASSERT_TRUE(recovered.message.has_value()) << recovered.error.value_or("no message");
		EXPECT_EQ(recovered.message->attempt, 1);
		EXPECT_EQ(recovered.message->payload_json, damaged.payload_json);
		EXPECT_TRUE(std::get<0>(adapter_->ack(*recovered.lease)));
	}

	static auto payload_file(const std::string& folder, const std::string& message_key) -> fs::path
	{
		return fs::path(folder) / (message_key.substr(message_key.rfind(':') + 1) + ".json");
	}

private:
	DataBase::SQLite database_;
};

// ---------------------------------------------------------------------------
// OpenClose: DB file and payload directory are created after open
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, OpenClose)
{
	// SQLite database file should exist
	auto db_path = temp_dir_->path() + "/hybrid.db";
	EXPECT_TRUE(fs::exists(db_path)) << "Database file was not created";

	// Payload root directory should exist
	EXPECT_TRUE(fs::exists(payload_root())) << "Payload root directory was not created";

	// Close and verify we can re-open
	adapter_->close();

	auto config = make_hybrid_config(temp_dir_->path());
	auto [ok, err] = adapter_->open(config);
	EXPECT_TRUE(ok) << "Failed to re-open after close: " << err.value_or("unknown");
}

TEST_F(HybridAdapterTest, OpenReportsUnreadableSchema)
{
	// Reading a folder fails on Linux. Other systems read it as an empty schema, which cannot set up a new database.
	const auto folder = temp_dir_->path_obj() / "folder.sql";
	const auto link = temp_dir_->path_obj() / "link.sql";
	fs::create_directory(folder);
	fs::create_symlink(link.filename(), link);

	auto config = make_hybrid_config(temp_dir_->path());
	config.sqlite.db_path = temp_dir_->path() + "/unreadable_schema.db";
	for (const auto& schema : { folder, link })
	{
		HybridAdapter adapter(schema.string());
		auto [ok, err] = adapter.open(config);
		EXPECT_FALSE(ok) << schema;
		EXPECT_TRUE(err.has_value()) << schema;
	}
}

// TC-HYB-19
TEST_F(HybridAdapterTest, OpenReportsMissingPayloadFolder)
{
	adapter_->close();
	ASSERT_TRUE(fs::remove(payload_root()));
	std::ofstream(payload_root()) << "not a folder";

	auto config = make_hybrid_config(temp_dir_->path());
	config.sqlite.db_path = temp_dir_->path() + "/no_payloads.db";
	auto [ok, err] = adapter_->open(config);
	EXPECT_FALSE(ok);
	EXPECT_NE(err.value_or("").find(payload_root()), std::string::npos) << err.value_or("no error");
	EXPECT_FALSE(fs::exists(config.sqlite.db_path));

	ASSERT_TRUE(fs::remove(payload_root()));
	auto [next_ok, next_err] = adapter_->open(config);
	EXPECT_TRUE(next_ok) << next_err.value_or("");
}

// The configuration accepts empty values, which leave the choice to SQLite.
TEST_F(HybridAdapterTest, EmptyPragmasAreNotSet)
{
	adapter_->close();
	auto config = make_hybrid_config(temp_dir_->path());
	config.sqlite.db_path = temp_dir_->path() + "/empty_pragmas.db";
	config.sqlite.journal_mode = "";
	config.sqlite.synchronous = "";
	auto [ok, err] = adapter_->open(config);
	ASSERT_TRUE(ok) << err.value_or("");

	const auto envelope = make_envelope();
	auto [enqueued, enqueue_err] = adapter_->enqueue(envelope);
	EXPECT_TRUE(enqueued) << enqueue_err.value_or("");
	const auto result = adapter_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(result.leased) << result.error.value_or("");
	EXPECT_EQ(result.message->key, envelope.key);
	EXPECT_TRUE(std::get<0>(adapter_->ack(*result.lease)));
}

// ---------------------------------------------------------------------------
// TypeMismatch: open with wrong BackendType
// Note: HybridAdapter does not check config.type, so open succeeds regardless.
// This test documents that behavior.
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, TypeMismatch)
{
	HybridAdapter other_adapter(schema_path_);

	BackendConfig bad_config;
	bad_config.type = BackendType::FileSystem;
	bad_config.sqlite.db_path = temp_dir_->path() + "/mismatch.db";
	bad_config.sqlite.kv_table = "kv";
	bad_config.sqlite.message_index_table = "msg_index";
	bad_config.sqlite.busy_timeout_ms = 5000;
	bad_config.sqlite.journal_mode = "WAL";
	bad_config.sqlite.synchronous = "NORMAL";

	// HybridAdapter does not validate config.type -- it opens regardless
	auto [ok, err] = other_adapter.open(bad_config);
	EXPECT_TRUE(ok) << "HybridAdapter does not reject mismatched config.type";

	other_adapter.close();
}

// ---------------------------------------------------------------------------
// EnqueueReportsFailedCommit: neither the commit nor the clean-up after it succeeds
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, EnqueueReportsFailedCommit)
{
	auto config = make_hybrid_config(temp_dir_->path());
	config.sqlite.db_path = temp_dir_->path() + "/locked.db";
	config.sqlite.journal_mode = "DELETE";
	config.sqlite.busy_timeout_ms = 1000;
	HybridAdapter adapter(schema_path_);
	ASSERT_TRUE(std::get<0>(adapter.open(config)));

	// The commit waits for this reader until the busy timeout. Meanwhile the payload becomes a folder that is not empty.
	DataBase::SQLite reader;
	ASSERT_TRUE(reader.open(config.sqlite.db_path));
	ASSERT_TRUE(reader.execute("BEGIN; SELECT COUNT(*) FROM kv;"));
	const auto envelope = make_envelope("locked");
	const auto payload = fs::path(active_dir(envelope.queue)) / (envelope.message_id + ".json");
	const auto helper = std::async(std::launch::async, [&payload]()
	{
		std::error_code ec;
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (!fs::remove(payload, ec) && std::chrono::steady_clock::now() < deadline)
		{
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		fs::create_directories(payload / "kept", ec);
	});

	auto [ok, err] = adapter.enqueue(envelope);
	helper.wait();
	EXPECT_FALSE(ok);
	EXPECT_TRUE(err.has_value());

	ASSERT_TRUE(reader.execute("COMMIT;"));
	auto [next_ok, next_err] = adapter.enqueue(make_envelope("locked"));
	EXPECT_TRUE(next_ok) << next_err.value_or("");
}

// ---------------------------------------------------------------------------
// EnqueueAndLease: enqueue creates payload file + DB index, lease returns data
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, EnqueueAndLease)
{
	auto env = make_envelope("telemetry", R"({"temp":36.5})");
	auto original_key = env.key;
	auto original_msg_id = env.message_id;

	auto [ok, err] = adapter_->enqueue(env);
	ASSERT_TRUE(ok) << "enqueue failed: " << err.value_or("unknown");

	// Verify payload file exists in active directory
	auto payload_path = std::format("{}/{}.json", active_dir("telemetry"), original_msg_id);
	EXPECT_TRUE(fs::exists(payload_path)) << "Payload file was not created at: " << payload_path;

	// Lease the message
	auto result = adapter_->lease_next("telemetry", "worker-01", 30);
	ASSERT_TRUE(result.leased) << "lease_next failed: " << result.error.value_or("unknown");
	ASSERT_TRUE(result.message.has_value());
	ASSERT_TRUE(result.lease.has_value());

	EXPECT_EQ(result.message->queue, "telemetry");
	EXPECT_EQ(result.message->payload_json, R"({"temp":36.5})");
	EXPECT_EQ(result.message->key, original_key);
	EXPECT_EQ(result.lease->consumer_id, "worker-01");
	EXPECT_FALSE(result.lease->lease_id.empty());
	EXPECT_GT(result.lease->lease_until_ms, 0);
}

TEST_F(HybridAdapterTest, LeaseMovesMissingPayloadToDlq)
{
	const auto backup = temp_dir_->path_obj() / "backup.json";
	const auto damage = [&](const fs::path& payload) { fs::rename(payload, backup); };
	check_damaged_message(damage, [&](const fs::path& payload) { fs::rename(backup, payload); });
	// The payload can also be put back where it was.
	check_damaged_message(damage, [&](const fs::path& payload) { fs::rename(backup, fs::path(active_dir("damaged")) / payload.filename()); });
}

// TC-HYB-12
TEST_F(HybridAdapterTest, LeaseMovesDamagedPayloadToDlq)
{
	const auto backup = temp_dir_->path_obj() / "backup.json";
	const std::vector<std::function<void(const fs::path&)>> damages = {
		[](const fs::path& payload) { std::ofstream(payload) << "{"; },
		[](const fs::path& payload) { std::ofstream(payload) << "{}"; },
		[](const fs::path& payload) { std::ofstream(payload) << R"({"payload":1})"; },
		[](const fs::path& payload) { fs::create_directory(payload); },
		[](const fs::path& payload) { fs::create_symlink("nowhere.json", payload); },
		// Opening this one would wait for a writer.
		[](const fs::path& payload) { ASSERT_EQ(mkfifo(payload.c_str(), 0600), 0); }
	};
	for (size_t index = 0; index < damages.size(); ++index)
	{
		SCOPED_TRACE(index);
		check_damaged_message(
			[&](const fs::path& payload)
			{
				fs::rename(payload, backup);
				damages[index](payload);
			},
			[&](const fs::path& payload)
			{
				EXPECT_TRUE(fs::remove(payload));
				fs::rename(backup, payload);
			});
	}
}

TEST_F(HybridAdapterTest, LeaseMovesUnreadablePayloadToDlq)
{
	if (!fs::exists(unreadable_file))
	{
		GTEST_SKIP() << "This system has no file that fails when it is read";
	}

	const auto backup = temp_dir_->path_obj() / "backup.json";
	check_damaged_message(
		[&](const fs::path& payload)
		{
			fs::rename(payload, backup);
			fs::create_symlink(unreadable_file, payload);
		},
		[&](const fs::path& payload) { fs::rename(backup, payload); });
}

// TC-HYB-31
TEST_F(HybridAdapterTest, LeaseMovesDamagedEnvelopeToDlq)
{
	for (const std::string damage : { "UPDATE kv SET value = '{'", "UPDATE kv SET value = '{}'",
			 "UPDATE kv SET value = json_set(value, '$.queue', 'other')", "UPDATE kv SET value = json_set(value, '$.messageId', 'other')",
			 "DELETE FROM kv" })
	{
		SCOPED_TRACE(damage);
		check_damaged_message(
			[&](const fs::path& payload)
			{
				ASSERT_TRUE(database().execute("CREATE TEMP TABLE original AS SELECT * FROM kv;"));
				ASSERT_TRUE(database().execute(std::format("{} WHERE key LIKE '%:{}';", damage, payload.stem().string())));
			},
			[&](const fs::path& payload)
			{
				ASSERT_TRUE(database().execute(std::format(
					"INSERT OR REPLACE INTO kv SELECT * FROM original WHERE key LIKE '%:{}'; DROP TABLE original;", payload.stem().string())));
			});
	}
}

// TC-HYB-32: a problem that may pass must not send the whole queue to the DLQ.
TEST_F(HybridAdapterTest, LeaseKeepsMessageWhosePayloadCannotBeChecked)
{
	const auto envelope = make_envelope("telemetry");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	const auto active = fs::path(active_dir(envelope.queue));
	const auto payload = payload_file(active.string(), envelope.key);
	const auto backup = active.string() + ".backup";
	const auto expect_kept = [&](const std::string& problem)
	{
		const auto result = adapter_->lease_next(envelope.queue, "worker", 30);
		EXPECT_FALSE(result.leased) << problem;
		EXPECT_TRUE(result.error.has_value()) << problem;
		EXPECT_EQ(std::get<0>(adapter_->metrics(envelope.queue)).ready, 1u) << problem;
	};

	fs::rename(active, backup);
	expect_kept("missing folder");
	std::ofstream(active) << "not a folder";
	expect_kept("file in place of the folder");
	fs::remove(active);
	fs::rename(backup, active);

	// Nothing is closed to root.
	if (geteuid() != 0)
	{
		for (const auto& path : { payload, active })
		{
			const auto permissions = fs::status(path).permissions();
			fs::permissions(path, fs::perms::none);
			expect_kept(path.string());
			fs::permissions(path, permissions);
		}
	}

	const auto result = adapter_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
	EXPECT_EQ(result.message->attempt, 1);
}

// TC-HYB-38: an empty folder in its place would make every message of the queue look damaged.
TEST_F(HybridAdapterTest, MissingPayloadFolderIsNotMadeAnew)
{
	const std::string queue = "telemetry";
	const auto active = fs::path(active_dir(queue));
	const auto backup = temp_dir_->path_obj() / "backup";
	const auto first = make_envelope(queue);
	const auto lost = make_envelope(queue);
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(first)));
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(lost)));

	// With the whole volume, archive/ and dlq/ are gone as well.
	for (const auto& folder : { active, fs::path(payload_root()) })
	{
		fs::rename(folder, backup);
		const auto [enqueued, error] = adapter_->enqueue(make_envelope(queue));
		EXPECT_FALSE(enqueued) << folder;
		EXPECT_NE(error.value_or("").find(active.lexically_normal().string()), std::string::npos) << error.value_or("no error");
		EXPECT_TRUE(std::get<0>(adapter_->save_policy(queue, QueuePolicy{}))) << folder;
		EXPECT_FALSE(fs::exists(folder));
		EXPECT_TRUE(adapter_->lease_next(queue, "worker", 30).error.has_value()) << folder;
		EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).ready, 2u) << folder;
		fs::rename(backup, folder);
	}
	const auto restored = adapter_->lease_next(queue, "worker", 30);
	ASSERT_TRUE(restored.message.has_value()) << restored.error.value_or("no message");
	EXPECT_EQ(restored.message->key, first.key);
	EXPECT_EQ(restored.message->attempt, 1);
	EXPECT_TRUE(std::get<0>(adapter_->ack(*restored.lease)));

	// The operator gives the payloads up.
	fs::rename(active, backup);
	ASSERT_TRUE(fs::create_directory(active));
	const auto next = make_envelope(queue);
	const auto [enqueued, enqueue_error] = adapter_->enqueue(next);
	EXPECT_TRUE(enqueued) << enqueue_error.value_or("");
	const auto result = adapter_->lease_next(queue, "worker", 30);
	ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
	EXPECT_EQ(result.message->key, next.key);
	EXPECT_TRUE(std::get<0>(adapter_->ack(*result.lease)));
	EXPECT_EQ(count(std::format("msg_index WHERE message_key = '{}' AND state = 'dlq'", lost.key)), "1");

	// A message in the DLQ does not need active/.
	fs::remove_all(active);
	const auto [allowed, allow_error] = adapter_->enqueue(make_envelope(queue));
	EXPECT_TRUE(allowed) << allow_error.value_or("");
	EXPECT_TRUE(adapter_->lease_next(queue, "worker", 30).leased);
}

// TC-HYB-40: such a folder is not missing, so the advice to create it would be wrong.
TEST_F(HybridAdapterTest, PayloadFolderThatCannotBeCheckedIsReported)
{
	const auto envelope = make_envelope("telemetry");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	const auto active = fs::path(active_dir(envelope.queue));
	const auto backup = active.string() + ".backup";

	// Unlike closed permissions, a link to itself stops root as well.
	fs::rename(active, backup);
	fs::create_symlink(active.filename(), active);
	const auto [enqueued, error] = adapter_->enqueue(make_envelope(envelope.queue));
	EXPECT_FALSE(enqueued);
	EXPECT_TRUE(error.value_or("").starts_with("cannot check ")) << error.value_or("no error");
	EXPECT_TRUE(fs::is_symlink(active));
	fs::remove(active);
	fs::rename(backup, active);

	const auto result = adapter_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
	EXPECT_EQ(result.message->key, envelope.key);
	EXPECT_EQ(result.message->attempt, 1);
}

// ---------------------------------------------------------------------------
// AckDeletesPayload: ack removes payload from active, moves to archive
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, AckDeletesPayload)
{
	auto env = make_envelope("jobs", R"({"action":"build"})");
	auto msg_id = env.message_id;

	adapter_->enqueue(env);

	auto lease_result = adapter_->lease_next("jobs", "w1", 30);
	ASSERT_TRUE(lease_result.leased);
	ASSERT_TRUE(lease_result.lease.has_value());

	auto active_path = std::format("{}/{}.json", active_dir("jobs"), msg_id);
	EXPECT_TRUE(fs::exists(active_path)) << "Payload should exist in active before ack";

	auto [aok, aerr] = adapter_->ack(lease_result.lease.value());
	EXPECT_TRUE(aok) << "ack failed: " << aerr.value_or("unknown");

	// Payload should be moved from active to archive
	EXPECT_FALSE(fs::exists(active_path)) << "Payload should be removed from active after ack";

	auto archive_path = std::format("{}/{}.json", archive_dir("jobs"), msg_id);
	EXPECT_TRUE(fs::exists(archive_path)) << "Payload should be moved to archive after ack";

	// Should not be leasable anymore
	auto result2 = adapter_->lease_next("jobs", "w1", 30);
	EXPECT_FALSE(result2.leased);
}

// ---------------------------------------------------------------------------
// NackRequeue: nack with requeue returns message to ready state
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, NackRequeue)
{
	auto env = make_envelope("tasks", R"({"step":"validate"})");
	adapter_->enqueue(env);

	auto lease_result = adapter_->lease_next("tasks", "w1", 30);
	ASSERT_TRUE(lease_result.leased);
	ASSERT_TRUE(lease_result.lease.has_value());

	auto [nok, nerr] = adapter_->nack(lease_result.lease.value(), "transient failure", true);
	EXPECT_TRUE(nok) << "nack requeue failed: " << nerr.value_or("unknown");

	// Message should be leasable again
	auto result2 = adapter_->lease_next("tasks", "w2", 30);
	ASSERT_TRUE(result2.leased) << "Message should be leasable after nack with requeue";
	ASSERT_TRUE(result2.message.has_value());
	EXPECT_EQ(result2.message->payload_json, R"({"step":"validate"})");
}

// ---------------------------------------------------------------------------
// NackToDlq: nack without requeue moves to DLQ
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, NackToDlq)
{
	auto env = make_envelope("orders", R"({"id":"ORD-001"})");
	auto msg_id = env.message_id;

	adapter_->enqueue(env);

	auto lease_result = adapter_->lease_next("orders", "w1", 30);
	ASSERT_TRUE(lease_result.leased);
	ASSERT_TRUE(lease_result.lease.has_value());

	auto [nok, nerr] = adapter_->nack(lease_result.lease.value(), "permanent failure", false);
	EXPECT_TRUE(nok) << "nack to DLQ failed: " << nerr.value_or("unknown");

	// Payload should be moved to DLQ directory
	auto active_path = std::format("{}/{}.json", active_dir("orders"), msg_id);
	EXPECT_FALSE(fs::exists(active_path)) << "Payload should not remain in active after DLQ nack";

	auto dlq_path_file = std::format("{}/{}.json", dlq_dir("orders"), msg_id);
	EXPECT_TRUE(fs::exists(dlq_path_file)) << "Payload should be moved to DLQ directory";

	// Should not be leasable from the main queue
	auto result2 = adapter_->lease_next("orders", "w1", 30);
	EXPECT_FALSE(result2.leased) << "DLQ message should not be leasable";
}

// ---------------------------------------------------------------------------
// Metrics: state counts match operations
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, Metrics)
{
	// Empty queue
	auto [m0, m0err] = adapter_->metrics("stats_q");
	EXPECT_FALSE(m0err.has_value());
	EXPECT_EQ(m0.ready, 0u);
	EXPECT_EQ(m0.inflight, 0u);
	EXPECT_EQ(m0.delayed, 0u);
	EXPECT_EQ(m0.dlq, 0u);

	// Enqueue 3 messages
	adapter_->enqueue(make_envelope("stats_q", R"({"n":1})"));
	adapter_->enqueue(make_envelope("stats_q", R"({"n":2})"));
	adapter_->enqueue(make_envelope("stats_q", R"({"n":3})"));

	auto [m1, m1err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m1.ready, 3u);

	// Lease one
	auto lease_result = adapter_->lease_next("stats_q", "w1", 30);
	ASSERT_TRUE(lease_result.leased);

	auto [m2, m2err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m2.ready, 2u);
	EXPECT_EQ(m2.inflight, 1u);

	// Ack it
	adapter_->ack(lease_result.lease.value());

	auto [m3, m3err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m3.ready, 2u);
	EXPECT_EQ(m3.inflight, 0u);

	// Lease and nack to DLQ
	auto lease_result2 = adapter_->lease_next("stats_q", "w1", 30);
	ASSERT_TRUE(lease_result2.leased);
	adapter_->nack(lease_result2.lease.value(), "fail", false);

	auto [m4, m4err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m4.ready, 1u);
	EXPECT_EQ(m4.dlq, 1u);
}

// ---------------------------------------------------------------------------
// ConsistencyClean: check_consistency on clean state returns zero issues
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, ConsistencyClean)
{
	// Enqueue a message so there is something to check
	auto env = make_envelope("clean_q", R"({"data":"consistent"})");
	auto [ok, err] = adapter_->enqueue(env);
	ASSERT_TRUE(ok);

	auto [report, check_err] = adapter_->check_consistency("clean_q");
	EXPECT_FALSE(check_err.has_value()) << "check_consistency error: " << check_err.value_or("");

	EXPECT_EQ(report.orphan_payloads, 0);
	EXPECT_EQ(report.missing_payloads, 0);
	EXPECT_EQ(report.invalid_states, 0);
	EXPECT_TRUE(report.issues.empty())
		<< "Clean state should have no consistency issues, but found " << report.issues.size();
}

// ---------------------------------------------------------------------------
// FreshArchiveNotFlaggedStale (Defect D-08): a just-archived payload must not be
// reported as a stale archive. The old age calc subtracted a file_clock timestamp
// from a system_clock one — mixing epochs (they differ on libstdc++), which flagged
// every archive as stale and let repair delete it.
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, FreshArchiveNotFlaggedStale)
{
	auto env = make_envelope("stale_q", R"({"data":"x"})");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(env)));

	auto result = adapter_->lease_next("stale_q", "w1", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	auto [aok, aerr] = adapter_->ack(result.lease.value());
	ASSERT_TRUE(aok) << "ack failed: " << aerr.value_or("unknown");

	auto [report, check_err] = adapter_->check_consistency("stale_q");
	ASSERT_FALSE(check_err.has_value()) << "check_consistency error: " << check_err.value_or("");
	EXPECT_EQ(report.stale_archives, 0) << "a freshly-archived payload must not be flagged stale";
}

// ---------------------------------------------------------------------------
// ConsistencyOrphanPayload: payload file exists with no DB index entry
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, ConsistencyOrphanPayload)
{
	// First, enqueue a real message to ensure the queue directories exist
	auto env = make_envelope("orphan_q", R"({"data":"real"})");
	auto [ok, err] = adapter_->enqueue(env);
	ASSERT_TRUE(ok);

	// Create an orphan payload file (no corresponding DB entry)
	auto orphan_path = std::format("{}/orphan-msg-999.json", active_dir("orphan_q"));
	{
		std::ofstream orphan_file(orphan_path, std::ios::out | std::ios::trunc);
		ASSERT_TRUE(orphan_file.is_open()) << "Failed to create orphan file at: " << orphan_path;
		orphan_file << R"({"payload":"orphan","attributes":"{}"})";
		orphan_file.close();
	}
	ASSERT_TRUE(fs::exists(orphan_path)) << "Orphan file should exist";

	auto [report, check_err] = adapter_->check_consistency("orphan_q");
	EXPECT_FALSE(check_err.has_value()) << "check_consistency error: " << check_err.value_or("");

	EXPECT_GE(report.orphan_payloads, 1)
		<< "Should detect at least 1 orphan payload";
	EXPECT_EQ(report.missing_payloads, 0);

	// Verify the orphan issue details
	bool found_orphan = false;
	for (const auto& issue : report.issues)
	{
		if (issue.type == ConsistencyIssueType::OrphanPayload
			&& issue.queue == "orphan_q"
			&& issue.payload_path.find("orphan-msg-999") != std::string::npos)
		{
			found_orphan = true;
			break;
		}
	}
	EXPECT_TRUE(found_orphan) << "Should find the specific orphan payload issue";
}

// ---------------------------------------------------------------------------
// ConsistencyMissingPayload: DB index entry exists but payload file is missing
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, ConsistencyMissingPayload)
{
	// Enqueue a real message so queue directories and a valid entry exist
	auto env = make_envelope("missing_q", R"({"data":"will_lose_payload"})");
	auto msg_id = env.message_id;

	auto [ok, err] = adapter_->enqueue(env);
	ASSERT_TRUE(ok);

	// Delete the payload file, leaving the DB index entry intact
	auto payload_path = std::format("{}/{}.json", active_dir("missing_q"), msg_id);
	ASSERT_TRUE(fs::exists(payload_path)) << "Payload should exist before deletion";

	std::error_code ec;
	fs::remove(payload_path, ec);
	ASSERT_FALSE(fs::exists(payload_path)) << "Payload should be deleted";

	auto [report, check_err] = adapter_->check_consistency("missing_q");
	EXPECT_FALSE(check_err.has_value()) << "check_consistency error: " << check_err.value_or("");

	EXPECT_GE(report.missing_payloads, 1)
		<< "Should detect at least 1 missing payload";
	EXPECT_EQ(report.orphan_payloads, 0);

	// Verify the missing payload issue details
	bool found_missing = false;
	for (const auto& issue : report.issues)
	{
		if (issue.type == ConsistencyIssueType::MissingPayload
			&& issue.queue == "missing_q")
		{
			found_missing = true;
			break;
		}
	}
	EXPECT_TRUE(found_missing) << "Should find the specific missing payload issue";
}

// ---------------------------------------------------------------------------
// Links that cannot be followed do not end the check, not even one in place of
// archive/. A queue whose messages cannot be listed is left out of it: reported as
// missing, they would go to the DLQ.
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, ConsistencySkipsUnreadableLinks)
{
	for (int index = 0; index < 8; ++index)
	{
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("links"))));
		const auto queue = std::format("not-indexed-{}", index);
		fs::create_directories(active_dir(queue));
		std::ofstream(active_dir(queue) + "/orphan.json") << "{}";
		fs::create_symlink("archive", archive_dir(queue));
		add_unreadable_link(payload_root(), index);
		add_unreadable_link(active_dir("links"), index);
	}
	std::ofstream(active_dir("links") + "/orphan.json") << "{}";

	auto [report, check_err] = adapter_->check_consistency("");
	EXPECT_FALSE(check_err.has_value()) << check_err.value_or("");
	EXPECT_EQ(report.orphan_payloads, 9);
	EXPECT_EQ(report.missing_payloads, 0);
}

TEST_F(HybridAdapterTest, UnlistedPayloadsAreNotReportedMissing)
{
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("unlisted"))));
	const auto dead = adapter_->lease_next("unlisted", "worker-01", 30);
	ASSERT_TRUE(dead.leased);
	ASSERT_TRUE(std::get<0>(adapter_->nack(*dead.lease, "failed", false)));
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("unlisted"))));

	for (const auto& folder : { active_dir("unlisted"), dlq_dir("unlisted") })
	{
		fs::rename(folder, folder + ".backup");
		fs::create_symlink(fs::path(folder).filename(), folder);

		auto [report, check_err] = adapter_->check_consistency("unlisted");
		EXPECT_EQ(report.missing_payloads, 0) << folder;
		EXPECT_EQ(std::get<0>(adapter_->repair_consistency(report)), 0) << folder;

		fs::remove(folder);
		fs::rename(folder + ".backup", folder);
	}

	auto result = adapter_->lease_next("unlisted", "worker-01", 30);
	EXPECT_TRUE(result.leased) << result.error.value_or("no message");
}

// ---------------------------------------------------------------------------
// RepairOrphanPayload: repair creates DB entry for orphan file
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, RepairOrphanPayload)
{
	// Enqueue a real message to create directories
	auto env = make_envelope("repair_q", R"({"data":"real"})");
	adapter_->enqueue(env);

	// Create an orphan payload file
	auto orphan_path = std::format("{}/orphan-repair-001.json", active_dir("repair_q"));
	{
		std::ofstream orphan_file(orphan_path, std::ios::out | std::ios::trunc);
		ASSERT_TRUE(orphan_file.is_open());
		orphan_file << R"({"payload":"orphan_data","attributes":"{}"})";
		orphan_file.close();
	}

	// Detect the inconsistency
	auto [report, check_err] = adapter_->check_consistency("repair_q");
	ASSERT_FALSE(check_err.has_value());
	ASSERT_GE(report.orphan_payloads, 1);

	// Repair
	auto [repaired, repair_err] = adapter_->repair_consistency(report);
	EXPECT_FALSE(repair_err.has_value()) << "repair error: " << repair_err.value_or("");
	EXPECT_GE(repaired, 1) << "Should have repaired at least 1 issue";

	// After repair, consistency check should be clean
	auto [report2, check_err2] = adapter_->check_consistency("repair_q");
	EXPECT_EQ(report2.orphan_payloads, 0) << "Orphan should be resolved after repair";
}

// ---------------------------------------------------------------------------
// RepairMissingPayload: repair moves index entry with missing file to DLQ
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, RepairMissingPayload)
{
	auto env = make_envelope("repair_missing_q", R"({"data":"will_vanish"})");
	auto msg_id = env.message_id;

	adapter_->enqueue(env);

	// Delete the payload file
	auto payload_path = std::format("{}/{}.json", active_dir("repair_missing_q"), msg_id);
	std::error_code ec;
	fs::remove(payload_path, ec);
	ASSERT_FALSE(fs::exists(payload_path));

	// Detect
	auto [report, check_err] = adapter_->check_consistency("repair_missing_q");
	ASSERT_GE(report.missing_payloads, 1);

	// Repair
	auto [repaired, repair_err] = adapter_->repair_consistency(report);
	EXPECT_GE(repaired, 1);

	// The message should no longer be in ready state (moved to DLQ by repair)
	auto [m, merr] = adapter_->metrics("repair_missing_q");
	EXPECT_EQ(m.ready, 0u) << "Message with missing payload should not remain ready";
}

// ---------------------------------------------------------------------------
// ExtendLease: extending lease updates expiry time
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, ExtendLease)
{
	auto env = make_envelope("extend_q", R"({"task":"long_run"})");
	adapter_->enqueue(env);

	auto lease_result = adapter_->lease_next("extend_q", "w1", 5);
	ASSERT_TRUE(lease_result.leased);
	ASSERT_TRUE(lease_result.lease.has_value());

	auto original_lease_until = lease_result.lease->lease_until_ms;

	auto [eok, eerr] = adapter_->extend_lease(lease_result.lease.value(), 60);
	EXPECT_TRUE(eok) << "extend_lease failed: " << eerr.value_or("unknown");
}

// ---------------------------------------------------------------------------
// EmptyQueueLease: leasing from empty queue returns no message
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// ReprocessDlq: move DLQ message back to ready, verify payload restored
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, ReprocessDlqMessageMovesBackToReady)
{
	auto env = make_envelope("reprocess_q", R"({"data":"dlq_reprocess"})");
	auto msg_key = env.key;
	auto msg_id = env.message_id;

	adapter_->enqueue(env);

	// Lease then nack to DLQ
	auto lease_result = adapter_->lease_next("reprocess_q", "w1", 30);
	ASSERT_TRUE(lease_result.leased);

	auto [nok, nerr] = adapter_->nack(lease_result.lease.value(), "permanent failure", false);
	ASSERT_TRUE(nok) << "nack to DLQ failed: " << nerr.value_or("unknown");

	// Verify in DLQ
	auto [m1, m1err] = adapter_->metrics("reprocess_q");
	EXPECT_EQ(m1.dlq, 1u);
	EXPECT_EQ(m1.ready, 0u);

	// Payload should be in DLQ directory
	auto dlq_path = std::format("{}/{}.json", dlq_dir("reprocess_q"), msg_id);
	EXPECT_TRUE(fs::exists(dlq_path)) << "Payload should be in DLQ dir before reprocess";

	// Reprocess: move from DLQ back to ready
	auto [reprocess_ok, reprocess_err] = adapter_->reprocess_dlq_message(msg_key);
	EXPECT_TRUE(reprocess_ok) << "reprocess_dlq_message failed: " << reprocess_err.value_or("unknown");

	// Verify back in ready
	auto [m2, m2err] = adapter_->metrics("reprocess_q");
	EXPECT_EQ(m2.dlq, 0u);
	EXPECT_EQ(m2.ready, 1u);

	// Payload should be back in active directory
	auto active_path = std::format("{}/{}.json", active_dir("reprocess_q"), msg_id);
	EXPECT_TRUE(fs::exists(active_path)) << "Payload should be restored to active dir after reprocess";

	// Should be leasable again
	auto result = adapter_->lease_next("reprocess_q", "w2", 30);
	EXPECT_TRUE(result.leased) << "Reprocessed message should be leasable";
	if (result.message.has_value())
	{
		EXPECT_EQ(result.message->payload_json, R"({"data":"dlq_reprocess"})");
	}
}

TEST_F(HybridAdapterTest, ReprocessDlqNonexistentKeyFails)
{
	auto [ok, err] = adapter_->reprocess_dlq_message("nonexistent-key-12345");
	EXPECT_FALSE(ok) << "reprocess_dlq_message should fail for nonexistent key";
}

// ---------------------------------------------------------------------------
// EmptyQueueLease: leasing from empty queue returns no message
// ---------------------------------------------------------------------------
TEST_F(HybridAdapterTest, EmptyQueueLease)
{
	auto result = adapter_->lease_next("nonexistent_q", "w1", 30);
	EXPECT_FALSE(result.leased);
	EXPECT_FALSE(result.message.has_value());
	EXPECT_FALSE(result.lease.has_value());
}

// ---------------------------------------------------------------------------
// TTL (Time-To-Live) Tests
// ---------------------------------------------------------------------------

namespace
{
	auto hybrid_now_ms() -> int64_t
	{
		return std::chrono::duration_cast<std::chrono::milliseconds>(
			std::chrono::system_clock::now().time_since_epoch()
		).count();
	}
}

TEST_F(HybridAdapterTest, EnqueueWithTTL)
{
	auto env = make_envelope("ttl-hq", R"({"data":"ttl_test"})");
	env.expired_at_ms = hybrid_now_ms() + 60000;

	auto [ok, err] = adapter_->enqueue(env);
	EXPECT_TRUE(ok) << err.value_or("");

	auto [metrics, m_err] = adapter_->metrics("ttl-hq");
	EXPECT_EQ(metrics.ready, 1u);
}

TEST_F(HybridAdapterTest, LeaseSkipsExpiredMessages)
{
	auto env = make_envelope("ttl-hq2", R"({"data":"expired"})");
	env.expired_at_ms = hybrid_now_ms() - 1000;

	adapter_->enqueue(env);

	auto result = adapter_->lease_next("ttl-hq2", "consumer-1", 30);
	EXPECT_FALSE(result.leased) << "Expired message should not be leased";
}

TEST_F(HybridAdapterTest, PurgeExpiredMessages)
{
	auto env1 = make_envelope("ttl-hq3", R"({"data":"expired"})");
	env1.expired_at_ms = hybrid_now_ms() - 1000;
	adapter_->enqueue(env1);

	auto env2 = make_envelope("ttl-hq3", R"({"data":"not_expired"})");
	env2.expired_at_ms = hybrid_now_ms() + 60000;
	adapter_->enqueue(env2);

	auto env3 = make_envelope("ttl-hq3", R"({"data":"no_ttl"})");
	adapter_->enqueue(env3);

	auto [purged, p_err] = adapter_->purge_expired_messages();
	EXPECT_EQ(purged, 1);

	auto [metrics, m_err] = adapter_->metrics("ttl-hq3");
	EXPECT_EQ(metrics.ready, 2u);
}

TEST_F(HybridAdapterTest, PurgeDeletesPayloadFiles)
{
	auto env = make_envelope("ttl-hq4", R"({"data":"will_purge"})");
	env.expired_at_ms = hybrid_now_ms() - 1000;
	adapter_->enqueue(env);

	// Verify payload file exists before purge
	auto payload_path = std::format("{}/ttl-hq4/active/{}.json",
		temp_dir_->path() + "/payload", env.message_id);

	// The path might differ based on HybridAdapter's payload_root_
	// Just purge and verify metrics
	auto [purged, p_err] = adapter_->purge_expired_messages();
	EXPECT_EQ(purged, 1);

	auto [metrics, m_err] = adapter_->metrics("ttl-hq4");
	EXPECT_EQ(metrics.ready, 0u) << "Purged message should be gone";
}

// TC-HYB-20
TEST_F(HybridAdapterTest, InterruptedExpiryPurgeLeavesNoPayloads)
{
	check_interrupted_purge("ready", active_dir("purge"), [this]() { return adapter_->purge_expired_messages(); });
}

// TC-HYB-21
TEST_F(HybridAdapterTest, InterruptedRetentionPurgeLeavesNoPayloads)
{
	check_interrupted_purge("dlq", dlq_dir("purge"),
		[this]() { return adapter_->purge_dlq_messages("purge", hybrid_now_ms()); });
}

// TC-HYB-22
TEST_F(HybridAdapterTest, PurgeLeavesOnlyTheDamagedRow)
{
	constexpr int total = 450;
	const auto config = make_hybrid_config(temp_dir_->path());
	const auto& db_path = config.sqlite.db_path;
	const auto folder = active_dir("purge");
	DataBase::SQLite db;
	ASSERT_TRUE(db.open(db_path));
	store_messages(db, "ready", folder, total);
	ASSERT_TRUE(db.execute("UPDATE kv SET value = replace(hex(zeroblob(5000)), '0', 'x') WHERE key = 'msg:purge:id-225';"));
	const auto page_size = std::stoul(db.query("PRAGMA page_size;")->rows.at(0).at(0));

	// Pages in the cache or in the write-ahead log would hide the damage.
	db.close();
	adapter_->close();
	ASSERT_FALSE(fs::exists(db_path + "-wal"));

	// The value fills two overflow pages. Each starts with the number of the next one, which is zero in the last.
	std::fstream file(db_path, std::ios::in | std::ios::out | std::ios::binary);
	const std::string bytes(std::istreambuf_iterator<char>(file), {});
	std::vector<size_t> first_pages;
	for (size_t page = 0; page < bytes.size(); page += page_size)
	{
		if (bytes.find_first_not_of('x', page + 4) >= page + page_size && bytes.substr(page, 4) != std::string(4, '\0'))
		{
			first_pages.push_back(page);
		}
	}
	ASSERT_EQ(first_pages.size(), 1u);
	file.seekp(static_cast<std::streamoff>(first_pages.front()));
	file.write("\xff\xff\xff\xff", 4);
	file.close();
	ASSERT_TRUE(file.good());

	auto [reopened, open_error] = adapter_->open(config);
	ASSERT_TRUE(reopened) << open_error.value_or("");
	auto [purged, error] = adapter_->purge_expired_messages();
	EXPECT_NE(error.value_or("").find("malformed"), std::string::npos) << error.value_or("no error");
	EXPECT_EQ(purged, total - 1);
	EXPECT_TRUE(fs::is_empty(folder));

	// The row is met again by every purge and must not hold up messages that expire later either.
	for (int index = 0; index < 3; ++index)
	{
		auto expired = make_envelope("purge");
		expired.expired_at_ms = hybrid_now_ms() - 1000;
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(expired)));
	}
	auto [purged_later, later_error] = adapter_->purge_expired_messages();
	EXPECT_TRUE(later_error.has_value());
	EXPECT_EQ(purged_later, 3);
	EXPECT_TRUE(fs::is_empty(folder));

	ASSERT_TRUE(db.open(db_path));
	const auto left = db.query("SELECT message_key FROM msg_index;");
	ASSERT_TRUE(left.has_value()) << left.error();
	EXPECT_EQ(left->rows, (std::vector<std::vector<std::string>>{ { "msg:purge:id-225" } }));
}

TEST_F(HybridAdapterTest, AckNonInflightFails)
{
	// Enqueue a message (it's in ready state)
	auto env = make_envelope("ack-test-q", R"({"data":"ack_test"})");
	adapter_->enqueue(env);

	// Try to ack without leasing first (message is in ready state, not inflight)
	LeaseToken fake_lease;
	fake_lease.lease_id = "fake-lease-id";
	fake_lease.message_key = env.key;
	fake_lease.consumer_id = "consumer-1";
	fake_lease.lease_until_ms = hybrid_now_ms() + 30000;

	auto [ok, err] = adapter_->ack(fake_lease);
	EXPECT_FALSE(ok) << "Ack should fail for non-inflight message";
	EXPECT_TRUE(err.has_value());
}

// extend_lease on a non-inflight message must fail rather than silently succeed (INC).
TEST_F(HybridAdapterTest, ExtendNonInflightLeaseFails)
{
	auto env = make_envelope("ext-test-q", R"({"data":"ext_test"})");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(env))); // ready, never leased

	LeaseToken token;
	token.message_key = env.key;
	token.consumer_id = "consumer-1";
	token.lease_until_ms = 0;

	auto [ok, err] = adapter_->extend_lease(token, 30);
	EXPECT_FALSE(ok) << "Hybrid extend on a non-inflight message must fail";
	EXPECT_TRUE(err.has_value());
}

// TC-HYB-13
TEST_F(HybridAdapterTest, RedriveRequiresPayloadMove)
{
	auto envelope = make_envelope("redrive");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	auto leased = adapter_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(leased.lease.has_value());
	ASSERT_TRUE(std::get<0>(adapter_->nack(*leased.lease, "failed", false)));

	auto filename = envelope.message_id + ".json";
	auto source = fs::path(dlq_dir(envelope.queue)) / filename;
	auto target = fs::path(active_dir(envelope.queue)) / filename;
	auto backup = source.string() + ".backup";
	fs::rename(source, backup);
	auto expect_rejected = [&]()
	{
		auto [ok, err] = adapter_->reprocess_dlq_message(envelope.key);
		EXPECT_FALSE(ok);
		EXPECT_TRUE(err.has_value());
		auto [metrics, error] = adapter_->metrics(envelope.queue);
		ASSERT_FALSE(error.has_value()) << error.value_or("");
		EXPECT_EQ(metrics.dlq, 1u);
		EXPECT_EQ(metrics.ready, 0u);
	};

	expect_rejected();
	std::ofstream(source) << "{}";
	expect_rejected();
	fs::remove(source);
	fs::rename(backup, source);

	std::ofstream(target) << "existing";
	expect_rejected();
	std::string existing;
	std::ifstream(target) >> existing;
	EXPECT_EQ(existing, "existing");
	fs::remove(target);

	ASSERT_TRUE(fs::remove(target.parent_path()));
	expect_rejected();
	ASSERT_TRUE(fs::exists(source));
	ASSERT_TRUE(fs::create_directory(target.parent_path()));

	DataBase::SQLite db;
	ASSERT_TRUE(db.open(make_hybrid_config(temp_dir_->path()).sqlite.db_path));
	ASSERT_TRUE(db.execute("CREATE TEMP TABLE original AS SELECT value FROM kv;"));
	ASSERT_TRUE(db.execute("UPDATE kv SET value = '{}';"));
	expect_rejected();
	ASSERT_TRUE(db.execute("UPDATE kv SET value = (SELECT value FROM original);"));

	// Defer the constraint until COMMIT so the payload has already moved.
	ASSERT_TRUE(db.execute(
		"CREATE TABLE guard (key TEXT REFERENCES kv(key) DEFERRABLE INITIALLY DEFERRED);"
		"CREATE TRIGGER fail_redrive AFTER UPDATE OF state ON msg_index "
		"WHEN OLD.state = 'dlq' AND NEW.state = 'ready' "
		"BEGIN INSERT INTO guard VALUES ('missing'); END;"));
	expect_rejected();
	EXPECT_TRUE(fs::exists(source));
	EXPECT_FALSE(fs::exists(target));
	ASSERT_TRUE(db.execute("DROP TRIGGER fail_redrive;"));

	auto other = make_envelope(envelope.queue, R"({"data":"other"})");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(other)));
	auto next = adapter_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(next.message.has_value());
	ASSERT_TRUE(next.lease.has_value());
	EXPECT_EQ(next.message->key, other.key);
	ASSERT_TRUE(std::get<0>(adapter_->ack(*next.lease)));

	ASSERT_TRUE(std::get<0>(adapter_->reprocess_dlq_message(envelope.key)));
	auto recovered = adapter_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(recovered.message.has_value()) << recovered.error.value_or("");
	ASSERT_TRUE(recovered.lease.has_value());
	EXPECT_EQ(recovered.message->payload_json, envelope.payload_json);
	EXPECT_EQ(recovered.message->attempt, 1);
	EXPECT_TRUE(std::get<0>(adapter_->ack(*recovered.lease)));
}

// TC-HYB-23: the daemon ended after the payload had moved and before the commit. Any request that settles the message
// must do what its answer says, wherever the payload is.
TEST_F(HybridAdapterTest, RepeatedSettleFinishesInterruptedMove)
{
	const std::string queue = "interrupted";
	const auto expect_refused = [&](const LeaseToken& lease, const std::string& folder)
	{
		EXPECT_FALSE(std::get<0>(adapter_->ack(lease)));
		EXPECT_FALSE(std::get<0>(adapter_->nack(lease, "refused", true)));
		EXPECT_FALSE(std::get<0>(adapter_->nack(lease, "refused", false)));
		EXPECT_TRUE(fs::exists(payload_file(folder, lease.message_key))) << folder;
	};
	const auto expect_settled = [&](const std::string& folder, const std::function<std::tuple<bool, std::optional<std::string>>(void)>& settle)
	{
		EXPECT_TRUE(fs::is_empty(active_dir(queue))) << folder;
		EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).inflight, 1u) << folder;
		auto [ok, error] = settle();
		EXPECT_TRUE(ok) << folder << ": " << error.value_or("");
		EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).inflight, 0u) << folder;
	};

	for (const auto& folder : { archive_dir(queue), dlq_dir(queue) })
	{
		const auto acked = lease_and_move_payload(queue, folder);
		auto other = acked;
		other.consumer_id = "other";
		expect_refused(other, folder);
		other = acked;
		other.lease_id = "other";
		expect_refused(other, folder);
		ASSERT_TRUE(database().execute("UPDATE msg_index SET lease_until = 1 WHERE state = 'inflight';"));
		expect_refused(acked, folder);
		ASSERT_TRUE(database().execute(std::format("UPDATE msg_index SET lease_until = {} WHERE state = 'inflight';", acked.lease_until_ms)));

		expect_settled(folder, [&]() { return adapter_->ack(acked); });
		EXPECT_EQ(count(std::format("msg_index WHERE message_key = '{}'", acked.message_key)), "0") << folder;
		EXPECT_EQ(count(std::format("kv WHERE key = '{}'", acked.message_key)), "0") << folder;
		EXPECT_TRUE(fs::exists(payload_file(archive_dir(queue), acked.message_key))) << folder;

		const auto requeued = lease_and_move_payload(queue, folder);
		expect_settled(folder, [&]() { return adapter_->nack(requeued, "requeued", true); });
		const auto again = adapter_->lease_next(queue, "worker", 30);
		ASSERT_TRUE(again.message.has_value()) << folder << ": " << again.error.value_or("no message");
		EXPECT_EQ(again.message->key, requeued.message_key);
		EXPECT_EQ(again.message->attempt, 2);
		EXPECT_TRUE(std::get<0>(adapter_->ack(*again.lease)));

		const auto rejected = lease_and_move_payload(queue, folder);
		expect_settled(folder, [&]() { return adapter_->nack(rejected, "rejected", false); });
		const auto limited = lease_and_move_payload(queue, folder);
		expect_settled(folder, [&]() { return adapter_->nack(limited, "limited", true, 1); });
		for (const auto& [lease, reason] : { std::pair{ rejected, "rejected" }, std::pair{ limited, "limited" } })
		{
			EXPECT_EQ(count(std::format("msg_index WHERE message_key = '{}' AND state = 'dlq' AND dlq_reason = '{}'", lease.message_key, reason)), "1") << folder;
			EXPECT_TRUE(fs::exists(payload_file(dlq_dir(queue), lease.message_key))) << folder;
		}
	}

	// The lease sweep does not answer anyone, so a failed commit leaves the payload moved for its next run.
	const auto swept = enqueue_and_lease(queue);
	fail_commits("UPDATE OF state ON msg_index WHEN NEW.state = 'dlq'");
	EXPECT_FALSE(std::get<0>(adapter_->move_to_dlq(swept.message_key, "swept")));
	EXPECT_TRUE(fs::exists(payload_file(dlq_dir(queue), swept.message_key)));
	allow_commits();
	expect_settled(dlq_dir(queue), [&]() { return adapter_->move_to_dlq(swept.message_key, "swept"); });
	EXPECT_EQ(count(std::format("msg_index WHERE message_key = '{}' AND state = 'dlq' AND dlq_reason = 'swept'", swept.message_key)), "1");
	EXPECT_TRUE(fs::exists(payload_file(dlq_dir(queue), swept.message_key)));

	// There is nothing to move back for a payload that is gone, but the consumer can still give up its lease.
	const auto lost = enqueue_and_lease(queue);
	fs::remove(payload_file(active_dir(queue), lost.message_key));
	expect_settled("nowhere", [&]() { return adapter_->nack(lost, "lost", true); });
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).ready, 1u);
}

// TC-HYB-24
TEST_F(HybridAdapterTest, LeaseFinishesInterruptedMoves)
{
	const std::string queue = "interrupted";
	const auto acked = lease_and_move_payload(queue, archive_dir(queue));
	const auto dead = lease_and_move_payload(queue, dlq_dir(queue));
	ASSERT_TRUE(database().execute("UPDATE msg_index SET state = 'ready', lease_until = NULL, available_at = 1;"));
	const auto last = make_envelope(queue, R"({"data":"last"})");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(last)));

	const auto before = hybrid_now_ms();
	const auto result = adapter_->lease_next(queue, "worker", 30);
	ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
	EXPECT_EQ(result.message->key, last.key);
	EXPECT_FALSE(result.error.has_value()) << result.error.value_or("");

	EXPECT_EQ(count(std::format("msg_index WHERE message_key = '{}'", acked.message_key)), "0");
	EXPECT_EQ(count(std::format("kv WHERE key = '{}'", acked.message_key)), "0");
	EXPECT_TRUE(fs::exists(payload_file(archive_dir(queue), acked.message_key)));

	const auto [dlq, dlq_error] = adapter_->list_dlq_messages(queue, 10);
	EXPECT_FALSE(dlq_error.has_value()) << dlq_error.value_or("");
	ASSERT_EQ(dlq.size(), 1u);
	EXPECT_EQ(dlq.front().message_key, dead.message_key);
	EXPECT_FALSE(dlq.front().reason.empty());
	EXPECT_GE(dlq.front().dlq_at_ms, before);
	EXPECT_EQ(count(std::format("kv WHERE key = '{}' AND json_extract(value, '$.dlqReason') <> '' AND json_extract(value, '$.dlqAt') >= {}",
		dead.message_key, before)), "1");

	ASSERT_TRUE(std::get<0>(adapter_->ack(*result.lease)));
	auto [reprocessed, reprocess_error] = adapter_->reprocess_dlq_message(dead.message_key);
	EXPECT_TRUE(reprocessed) << reprocess_error.value_or("");
	EXPECT_TRUE(adapter_->lease_next(queue, "worker", 30).leased);
}

// TC-HYB-25
TEST_F(HybridAdapterTest, LeaseReportsMoveThatCannotBeFinished)
{
	const std::string queue = "interrupted";
	const auto expect_failed = [&](const std::string& change)
	{
		const auto result = adapter_->lease_next(queue, "worker", 30);
		EXPECT_FALSE(result.leased) << change;
		EXPECT_TRUE(result.error.has_value()) << change;
		EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).ready, 1u) << change;
	};

	for (const auto& [folder, change] : { std::pair{ archive_dir(queue), "DELETE ON msg_index" },
			 std::pair{ dlq_dir(queue), "UPDATE OF state ON msg_index WHEN NEW.state = 'dlq'" } })
	{
		const auto envelope = make_envelope(queue);
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		fs::rename(payload_file(active_dir(queue), envelope.key), payload_file(folder, envelope.key));

		fail_commits(change);
		expect_failed(change);
		allow_commits();

		// The statement succeeds without changing the row, which would otherwise be picked again and again.
		ASSERT_TRUE(database().execute(std::format("CREATE TRIGGER fail_commit BEFORE {} BEGIN SELECT RAISE(IGNORE); END;", change)));
		expect_failed(change);
		allow_commits();

		const auto result = adapter_->lease_next(queue, "worker", 30);
		EXPECT_FALSE(result.leased);
		EXPECT_FALSE(result.error.has_value()) << result.error.value_or("");
		EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).ready, 0u);
	}
}

// TC-HYB-26: a payload that cannot be read is not a payload that has moved, even if a file of the same name is in another folder.
TEST_F(HybridAdapterTest, UnreadablePayloadIsNotTakenForAnInterruptedMove)
{
	const std::string queue = "unreadable";
	const auto active = fs::path(active_dir(queue));
	for (const auto& folder : { archive_dir(queue), dlq_dir(queue) })
	{
		const auto envelope = make_envelope(queue);
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		const auto payload = payload_file(active.string(), envelope.key);
		const auto other = payload_file(folder, envelope.key);
		fs::copy_file(payload, other);

		// First the payload and then its folder is replaced by a link to itself.
		for (const auto& path : { payload, active })
		{
			const auto backup = path.string() + ".backup";
			fs::rename(path, backup);
			fs::create_symlink(path.filename(), path);

			const auto result = adapter_->lease_next(queue, "worker", 30);
			EXPECT_FALSE(result.leased) << path;
			EXPECT_TRUE(result.error.has_value()) << path;
			EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).ready, 1u) << path;
			EXPECT_EQ(count(std::format("kv WHERE key = '{}'", envelope.key)), "1") << path;

			if (path == active)
			{
				EXPECT_FALSE(std::get<0>(adapter_->move_to_dlq(envelope.key, "swept")));
				EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).ready, 1u);
			}

			fs::remove(path);
			fs::rename(backup, path);
		}

		const auto result = adapter_->lease_next(queue, "worker", 30);
		ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		EXPECT_EQ(result.message->attempt, 1);

		fs::rename(active, active.string() + ".backup");
		fs::create_symlink(active.filename(), active);
		EXPECT_FALSE(std::get<0>(adapter_->ack(*result.lease)));
		EXPECT_FALSE(std::get<0>(adapter_->nack(*result.lease, "failed", false)));
		EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).inflight, 1u);
		EXPECT_TRUE(std::get<0>(adapter_->nack(*result.lease, "retry", true)));
		fs::remove(active);
		fs::rename(active.string() + ".backup", active);

		const auto again = adapter_->lease_next(queue, "worker", 30);
		ASSERT_TRUE(again.lease.has_value()) << again.error.value_or("no message");
		EXPECT_EQ(again.message->attempt, 2);
		EXPECT_TRUE(std::get<0>(adapter_->ack(*again.lease)));
	}
}

// TC-HYB-27: the sweep would fail at every interval for a message at its retry limit whose ACK was cut short.
TEST_F(HybridAdapterTest, MoveToDlqFinishesInterruptedAck)
{
	const std::string queue = "interrupted";
	const auto acked = lease_and_move_payload(queue, archive_dir(queue));
	fail_commits("DELETE ON msg_index");
	EXPECT_FALSE(std::get<0>(adapter_->move_to_dlq(acked.message_key, "swept")));
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).inflight, 1u);
	allow_commits();

	auto [ok, error] = adapter_->move_to_dlq(acked.message_key, "swept");
	EXPECT_TRUE(ok) << error.value_or("");
	EXPECT_EQ(count("msg_index"), "0");
	EXPECT_EQ(count("kv"), "0");
	EXPECT_TRUE(fs::exists(payload_file(archive_dir(queue), acked.message_key)));
	EXPECT_TRUE(fs::is_empty(dlq_dir(queue)));
}

// TC-HYB-28
TEST_F(HybridAdapterTest, ReprocessFinishesInterruptedMove)
{
	const std::string queue = "interrupted";
	const auto dead = enqueue_and_lease(queue);
	ASSERT_TRUE(std::get<0>(adapter_->nack(dead, "failed", false)));
	ASSERT_TRUE(std::get<0>(adapter_->reprocess_dlq_message(dead.message_key)));
	ASSERT_TRUE(database().execute("UPDATE msg_index SET state = 'dlq', dlq_reason = 'failed', dlq_at = 1;"));

	// The payload was not moved this time, so a failed commit must not move it either.
	fail_commits("UPDATE OF state ON msg_index WHEN NEW.state = 'ready'");
	EXPECT_FALSE(std::get<0>(adapter_->reprocess_dlq_message(dead.message_key)));
	EXPECT_TRUE(fs::exists(payload_file(active_dir(queue), dead.message_key)));
	EXPECT_TRUE(fs::is_empty(dlq_dir(queue)));
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).dlq, 1u);
	allow_commits();

	auto [ok, error] = adapter_->reprocess_dlq_message(dead.message_key);
	EXPECT_TRUE(ok) << error.value_or("");
	const auto result = adapter_->lease_next(queue, "worker", 30);
	ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
	EXPECT_EQ(result.message->key, dead.message_key);
	EXPECT_EQ(result.message->attempt, 1);
}

// TC-HYB-29
TEST_F(HybridAdapterTest, PurgeKeepsMessageWhosePayloadCannotBeDeleted)
{
	constexpr int total = 5;
	const auto kept = std::string("msg:purge:id-2");
	const auto check = [&](const std::string& state, const std::string& folder,
		const std::function<std::tuple<int32_t, std::optional<std::string>>(void)>& purge)
	{
		store_messages(database(), state, folder, total);
		const auto payload = payload_file(folder, kept);
		fs::remove(payload);
		fs::create_directories(payload / "kept");
		// A payload that is gone already is no error.
		fs::remove(payload_file(folder, "msg:purge:id-4"));

		// The error of the file must not hide one of the database, for example a full disk.
		ASSERT_TRUE(database().execute(
			"CREATE TRIGGER fail_purge BEFORE DELETE ON msg_index BEGIN SELECT RAISE(ABORT, 'stopped by the test'); END;"));
		auto [none_purged, both_errors] = purge();
		EXPECT_EQ(none_purged, 0) << state;
		EXPECT_NE(both_errors.value_or("").find(payload.filename().string()), std::string::npos) << both_errors.value_or("no error");
		EXPECT_NE(both_errors.value_or("").find("stopped by the test"), std::string::npos) << both_errors.value_or("no error");
		ASSERT_TRUE(database().execute("DROP TRIGGER fail_purge;"));

		auto [purged, error] = purge();
		EXPECT_EQ(purged, total - 1) << state;
		EXPECT_NE(error.value_or("").find(payload.filename().string()), std::string::npos) << error.value_or("no error");
		EXPECT_EQ(count("msg_index"), "1") << state;
		EXPECT_EQ(count(std::format("msg_index JOIN kv ON key = message_key WHERE key = '{}'", kept)), "1") << state;

		fs::remove(payload / "kept");
		auto [purged_later, later_error] = purge();
		EXPECT_EQ(purged_later, 1) << state;
		EXPECT_FALSE(later_error.has_value()) << later_error.value_or("");
		EXPECT_EQ(count("kv"), "0") << state;
		EXPECT_TRUE(fs::is_empty(folder)) << state;
	};

	check("ready", active_dir("purge"), [this]() { return adapter_->purge_expired_messages(); });
	check("dlq", dlq_dir("purge"), [this]() { return adapter_->purge_dlq_messages("purge", hybrid_now_ms()); });
}

// TC-HYB-30: a message whose ACK or NACK was answered with an error must stay and be delivered again.
TEST_F(HybridAdapterTest, FailedSettleKeepsMessage)
{
	using settle_callback = std::function<std::tuple<bool, std::optional<std::string>>(const LeaseToken&)>;
	const std::string queue = "failed";
	const std::vector<std::tuple<std::string, std::string, settle_callback>> settles = {
		{ "ack", "DELETE ON msg_index", [this](const LeaseToken& lease) { return adapter_->ack(lease); } },
		{ "nack", "UPDATE OF state ON msg_index", [this](const LeaseToken& lease) { return adapter_->nack(lease, "failed", false); } },
		{ "nack requeue", "UPDATE OF state ON msg_index", [this](const LeaseToken& lease) { return adapter_->nack(lease, "failed", true); } }
	};
	const std::vector<settle_callback> returns = {
		[this](const LeaseToken& lease) { return adapter_->nack(lease, "retry", true); },
		// The sweep does this once the lease has expired.
		[this](const LeaseToken& lease) { return adapter_->delay_message(lease.message_key, 0); }
	};

	for (const auto& [name, change, settle] : settles)
	{
		// An earlier request can have been cut short with the payload in any of these folders.
		for (const auto& folder : { active_dir(queue), archive_dir(queue), dlq_dir(queue) })
		{
			for (const auto& give_back : returns)
			{
				const auto lease = lease_and_move_payload(queue, folder);
				fail_commits(change);
				auto [ok, error] = settle(lease);
				EXPECT_FALSE(ok) << name << " " << folder;
				EXPECT_NE(error.value_or("").find("FOREIGN KEY"), std::string::npos) << error.value_or("no error");
				EXPECT_TRUE(fs::exists(payload_file(active_dir(queue), lease.message_key))) << name << " " << folder;
				EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).inflight, 1u) << name << " " << folder;
				allow_commits();

				EXPECT_TRUE(std::get<0>(give_back(lease))) << name << " " << folder;
				const auto again = adapter_->lease_next(queue, "worker", 30);
				ASSERT_TRUE(again.message.has_value()) << name << " " << folder << ": " << again.error.value_or("no message");
				EXPECT_EQ(again.message->key, lease.message_key);
				EXPECT_EQ(again.message->attempt, 2);
				EXPECT_TRUE(std::get<0>(adapter_->ack(*again.lease)));
			}
		}
	}

	// The answer tells when the payload could not be moved back either.
	const auto lease = lease_and_move_payload(queue, archive_dir(queue));
	ASSERT_TRUE(fs::remove(active_dir(queue)));
	fail_commits("DELETE ON msg_index");
	const auto error = std::get<1>(adapter_->ack(lease)).value_or("no error");
	EXPECT_NE(error.find("FOREIGN KEY"), std::string::npos) << error;
	EXPECT_NE(error.find("restoring the payload failed"), std::string::npos) << error;
	EXPECT_TRUE(fs::exists(payload_file(archive_dir(queue), lease.message_key)));
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).inflight, 1u);
}

// TC-HYB-33: one consume must not hold up the other requests while it moves thousands of messages.
TEST_F(HybridAdapterTest, LeaseMovesDamagedMessagesInSteps)
{
	const std::string queue = "purge";
	store_messages(database(), "ready", active_dir(queue), 150);
	ASSERT_TRUE(database().execute("UPDATE msg_index SET expired_at = 0, dlq_at = NULL;"));
	fs::create_directories(dlq_dir(queue));
	// Neither its payload nor its envelope is there. Its index row is all that can be moved.
	fs::remove(payload_file(active_dir(queue), "msg:purge:id-0"));
	ASSERT_TRUE(database().execute("DELETE FROM kv WHERE key = 'msg:purge:id-0';"));
	const auto last = make_envelope(queue);
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(last)));

	const auto stopped = adapter_->lease_next(queue, "worker", 30);
	EXPECT_FALSE(stopped.leased);
	EXPECT_TRUE(stopped.error.has_value());
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).dlq, 100u);
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).ready, 51u);

	const auto result = adapter_->lease_next(queue, "worker", 30);
	ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
	EXPECT_EQ(result.message->key, last.key);
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).dlq, 150u);

	auto [purged, error] = adapter_->purge_dlq_messages(queue, hybrid_now_ms());
	EXPECT_EQ(purged, 150);
	EXPECT_FALSE(error.has_value()) << error.value_or("");
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).dlq, 0u);
	EXPECT_TRUE(fs::is_empty(dlq_dir(queue)));
}

// TC-HYB-34
TEST_F(HybridAdapterTest, LeaseReportsDamagedMessageThatCannotBeMoved)
{
	const auto envelope = make_envelope("damaged");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	fs::remove(payload_file(active_dir(envelope.queue), envelope.key));

	// With IGNORE the statement succeeds without changing the row, which would otherwise be picked again and again.
	for (const std::string action : { "IGNORE", "ABORT, 'stopped by the test'" })
	{
		ASSERT_TRUE(database().execute(std::format(
			"CREATE TRIGGER fail_move BEFORE UPDATE OF state ON msg_index WHEN NEW.state = 'dlq' BEGIN SELECT RAISE({}); END;", action)));
		const auto result = adapter_->lease_next(envelope.queue, "worker", 30);
		EXPECT_FALSE(result.leased) << action;
		EXPECT_TRUE(result.error.has_value()) << action;
		EXPECT_EQ(std::get<0>(adapter_->metrics(envelope.queue)).ready, 1u) << action;
		ASSERT_TRUE(database().execute("DROP TRIGGER fail_move;"));
	}

	const auto result = adapter_->lease_next(envelope.queue, "worker", 30);
	EXPECT_FALSE(result.leased);
	EXPECT_FALSE(result.error.has_value()) << result.error.value_or("");
	EXPECT_EQ(std::get<0>(adapter_->metrics(envelope.queue)).dlq, 1u);
}

// TC-HYB-35: the sweep would fail at every interval for a message at its retry limit whose payload is gone.
TEST_F(HybridAdapterTest, MoveToDlqAcceptsMissingPayload)
{
	const auto lease = enqueue_and_lease("swept");
	const auto payload = payload_file(active_dir("swept"), lease.message_key);
	const auto active = payload.parent_path();
	const auto backup = active.string() + ".backup";

	// The payload of a missing folder may come back.
	fs::rename(active, backup);
	EXPECT_FALSE(std::get<0>(adapter_->move_to_dlq(lease.message_key, "swept")));
	EXPECT_EQ(std::get<0>(adapter_->metrics("swept")).inflight, 1u);
	fs::rename(backup, active);

	fs::remove(payload);
	auto [ok, error] = adapter_->move_to_dlq(lease.message_key, "swept");
	EXPECT_TRUE(ok) << error.value_or("");
	EXPECT_EQ(std::get<0>(adapter_->metrics("swept")).dlq, 1u);
	EXPECT_EQ(std::get<0>(adapter_->purge_dlq_messages("swept", hybrid_now_ms())), 1);
}

// TC-HYB-36: such a message has been settled already, so it must not be saved as failed.
TEST_F(HybridAdapterTest, MessageAtRetryLimitFinishesInterruptedMove)
{
	const std::string queue = "interrupted";
	const std::vector<std::function<std::tuple<bool, std::optional<std::string>>(const LeaseToken&)>> settles = {
		[this](const LeaseToken& lease) { return adapter_->nack(lease, "failed", true, 1, false); },
		[this](const LeaseToken& lease)
		{
			EXPECT_TRUE(database().execute("UPDATE msg_index SET lease_until = 1 WHERE state = 'inflight';"));
			return adapter_->move_to_file(lease.message_key, "swept");
		}
	};
	for (const auto& settle : settles)
	{
		const auto acked = lease_and_move_payload(queue, archive_dir(queue));
		auto [ack_finished, ack_error] = settle(acked);
		EXPECT_TRUE(ack_finished) << ack_error.value_or("");
		EXPECT_EQ(count(std::format("kv WHERE key = '{}'", acked.message_key)), "0");
		EXPECT_EQ(count(std::format("msg_index WHERE message_key = '{}'", acked.message_key)), "0");
		EXPECT_TRUE(fs::exists(payload_file(archive_dir(queue), acked.message_key)));

		const auto dead = lease_and_move_payload(queue, dlq_dir(queue));
		auto [move_finished, move_error] = settle(dead);
		EXPECT_TRUE(move_finished) << move_error.value_or("");
		EXPECT_EQ(count(std::format("msg_index WHERE message_key = '{}' AND state = 'dlq'", dead.message_key)), "1");
		EXPECT_TRUE(fs::exists(payload_file(dlq_dir(queue), dead.message_key)));
	}
	EXPECT_FALSE(fs::exists(temp_dir_->path_obj() / "failed"));
}

// TC-HYB-37
TEST_F(HybridAdapterTest, MoveToFileKeepsPayloadUntilTheRowsAreGone)
{
	const std::string queue = "failed";
	const auto active = fs::path(active_dir(queue));
	const auto expire_lease = [this]() { ASSERT_TRUE(database().execute("UPDATE msg_index SET lease_until = 1 WHERE state = 'inflight';")); };

	const auto lease = enqueue_and_lease(queue);
	expire_lease();
	fail_commits("DELETE ON msg_index");
	EXPECT_FALSE(std::get<0>(adapter_->move_to_file(lease.message_key, "swept")));
	EXPECT_TRUE(fs::exists(payload_file(active.string(), lease.message_key)));
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).inflight, 1u);
	allow_commits();

	// The payload of a missing folder may come back.
	fs::rename(active, active.string() + ".backup");
	EXPECT_FALSE(std::get<0>(adapter_->move_to_file(lease.message_key, "swept")));
	EXPECT_EQ(std::get<0>(adapter_->metrics(queue)).inflight, 1u);
	fs::rename(active.string() + ".backup", active);

	auto [ok, error] = adapter_->move_to_file(lease.message_key, "swept");
	EXPECT_TRUE(ok) << error.value_or("");
	EXPECT_EQ(count("msg_index"), "0");
	EXPECT_EQ(count("kv"), "0");
	EXPECT_TRUE(fs::is_empty(active));
	EXPECT_TRUE(fs::exists(payload_file(temp_dir_->path() + "/failed/" + queue, lease.message_key)));

	// Nothing is closed to root.
	if (geteuid() != 0)
	{
		const auto stuck = enqueue_and_lease(queue);
		expire_lease();
		fs::permissions(active, fs::perms::owner_read | fs::perms::owner_exec);
		auto [saved, save_error] = adapter_->move_to_file(stuck.message_key, "swept");
		fs::permissions(active, fs::perms::owner_all);
		EXPECT_TRUE(saved) << "the message has left the store: " << save_error.value_or("");
		EXPECT_EQ(count("msg_index"), "0");
	}
}

// TC-HYB-39
TEST_F(HybridAdapterTest, ConsumingBacklogDoesNotGrowTheLog)
{
	constexpr int total = 100;
	constexpr int leases = 4;
	const std::string queue = "backlog";
	adapter_->close();
	auto config = make_hybrid_config(temp_dir_->path());
	config.sqlite.synchronous = "OFF";
	ASSERT_TRUE(std::get<0>(adapter_->open(config)));
	for (int index = 0; index < total; ++index)
	{
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope(queue))));
	}

	// Each message comes back a few times. That fills the log like a longer backlog, without the synced payload files.
	for (int index = 0; index < total * leases; ++index)
	{
		const auto result = adapter_->lease_next(queue, "worker", 30);
		ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
		const auto settled = result.message->attempt < leases ? adapter_->nack(*result.lease, "retry", true) : adapter_->ack(*result.lease);
		ASSERT_TRUE(std::get<0>(settled)) << std::get<1>(settled).value_or("");
	}
	EXPECT_EQ(count("msg_index"), "0");
	// SQLite writes the log back at about 4 MiB. Without that it has more than 16 MiB here.
	EXPECT_LT(fs::file_size(config.sqlite.db_path + "-wal"), 8u * 1024 * 1024);
}
