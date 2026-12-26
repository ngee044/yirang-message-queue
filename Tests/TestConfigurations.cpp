#include "TestHelpers.h"
#include "Configurations.h"
#include <gtest/gtest.h>
#include <fstream>
#include <filesystem>
#include <functional>
#include <nlohmann/json.hpp>
#include <sstream>

#if defined(__APPLE__)
#include <mach-o/dyld.h>
#endif

using json = nlohmann::json;

using namespace Utilities;

namespace fs = std::filesystem;

// Helper: get the directory containing the test executable
// (ArgumentParser::program_folder uses _NSGetExecutablePath / /proc/self/exe,
//  so argv[0] is ignored — the config file must be placed next to the real executable)
static auto get_exe_dir() -> std::string
{
#if defined(__APPLE__)
	char buf[4096];
	uint32_t size = sizeof(buf);
	if (_NSGetExecutablePath(buf, &size) == 0)
	{
		return fs::path(buf).parent_path().string();
	}
#elif defined(__linux__)
	auto exe = fs::read_symlink("/proc/self/exe");
	return exe.parent_path().string();
#endif
	return fs::current_path().string();
}

static const std::string CONFIG_FILENAME = "main_mq_configuration.json";

// RAII guard: writes a custom config JSON to the executable directory,
// restores the original on destruction.
class ConfigFileGuard
{
public:
	explicit ConfigFileGuard(const json& config_json)
	{
		exe_dir_ = get_exe_dir();
		config_path_ = fs::path(exe_dir_) / CONFIG_FILENAME;

		// Save original if it exists
		if (fs::exists(config_path_))
		{
			std::ifstream ifs(config_path_);
			std::ostringstream ss;
			ss << ifs.rdbuf();
			original_content_ = ss.str();
			has_original_ = true;
		}

		// Write custom config
		std::ofstream ofs(config_path_);
		ofs << config_json.dump(2);
		ofs.close();
	}

	~ConfigFileGuard()
	{
		if (has_original_)
		{
			std::ofstream ofs(config_path_);
			ofs << original_content_;
		}
		else
		{
			std::error_code ec;
			fs::remove(config_path_, ec);
		}
	}

	auto make_configurations(std::vector<std::string> arguments = {}) -> std::unique_ptr<Configurations>
	{
		std::string fake_exe = exe_dir_ + "/fake_exe";
		std::vector<char> exe_buf(fake_exe.begin(), fake_exe.end());
		exe_buf.push_back('\0');
		std::vector<char*> argv = { exe_buf.data() };
		for (auto& argument : arguments)
		{
			argv.push_back(argument.data());
		}

		ArgumentParser args(static_cast<int32_t>(argv.size()), argv.data());
		return std::make_unique<Configurations>(std::move(args));
	}

private:
	std::string exe_dir_;
	fs::path config_path_;
	std::string original_content_;
	bool has_original_ = false;
};

class ConfigurationsTest : public ::testing::Test
{
protected:
	void SetUp() override
	{
		init_test_logger();
	}

	// Returns what was logged about invalid values meanwhile.
	auto invalid_values(const std::function<void(void)>& action) -> std::vector<std::string>
	{
		std::vector<std::string> values;
		std::istringstream lines(records_of(action));
		for (std::string line; std::getline(lines, line);)
		{
			const auto record = json::parse(line);
			if (const auto text = record.value("message", ""); text.starts_with("Invalid "))
			{
				values.push_back(std::format("{}: {}", record.value("message_type", ""), text));
			}
		}
		return values;
	}
};

// =============================================================================
// DefaultValues
// =============================================================================

TEST_F(ConfigurationsTest, DefaultValues)
{
	// Empty JSON — Configurations uses built-in defaults
	ConfigFileGuard guard(json::object());
	auto cfg = guard.make_configurations();

	// General defaults
	EXPECT_EQ(cfg->schema_version(), "0.1");
	EXPECT_EQ(cfg->node_id(), "local-01");
	EXPECT_EQ(cfg->backend_type(), BackendType::SQLite);
	EXPECT_EQ(cfg->operation_mode(), OperationMode::MailboxSqlite);

	// Lease defaults
	EXPECT_EQ(cfg->lease_visibility_timeout_sec(), 30);
	EXPECT_EQ(cfg->lease_sweep_interval_ms(), 1000);

	// Policy defaults
	auto policy = cfg->policy_defaults();
	EXPECT_EQ(policy.visibility_timeout_sec, 30);
	EXPECT_EQ(policy.retry.limit, 5);
	EXPECT_EQ(policy.retry.backoff, "exponential");
	EXPECT_EQ(policy.retry.initial_delay_sec, 1);
	EXPECT_EQ(policy.retry.max_delay_sec, 60);
	EXPECT_TRUE(policy.dlq.enabled);
	EXPECT_EQ(policy.dlq.retention_days, 14);
	EXPECT_TRUE(policy.dlq.restart_ttl_on_reprocess);

	// Mailbox defaults
	auto mailbox = cfg->mailbox_config();
	EXPECT_EQ(mailbox.root, "./ipc");
	EXPECT_EQ(mailbox.requests_dir, "requests");
	EXPECT_EQ(mailbox.processing_dir, "processing");
	EXPECT_EQ(mailbox.responses_dir, "responses");
	EXPECT_EQ(mailbox.dead_dir, "dead");
	EXPECT_EQ(mailbox.stale_timeout_ms, 30000);
	EXPECT_EQ(mailbox.poll_interval_ms, 100);

	// SQLite defaults
	auto sqlite = cfg->sqlite_config();
	EXPECT_EQ(sqlite.db_path, "./data/yirangmq.db");
	EXPECT_EQ(sqlite.kv_table, "kv");
	EXPECT_EQ(sqlite.message_index_table, "msg_index");
	EXPECT_EQ(sqlite.busy_timeout_ms, 5000);
	EXPECT_EQ(sqlite.journal_mode, "WAL");
	EXPECT_EQ(sqlite.synchronous, "FULL");

	// FileSystem defaults
	auto fsc = cfg->filesystem_config();
	EXPECT_EQ(fsc.root, "./data/fs");
	EXPECT_EQ(fsc.inbox_dir, "inbox");
	EXPECT_EQ(fsc.processing_dir, "processing");
	EXPECT_EQ(fsc.archive_dir, "archive");
	EXPECT_EQ(fsc.dlq_dir, "dlq");
	EXPECT_EQ(fsc.meta_dir, "meta");

	// Queues should be empty (empty JSON has no "queues" array)
	EXPECT_TRUE(cfg->queues().empty());
}

// =============================================================================
// SchemaVersionParsing
// =============================================================================

TEST_F(ConfigurationsTest, SchemaVersionParsing)
{
	ConfigFileGuard guard(json({{"schemaVersion", "2.0"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->schema_version(), "2.0");
}

// =============================================================================
// NodeIdParsing
// =============================================================================

TEST_F(ConfigurationsTest, NodeIdParsing)
{
	ConfigFileGuard guard(json({{"nodeId", "edge-node-42"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->node_id(), "edge-node-42");
}

// =============================================================================
// BackendType parsing
// =============================================================================

TEST_F(ConfigurationsTest, BackendTypeSqlite)
{
	ConfigFileGuard guard(json({{"backend", "sqlite"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->backend_type(), BackendType::SQLite);
}

TEST_F(ConfigurationsTest, BackendTypeFileSystem)
{
	ConfigFileGuard guard(json({{"backend", "filesystem"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->backend_type(), BackendType::FileSystem);
}

TEST_F(ConfigurationsTest, BackendTypeFileSystemShortForm)
{
	ConfigFileGuard guard(json({{"backend", "fs"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->backend_type(), BackendType::FileSystem);
}

TEST_F(ConfigurationsTest, BackendTypeHybrid)
{
	ConfigFileGuard guard(json({{"backend", "hybrid"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->backend_type(), BackendType::Hybrid);
}

// TC-CFG-17: with another store than the intended one, waiting messages would not be found.
TEST_F(ConfigurationsTest, UnknownBackendStopsTheStart)
{
	using records = std::vector<std::string>;
	const auto expect = [](const json& file, const std::vector<std::string>& arguments, const records& errors) -> void
	{
		SCOPED_TRACE(file.dump() + (arguments.empty() ? "" : " " + arguments.back()));
		ConfigFileGuard guard(json({{"backend", file}}));
		EXPECT_EQ(guard.make_configurations(arguments)->startup_errors(), errors);
	};
	const auto in_file = [](const std::string& value) -> std::string { return std::format("invalid backend ({}), must be sqlite, filesystem, fs or hybrid", value); };
	const auto in_arguments = [](const std::string& value) -> std::string
	{
		return std::format("invalid --backend ({}), must be sqlite, filesystem or fs (hybrid can only be set in the configuration file)", value);
	};

	for (const json file : { json("FileSystem"), json(""), json(7), json(true), json(nullptr), json::array({ "sqlite" }) })
	{
		expect(file, {}, { in_file(file.is_string() ? file.get<std::string>() : file.dump()) });
	}
	expect("fs", { "--backend", "hybrid" }, { in_arguments("hybrid") });
	expect("hybrid", { "--backend", "SQLite" }, { in_arguments("SQLite") });
	expect("mysql", { "--backend", "redis" }, { in_file("mysql"), in_arguments("redis") });

	// A valid --backend does not make up for the file.
	expect("FileSystem", { "--backend", "fs" }, { in_file("FileSystem") });
	expect(7, { "--backend", "sqlite" }, { in_file("7") });

	for (const std::string backend : { "sqlite", "filesystem", "fs", "hybrid" })
	{
		expect(backend, {}, {});
	}
	for (const std::string backend : { "sqlite", "filesystem", "fs" })
	{
		expect("hybrid", { "--backend", backend }, {});
	}
	ConfigFileGuard guard(json::object());
	EXPECT_EQ(guard.make_configurations()->startup_errors(), records());
}

// TC-CFG-19: SQLite takes an unknown name without an error, and commits would then be less durable than intended.
TEST_F(ConfigurationsTest, UnknownPragmaStopsTheStart)
{
	using records = std::vector<std::string>;
	const auto make = [](const std::string& backend, const json& journal_mode, const json& synchronous,
						  const std::vector<std::string>& arguments = {}) -> std::unique_ptr<Configurations>
	{
		ConfigFileGuard guard(json({ { "backend", backend }, { "sqlite", { { "journalMode", journal_mode }, { "synchronous", synchronous } } } }));
		return guard.make_configurations(arguments);
	};
	const std::string journal_error = "invalid sqlite.journalMode (wall), must be one of DELETE, TRUNCATE, PERSIST, MEMORY, WAL, OFF";
	const std::string synchronous_error = "invalid sqlite.synchronous (FULLL), must be one of OFF, NORMAL, FULL, EXTRA";

	for (const std::string backend : { "sqlite", "hybrid" })
	{
		EXPECT_EQ(make(backend, "wall", "FULLL")->startup_errors(), (records{ journal_error, synchronous_error })) << backend;
		EXPECT_EQ(make(backend, nullptr, 3)->startup_errors(),
			(records{ "invalid sqlite.journalMode (null), must be one of DELETE, TRUNCATE, PERSIST, MEMORY, WAL, OFF",
				"invalid sqlite.synchronous (3), must be one of OFF, NORMAL, FULL, EXTRA" })) << backend;
		for (const std::string journal_mode : { "DELETE", "TRUNCATE", "PERSIST", "MEMORY", "WAL", "OFF" })
		{
			EXPECT_EQ(make(backend, journal_mode, "FULL")->startup_errors(), records()) << journal_mode;
		}
		for (const std::string synchronous : { "OFF", "NORMAL", "FULL", "EXTRA" })
		{
			EXPECT_EQ(make(backend, "WAL", synchronous)->startup_errors(), records()) << synchronous;
		}

		const auto lower_case = make(backend, "wal", "Extra");
		EXPECT_EQ(lower_case->startup_errors(), records());
		EXPECT_EQ(lower_case->backend_config().sqlite.journal_mode, "WAL");
		EXPECT_EQ(lower_case->backend_config().sqlite.synchronous, "EXTRA");

		const auto empty = make(backend, "", "");
		EXPECT_EQ(empty->startup_errors(), records());
		EXPECT_EQ(empty->sqlite_journal_mode() + empty->sqlite_synchronous(), "");
	}

	// The FileSystem store does not use them.
	EXPECT_EQ(make("filesystem", "wall", "FULLL")->startup_errors(), records());
	EXPECT_EQ(make("hybrid", "wall", "FULLL", { "--backend", "filesystem" })->startup_errors(), records());
	EXPECT_EQ(make("filesystem", "WAL", "FULLL", { "--backend", "sqlite" })->startup_errors(), records{ synchronous_error });
}

// TC-CFG-21: the daemon would ignore or misread these arguments and run with other settings than the intended ones.
TEST_F(ConfigurationsTest, WrongArgumentStopsTheStart)
{
	using records = std::vector<std::string>;
	ConfigFileGuard guard(json({ { "nodeId", "of-the-file" }, { "paths", { { "dataRoot", "/of/the/file" } } }, { "lease", { { "visibilityTimeoutSec", 120 } } } }));

	const std::string no_value = " requires a value that does not start with \"--\"";
	const std::string no_timeout = "--visibility-timeout must be an integer from -2147483648 to 2147483647: ";
	const std::string no_level = " must be an integer from 0 to 7: ";
	const std::string no_backend = ", must be sqlite, filesystem or fs (hybrid can only be set in the configuration file)";
	const std::vector<std::pair<records, std::string>> refused = {
		{ { "--bogus", "x" }, "Unknown option: --bogus" },
		{ { "--backend=filesystem" }, "Unknown option: --backend=filesystem" },
		{ { "--help" }, "Unknown option: --help" },
		{ { "--db-path" }, "--db-path" + no_value },
		{ { "--log-root", "--backend", "sqlite" }, "--log-root" + no_value },
		{ { "extra" }, "Unexpected argument: \"extra\"" },
		{ { "" }, "Unexpected argument: \"\"" },
		{ { "--visibility-timeout", "60s" }, no_timeout + "\"60s\"" },
		{ { "--write-console-log" }, "--write-console-log" + no_value },
		{ { "--write-console-log", "-1" }, "--write-console-log" + no_level + "\"-1\"" },
		{ { "--write-console-log", "8" }, "--write-console-log" + no_level + "\"8\"" },
		{ { "--write-console-log", "256" }, "--write-console-log" + no_level + "\"256\"" },
		{ { "--write-file-log", "8" }, "--write-file-log" + no_level + "\"8\"" },
		{ { "--backend", "hybrid" }, "invalid --backend (hybrid)" + no_backend },
		{ { "--backend", "redis" }, "invalid --backend (redis)" + no_backend },
	};
	for (const auto& [wrong, error] : refused)
	{
		SCOPED_TRACE(error);
		EXPECT_EQ(guard.make_configurations(wrong)->startup_errors(), records{ error });

		// Not even the valid ones are applied: with this console level, nobody would see the error.
		records arguments = { "--write-console-log", "0", "--node-id", "other", "--data-root", "/tmp/other", "--visibility-timeout", "60", "--write-file-log", "3" };
		arguments.insert(arguments.end(), wrong.begin(), wrong.end());
		const auto cfg = guard.make_configurations(arguments);
		EXPECT_EQ(cfg->startup_errors(), records{ error });
		EXPECT_EQ(cfg->write_console(), LogTypes::Information);
		EXPECT_EQ(cfg->write_file(), LogTypes::None);
		EXPECT_EQ(cfg->node_id(), "of-the-file");
		EXPECT_EQ(cfg->data_root(), "/of/the/file");
		EXPECT_EQ(cfg->lease_visibility_timeout_sec(), 120);
	}

	const auto cfg = guard.make_configurations({ "--backend", "fs", "--db-path", "/tmp/other.db", "--data-root", "/tmp/other", "--log-root", "/tmp/logs",
		"--node-id", "other", "--visibility-timeout", "60", "--write-console-log", "0", "--write-file-log", "7" });
	EXPECT_EQ(cfg->startup_errors(), records());
	EXPECT_EQ(cfg->backend_type(), BackendType::FileSystem);
	EXPECT_EQ(cfg->sqlite_db_path(), "/tmp/other.db");
	EXPECT_EQ(cfg->data_root(), "/tmp/other");
	EXPECT_EQ(cfg->log_root(), "/tmp/logs");
	EXPECT_EQ(cfg->node_id(), "other");
	EXPECT_EQ(cfg->lease_visibility_timeout_sec(), 60);
	EXPECT_EQ(cfg->write_console(), LogTypes::None);
	EXPECT_EQ(cfg->write_file(), LogTypes::Packet);

	for (const std::string timeout : { "0", "-5" })
	{
		const auto replaced = guard.make_configurations({ "--visibility-timeout", timeout });
		EXPECT_EQ(replaced->startup_errors(), records()) << timeout;
		EXPECT_EQ(replaced->lease_visibility_timeout_sec(), 30) << timeout;
	}
}

// =============================================================================
// OperationModeParsing
// =============================================================================

TEST_F(ConfigurationsTest, OperationModeMailboxSqlite)
{
	ConfigFileGuard guard(json({{"mode", "mailbox_sqlite"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->operation_mode(), OperationMode::MailboxSqlite);
}

TEST_F(ConfigurationsTest, OperationModeMailboxFileSystem)
{
	ConfigFileGuard guard(json({{"mode", "mailbox_fs"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->operation_mode(), OperationMode::MailboxFileSystem);
}

TEST_F(ConfigurationsTest, OperationModeMailboxFileSystemLong)
{
	ConfigFileGuard guard(json({{"mode", "mailbox_filesystem"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->operation_mode(), OperationMode::MailboxFileSystem);
}

TEST_F(ConfigurationsTest, OperationModeHybrid)
{
	ConfigFileGuard guard(json({{"mode", "hybrid"}}));
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->operation_mode(), OperationMode::Hybrid);
}

// =============================================================================
// PathsParsing
// =============================================================================

TEST_F(ConfigurationsTest, PathsParsing)
{
	json config = {
		{"paths", {
			{"dataRoot", "/opt/yirangmq/data"},
			{"logRoot", "/var/log/yirangmq"}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->data_root(), "/opt/yirangmq/data");
	EXPECT_EQ(cfg->log_root(), "/var/log/yirangmq");
}

// =============================================================================
// SqliteConfigParsing
// =============================================================================

TEST_F(ConfigurationsTest, SqliteConfigParsing)
{
	json config = {
		{"sqlite", {
			{"dbPath", "/tmp/custom.db"},
			{"kvTable", "custom_kv"},
			{"messageIndexTable", "custom_idx"},
			{"busyTimeoutMs", 10000},
			{"journalMode", "DELETE"},
			{"synchronous", "NORMAL"}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto sqlite = cfg->sqlite_config();

	EXPECT_EQ(sqlite.db_path, "/tmp/custom.db");
	EXPECT_EQ(sqlite.kv_table, "custom_kv");
	EXPECT_EQ(sqlite.message_index_table, "custom_idx");
	EXPECT_EQ(sqlite.busy_timeout_ms, 10000);
	EXPECT_EQ(sqlite.journal_mode, "DELETE");
	EXPECT_EQ(sqlite.synchronous, "NORMAL");
}

// =============================================================================
// Lock paths
// =============================================================================

TEST_F(ConfigurationsTest, LockPathsFollowTheBackend)
{
	for (const auto& [backend, store_lock] : {
		std::pair{ "sqlite", "/mnt/mq/mq.db.daemon.lock" },
		std::pair{ "hybrid", "/mnt/mq/mq.db.daemon.lock" },
		std::pair{ "filesystem", "/mnt/mq/fs/.lock" } })
	{
		ConfigFileGuard guard({
			{"backend", backend},
			{"sqlite", {{"dbPath", "/mnt/mq/mq.db"}}},
			{"filesystem", {{"root", "/mnt/mq/fs"}}},
			{"ipc", {{"root", "/run/mq"}}}
		});
		auto cfg = guard.make_configurations();
		EXPECT_EQ(cfg->store_lock_path(), store_lock) << backend;
		EXPECT_EQ(cfg->mailbox_lock_path(), "/run/mq/.lock") << backend;
	}
}

// =============================================================================
// FileSystemConfigParsing
// =============================================================================

TEST_F(ConfigurationsTest, FileSystemConfigParsing)
{
	json config = {
		{"filesystem", {
			{"root", "/mnt/storage/mq"},
			{"inboxDir", "incoming"},
			{"processingDir", "active"},
			{"archiveDir", "done"},
			{"dlqDir", "failed"},
			{"metaDir", "metadata"}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto fsc = cfg->filesystem_config();

	EXPECT_EQ(fsc.root, "/mnt/storage/mq");
	EXPECT_EQ(fsc.inbox_dir, "incoming");
	EXPECT_EQ(fsc.processing_dir, "active");
	EXPECT_EQ(fsc.archive_dir, "done");
	EXPECT_EQ(fsc.dlq_dir, "failed");
	EXPECT_EQ(fsc.meta_dir, "metadata");
}

// TC-CFG-18
TEST_F(ConfigurationsTest, MaxMessagesPerQueueParsing)
{
	using records = std::vector<std::string>;
	for (const auto& [filesystem, used, logged] : {
		std::tuple{ json::object(), 10000, records() },
		std::tuple{ json({ { "maxMessagesPerQueue", 5 } }), 5, records() },
		std::tuple{ json({ { "maxMessagesPerQueue", 0 } }), 0, records() },
		std::tuple{ json({ { "maxMessagesPerQueue", -1 } }), 10000,
			records{ "INFORMATION: Invalid filesystem.maxMessagesPerQueue (-1), using default 10000" } } })
	{
		ConfigFileGuard guard(json({ { "filesystem", filesystem } }));
		std::unique_ptr<Configurations> cfg;
		EXPECT_EQ(invalid_values([&]() -> void { cfg = guard.make_configurations(); }), logged) << filesystem;
		EXPECT_EQ(cfg->backend_config().filesystem.max_messages_per_queue, used) << filesystem;
	}
}

// =============================================================================
// MailboxConfigParsing
// =============================================================================

TEST_F(ConfigurationsTest, MailboxConfigParsing)
{
	json config = {
		{"ipc", {
			{"root", "/var/run/mq/ipc"},
			{"requestsDir", "req"},
			{"processingDir", "proc"},
			{"responsesDir", "resp"},
			{"deadDir", "dead_letters"},
			{"staleTimeoutMs", 60000},
			{"pollIntervalMs", 250}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto mailbox = cfg->mailbox_config();

	EXPECT_EQ(mailbox.root, "/var/run/mq/ipc");
	EXPECT_EQ(mailbox.requests_dir, "req");
	EXPECT_EQ(mailbox.processing_dir, "proc");
	EXPECT_EQ(mailbox.responses_dir, "resp");
	EXPECT_EQ(mailbox.dead_dir, "dead_letters");
	EXPECT_EQ(mailbox.stale_timeout_ms, 60000);
	EXPECT_EQ(mailbox.poll_interval_ms, 250);
}

TEST_F(ConfigurationsTest, ZeroMailboxTimingsUseDefaults)
{
	json config = {
		{ "ipc", {
			{ "staleTimeoutMs", 0 },
			{ "pollIntervalMs", 0 }
		} }
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto mailbox = cfg->mailbox_config();

	EXPECT_EQ(mailbox.stale_timeout_ms, 30000);
	EXPECT_EQ(mailbox.poll_interval_ms, 100);
}

TEST_F(ConfigurationsTest, NegativeMailboxTimingsUseDefaults)
{
	json config = {
		{ "ipc", {
			{ "staleTimeoutMs", -1000 },
			{ "pollIntervalMs", -1 }
		} }
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto mailbox = cfg->mailbox_config();

	EXPECT_EQ(mailbox.stale_timeout_ms, 30000);
	EXPECT_EQ(mailbox.poll_interval_ms, 100);
}

TEST_F(ConfigurationsTest, PositiveMailboxTimingsArePreserved)
{
	json config = {
		{ "ipc", {
			{ "staleTimeoutMs", 1 },
			{ "pollIntervalMs", 1 }
		} }
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto mailbox = cfg->mailbox_config();

	EXPECT_EQ(mailbox.stale_timeout_ms, 1);
	EXPECT_EQ(mailbox.poll_interval_ms, 1);
}

// 30 days in milliseconds need more than 32 bits.
TEST_F(ConfigurationsTest, DeadRetentionParsing)
{
	using records = std::vector<std::string>;
	for (const auto& [configured, used, logged] : {
		std::tuple{ int64_t{ 2592000000 }, int64_t{ 2592000000 }, records() },
		std::tuple{ int64_t{ 0 }, int64_t{ 0 }, records() },
		std::tuple{ int64_t{ -1 }, int64_t{ 86400000 }, records{ "INFORMATION: Invalid ipc.deadRetentionMs (-1), using default 86400000" } } })
	{
		ConfigFileGuard guard(json({ { "ipc", { { "deadRetentionMs", configured } } } }));
		std::unique_ptr<Configurations> cfg;
		EXPECT_EQ(invalid_values([&]() -> void { cfg = guard.make_configurations(); }), logged) << configured;
		EXPECT_EQ(cfg->mailbox_config().dead_retention_ms, used) << configured;
	}
}

// =============================================================================
// LeaseConfigParsing
// =============================================================================

TEST_F(ConfigurationsTest, LeaseConfigParsing)
{
	json config = {
		{"lease", {
			{"visibilityTimeoutSec", 120},
			{"sweepIntervalMs", 5000}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	EXPECT_EQ(cfg->lease_visibility_timeout_sec(), 120);
	EXPECT_EQ(cfg->lease_sweep_interval_ms(), 5000);
}

// TC-CFG-16
TEST_F(ConfigurationsTest, MailboxGetsTheVisibilityTimeoutOfTheDaemon)
{
	ConfigFileGuard default_guard(json::object());
	EXPECT_EQ(default_guard.make_configurations()->mailbox_config().visibility_timeout_sec, 30);
	EXPECT_EQ(default_guard.make_configurations({ "--visibility-timeout", "60" })->mailbox_config().visibility_timeout_sec, 60);

	// A policy is for registered queues only.
	ConfigFileGuard guard({
		{"lease", {{"visibilityTimeoutSec", 120}}},
		{"policyDefaults", {{"visibilityTimeoutSec", 45}}}
	});
	EXPECT_EQ(guard.make_configurations()->mailbox_config().visibility_timeout_sec, 120);
	EXPECT_EQ(guard.make_configurations({ "--visibility-timeout", "60" })->mailbox_config().visibility_timeout_sec, 60);
}

// =============================================================================
// PolicyDefaultsParsing
// =============================================================================

TEST_F(ConfigurationsTest, PolicyDefaultsParsing)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 60},
			{"retry", {
				{"limit", 10},
				{"backoff", "linear"},
				{"initialDelaySec", 2},
				{"maxDelaySec", 120}
			}},
			{"dlq", {
				{"enabled", false},
				{"queue", "system-dlq"},
				{"retentionDays", 30}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	EXPECT_EQ(policy.visibility_timeout_sec, 60);
	EXPECT_EQ(policy.retry.limit, 10);
	EXPECT_EQ(policy.retry.backoff, "linear");
	EXPECT_EQ(policy.retry.initial_delay_sec, 2);
	EXPECT_EQ(policy.retry.max_delay_sec, 120);
	EXPECT_FALSE(policy.dlq.enabled);
	EXPECT_EQ(policy.dlq.queue, "system-dlq");
	EXPECT_EQ(policy.dlq.retention_days, 30);
}

// =============================================================================
// QueuesParsing
// =============================================================================

TEST_F(ConfigurationsTest, QueuesParsing)
{
	json config = {
		{"queues", json::array({
			{
				{"name", "telemetry"},
				{"policy", {
					{"visibilityTimeoutSec", 45},
					{"retry", {
						{"limit", 3},
						{"backoff", "fixed"},
						{"initialDelaySec", 5},
						{"maxDelaySec", 5}
					}},
					{"dlq", {
						{"enabled", true},
						{"queue", "telemetry-dlq"},
						{"retentionDays", 7}
					}}
				}},
				{"messageSchema", {
					{"name", "telemetry-schema"},
					{"description", "Telemetry data schema"},
					{"rules", json::array({
						{{"field", "temp"}, {"type", "required"}},
						{{"field", "temp"}, {"type", "type"}, {"expectedType", "number"}}
					})}
				}}
			},
			{
				{"name", "commands"}
			}
		})}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto& queues = cfg->queues();

	ASSERT_EQ(queues.size(), 2u);

	// First queue: telemetry with custom policy and schema
	EXPECT_EQ(queues[0].name, "telemetry");
	EXPECT_EQ(queues[0].policy.visibility_timeout_sec, 45);
	EXPECT_EQ(queues[0].policy.retry.limit, 3);
	EXPECT_EQ(queues[0].policy.retry.backoff, "fixed");
	EXPECT_EQ(queues[0].policy.retry.initial_delay_sec, 5);
	EXPECT_EQ(queues[0].policy.retry.max_delay_sec, 5);
	EXPECT_TRUE(queues[0].policy.dlq.enabled);
	EXPECT_EQ(queues[0].policy.dlq.queue, "telemetry-dlq");
	EXPECT_EQ(queues[0].policy.dlq.retention_days, 7);

	// Schema should be present with 2 rules
	ASSERT_TRUE(queues[0].message_schema.has_value());
	EXPECT_EQ(queues[0].message_schema->name, "telemetry-schema");
	EXPECT_EQ(queues[0].message_schema->description, "Telemetry data schema");
	EXPECT_EQ(queues[0].message_schema->rules.size(), 2u);

	// Second queue: commands with defaults, no schema
	EXPECT_EQ(queues[1].name, "commands");
	EXPECT_FALSE(queues[1].message_schema.has_value());
}

// =============================================================================
// QueuePolicyInheritsTtlFromDefaults (Defect D-17)
// A queue policy that omits ttlSec must inherit policyDefaults.ttlSec, exactly as
// visibilityTimeout/retry/dlq do. Previously ttl_sec was not seeded from defaults,
// so such a queue silently fell back to 0 (TTL disabled) and grew unbounded.
// =============================================================================
TEST_F(ConfigurationsTest, QueuePolicyInheritsTtlFromDefaults)
{
	json config = {
		{"policyDefaults", {
			{"ttlSec", 3600}
		}},
		{"queues", json::array({
			{
				{"name", "inherits_ttl"},
				{"policy", {
					{"visibilityTimeoutSec", 20}
					// ttlSec intentionally omitted -> must inherit 3600 from defaults
				}}
			}
		})}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto& queues = cfg->queues();

	ASSERT_EQ(queues.size(), 1u);
	EXPECT_EQ(queues[0].policy.ttl_sec, 3600)
		<< "queue omitting ttlSec must inherit policyDefaults.ttlSec";
}

// TC-CFG-13
TEST_F(ConfigurationsTest, QueuePolicyInheritsRestartTtlFromDefaults)
{
	const auto load = [](const json& policy_defaults, const json& policy) -> bool
	{
		ConfigFileGuard guard({ { "policyDefaults", policy_defaults }, { "queues", json::array({ { { "name", "q" }, { "policy", policy } } }) } });
		return guard.make_configurations()->queues().at(0).policy.dlq.restart_ttl_on_reprocess;
	};
	const auto dlq = [](const json& value) -> json { return { { "dlq", { { "restartTtlOnReprocess", value } } } }; };

	EXPECT_TRUE(load(json::object(), json::object()));
	EXPECT_FALSE(load(dlq(false), json::object()));
	EXPECT_FALSE(load(dlq(false), { { "dlq", { { "enabled", true } } } }));
	EXPECT_TRUE(load(dlq(false), dlq(true)));
	EXPECT_FALSE(load(json::object(), dlq(false)));
	EXPECT_TRUE(load(json::object(), dlq("false")));
}

// =============================================================================
// ValidationRuleLoading - all 8 rule types
// =============================================================================

TEST_F(ConfigurationsTest, ValidationRuleLoading)
{
	json config = {
		{"queues", json::array({
			{
				{"name", "sensor-data"},
				{"messageSchema", {
					{"name", "sensor-schema"},
					{"description", "Full sensor data schema"},
					{"rules", json::array({
						{{"field", "sensor_id"}, {"type", "required"}},
						{{"field", "temp"}, {"type", "type"}, {"expectedType", "number"}},
						{{"field", "sensor_id"}, {"type", "minLength"}, {"value", 3}},
						{{"field", "sensor_id"}, {"type", "maxLength"}, {"value", 64}},
						{{"field", "temp"}, {"type", "minValue"}, {"value", -40.0}},
						{{"field", "temp"}, {"type", "maxValue"}, {"value", 125.0}},
						{{"field", "sensor_id"}, {"type", "pattern"}, {"value", "^[A-Z]{2}-[0-9]+$"}},
						{{"field", "status"}, {"type", "enum"}, {"values", json::array({"active", "inactive", "maintenance"})}}
					})}
				}}
			}
		})}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto& queues = cfg->queues();

	ASSERT_EQ(queues.size(), 1u);
	ASSERT_TRUE(queues[0].message_schema.has_value());

	auto& rules = queues[0].message_schema->rules;
	ASSERT_EQ(rules.size(), 8u);

	// required
	EXPECT_EQ(rules[0].field, "sensor_id");
	EXPECT_EQ(rules[0].type, ValidationRuleType::Required);

	// type
	EXPECT_EQ(rules[1].field, "temp");
	EXPECT_EQ(rules[1].type, ValidationRuleType::Type);
	EXPECT_EQ(rules[1].expected_type, "number");

	// minLength
	EXPECT_EQ(rules[2].field, "sensor_id");
	EXPECT_EQ(rules[2].type, ValidationRuleType::MinLength);
	EXPECT_EQ(rules[2].min_length, 3);

	// maxLength
	EXPECT_EQ(rules[3].field, "sensor_id");
	EXPECT_EQ(rules[3].type, ValidationRuleType::MaxLength);
	EXPECT_EQ(rules[3].max_length, 64);

	// minValue
	EXPECT_EQ(rules[4].field, "temp");
	EXPECT_EQ(rules[4].type, ValidationRuleType::MinValue);
	EXPECT_DOUBLE_EQ(rules[4].min_value, -40.0);

	// maxValue
	EXPECT_EQ(rules[5].field, "temp");
	EXPECT_EQ(rules[5].type, ValidationRuleType::MaxValue);
	EXPECT_DOUBLE_EQ(rules[5].max_value, 125.0);

	// pattern
	EXPECT_EQ(rules[6].field, "sensor_id");
	EXPECT_EQ(rules[6].type, ValidationRuleType::Pattern);
	EXPECT_EQ(rules[6].pattern, "^[A-Z]{2}-[0-9]+$");

	// enum
	EXPECT_EQ(rules[7].field, "status");
	EXPECT_EQ(rules[7].type, ValidationRuleType::Enum);
	ASSERT_EQ(rules[7].enum_values.size(), 3u);
	EXPECT_EQ(rules[7].enum_values[0], "active");
	EXPECT_EQ(rules[7].enum_values[1], "inactive");
	EXPECT_EQ(rules[7].enum_values[2], "maintenance");
}

// =============================================================================
// ValidationRuleUnknownType
// =============================================================================

TEST_F(ConfigurationsTest, ValidationRuleUnknownType)
{
	json config = {
		{"queues", json::array({
			{
				{"name", "test-queue"},
				{"messageSchema", {
					{"name", "test-schema"},
					{"description", "Schema with unknown rule type"},
					{"rules", json::array({
						{{"field", "data"}, {"type", "unknownValidator"}}
					})}
				}}
			}
		})}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto& queues = cfg->queues();

	ASSERT_EQ(queues.size(), 1u);

	// load_message_schema returns nullopt if no valid rules were loaded
	EXPECT_FALSE(queues[0].message_schema.has_value());
}

// =============================================================================
// PolicyValidation - negative and invalid values get corrected
// =============================================================================

TEST_F(ConfigurationsTest, PolicyValidationNegativeRetryLimit)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"retry", {
				{"limit", -5},
				{"backoff", "exponential"},
				{"initialDelaySec", 1},
				{"maxDelaySec", 60}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// Negative retry.limit should be corrected to 0
	EXPECT_EQ(policy.retry.limit, 0);
}

TEST_F(ConfigurationsTest, PolicyValidationInvalidBackoff)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"retry", {
				{"limit", 5},
				{"backoff", "random_invalid"},
				{"initialDelaySec", 1},
				{"maxDelaySec", 60}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// Invalid backoff should be corrected to "exponential"
	EXPECT_EQ(policy.retry.backoff, "exponential");
}

TEST_F(ConfigurationsTest, PolicyValidationMaxLessThanInitialDelay)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"retry", {
				{"limit", 5},
				{"backoff", "exponential"},
				{"initialDelaySec", 100},
				{"maxDelaySec", 10}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// max < initial should be swapped
	EXPECT_LE(policy.retry.initial_delay_sec, policy.retry.max_delay_sec);
	EXPECT_EQ(policy.retry.initial_delay_sec, 10);
	EXPECT_EQ(policy.retry.max_delay_sec, 100);
}

TEST_F(ConfigurationsTest, PolicyValidationNegativeVisibilityTimeout)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", -10},
			{"retry", {
				{"limit", 5},
				{"backoff", "exponential"},
				{"initialDelaySec", 1},
				{"maxDelaySec", 60}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// Negative visibility timeout should be corrected to 30
	EXPECT_EQ(policy.visibility_timeout_sec, 30);
}

TEST_F(ConfigurationsTest, PolicyValidationNegativeDlqRetention)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"retry", {
				{"limit", 5},
				{"backoff", "exponential"},
				{"initialDelaySec", 1},
				{"maxDelaySec", 60}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", -7}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// Negative dlq.retentionDays should be corrected to 14
	EXPECT_EQ(policy.dlq.retention_days, 14);
}

TEST_F(ConfigurationsTest, LeaseValidationNegativeValues)
{
	json config = {
		{"lease", {
			{"visibilityTimeoutSec", -1},
			{"sweepIntervalMs", -500}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();

	// Negative lease values should be corrected to defaults
	EXPECT_EQ(cfg->lease_visibility_timeout_sec(), 30);
	EXPECT_EQ(cfg->lease_sweep_interval_ms(), 1000);
}

// =============================================================================
// BackendConfig composition
// =============================================================================

TEST_F(ConfigurationsTest, BackendConfigComposition)
{
	json config = {
		{"backend", "hybrid"},
		{"sqlite", {
			{"dbPath", "/tmp/hybrid.db"},
			{"kvTable", "kv_store"},
			{"messageIndexTable", "idx"},
			{"busyTimeoutMs", 3000},
			{"journalMode", "WAL"},
			{"synchronous", "NORMAL"}
		}},
		{"filesystem", {
			{"root", "/tmp/payload"},
			{"inboxDir", "in"},
			{"processingDir", "proc"},
			{"archiveDir", "arch"},
			{"dlqDir", "dead"},
			{"metaDir", "meta"}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto bc = cfg->backend_config();

	EXPECT_EQ(bc.type, BackendType::Hybrid);
	EXPECT_EQ(bc.sqlite.db_path, "/tmp/hybrid.db");
	EXPECT_EQ(bc.sqlite.kv_table, "kv_store");
	EXPECT_EQ(bc.filesystem.root, "/tmp/payload");
	EXPECT_EQ(bc.filesystem.inbox_dir, "in");
}

// TC-CFG-14
TEST_F(ConfigurationsTest, FailedMessagesAreKeptBelowDataRoot)
{
	ConfigFileGuard default_guard(json::object());
	EXPECT_EQ(default_guard.make_configurations()->backend_config().failed_root, "./data/failed");

	ConfigFileGuard guard({ { "paths", { { "dataRoot", "/tmp/mq/" } } } });
	EXPECT_EQ(guard.make_configurations()->backend_config().failed_root, "/tmp/mq/failed");
	EXPECT_EQ(guard.make_configurations({ "--data-root", "/tmp/other" })->backend_config().failed_root, "/tmp/other/failed");
}

// =============================================================================
// QueueWithDefaultPolicy - queue without explicit policy inherits defaults
// =============================================================================

TEST_F(ConfigurationsTest, QueueWithDefaultPolicy)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 90},
			{"retry", {
				{"limit", 7},
				{"backoff", "linear"},
				{"initialDelaySec", 3},
				{"maxDelaySec", 90}
			}},
			{"dlq", {
				{"enabled", true},
				{"queue", "global-dlq"},
				{"retentionDays", 21}
			}}
		}},
		{"queues", json::array({
			{
				{"name", "events"}
			}
		})}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto& queues = cfg->queues();

	ASSERT_EQ(queues.size(), 1u);

	// Queue without explicit policy should inherit policyDefaults
	EXPECT_EQ(queues[0].policy.visibility_timeout_sec, 90);
	EXPECT_EQ(queues[0].policy.retry.limit, 7);
	EXPECT_EQ(queues[0].policy.retry.backoff, "linear");
	EXPECT_EQ(queues[0].policy.retry.initial_delay_sec, 3);
	EXPECT_EQ(queues[0].policy.retry.max_delay_sec, 90);
	EXPECT_TRUE(queues[0].policy.dlq.enabled);
	EXPECT_EQ(queues[0].policy.dlq.queue, "global-dlq");
	EXPECT_EQ(queues[0].policy.dlq.retention_days, 21);
}

// =============================================================================
// PolicyValidationNegativeInitialDelay
// =============================================================================

TEST_F(ConfigurationsTest, PolicyValidationNegativeInitialDelay)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"retry", {
				{"limit", 3},
				{"backoff", "exponential"},
				{"initialDelaySec", -5},
				{"maxDelaySec", 60}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// Negative initialDelaySec should be corrected to 1
	EXPECT_EQ(policy.retry.initial_delay_sec, 1);
}

// =============================================================================
// PolicyValidationNegativeMaxDelay
// =============================================================================

TEST_F(ConfigurationsTest, PolicyValidationNegativeMaxDelay)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"retry", {
				{"limit", 3},
				{"backoff", "exponential"},
				{"initialDelaySec", 1},
				{"maxDelaySec", -10}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// Negative maxDelaySec should be corrected to 60
	EXPECT_EQ(policy.retry.max_delay_sec, 60);
}

// =============================================================================
// TTL Configuration Tests
// =============================================================================

TEST_F(ConfigurationsTest, TTLSecDefaultZero)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"retry", {
				{"limit", 3},
				{"backoff", "exponential"},
				{"initialDelaySec", 1},
				{"maxDelaySec", 60}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// ttlSec not specified, should default to 0 (disabled)
	EXPECT_EQ(policy.ttl_sec, 0);
}

TEST_F(ConfigurationsTest, TTLSecParsedFromConfig)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"ttlSec", 3600},
			{"retry", {
				{"limit", 3},
				{"backoff", "exponential"},
				{"initialDelaySec", 1},
				{"maxDelaySec", 60}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	EXPECT_EQ(policy.ttl_sec, 3600);
}

TEST_F(ConfigurationsTest, TTLSecNegativeValidatesToZero)
{
	json config = {
		{"policyDefaults", {
			{"visibilityTimeoutSec", 30},
			{"ttlSec", -100},
			{"retry", {
				{"limit", 3},
				{"backoff", "exponential"},
				{"initialDelaySec", 1},
				{"maxDelaySec", 60}
			}},
			{"dlq", {
				{"enabled", true},
				{"retentionDays", 14}
			}}
		}}
	};

	ConfigFileGuard guard(config);
	auto cfg = guard.make_configurations();
	auto policy = cfg->policy_defaults();

	// Negative ttlSec should be corrected to 0 (disabled)
	EXPECT_EQ(policy.ttl_sec, 0);
}
