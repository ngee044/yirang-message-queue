#pragma once

#include "BackendAdapter.h"
#include "Logger.h"
#include "TempDir.h"

#include <filesystem>
#include <format>
#include <functional>
#include <string>
#include <vector>

#if defined(__APPLE__)
#include <mach-o/dyld.h>
#endif

inline auto get_exe_dir() -> std::string
{
#if defined(__APPLE__)
	char buffer[4096];
	uint32_t size = sizeof(buffer);
	if (_NSGetExecutablePath(buffer, &size) == 0)
	{
		return std::filesystem::canonical(buffer).parent_path().string();
	}
#elif defined(__linux__)
	return std::filesystem::read_symlink("/proc/self/exe").parent_path().string();
#endif
	return std::filesystem::current_path().string();
}

inline auto find_schema_path() -> std::string
{
	return (std::filesystem::path(get_exe_dir()) / "sqlite_schema.sql").string();
}

// Helper: create a MessageEnvelope for testing
inline auto make_envelope(
	const std::string& queue = "test-queue",
	const std::string& payload = R"({"data":"test"})",
	int32_t priority = 0,
	const std::string& target_consumer_id = ""
) -> MessageEnvelope
{
	static int counter = 0;
	counter++;

	MessageEnvelope envelope;
	envelope.message_id = std::format("msg-id-{}", counter);
	envelope.key = std::format("msg:{}:{}", queue, envelope.message_id);
	envelope.queue = queue;
	envelope.payload_json = payload;
	envelope.attributes_json = "{}";
	envelope.priority = priority;
	envelope.attempt = 0;
	envelope.created_at_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
		std::chrono::system_clock::now().time_since_epoch()
	).count();
	envelope.available_at_ms = envelope.created_at_ms;
	envelope.target_consumer_id = target_consumer_id;

	return envelope;
}

// Helper: create a SQLite BackendConfig pointing to a temp directory
inline auto make_sqlite_config(const std::string& temp_dir) -> BackendConfig
{
	BackendConfig config;
	config.type = BackendType::SQLite;
	config.failed_root = temp_dir + "/failed";
	config.sqlite.db_path = temp_dir + "/test.db";
	config.sqlite.kv_table = "kv";
	config.sqlite.message_index_table = "msg_index";
	config.sqlite.busy_timeout_ms = 5000;
	config.sqlite.journal_mode = "WAL";
	config.sqlite.synchronous = "NORMAL";
	return config;
}

// Helper: create a FileSystem BackendConfig pointing to a temp directory
inline auto make_fs_config(const std::string& temp_dir) -> BackendConfig
{
	BackendConfig config;
	config.type = BackendType::FileSystem;
	config.failed_root = temp_dir + "/failed";
	config.filesystem.root = temp_dir + "/fs";
	config.filesystem.inbox_dir = "inbox";
	config.filesystem.processing_dir = "processing";
	config.filesystem.archive_dir = "archive";
	config.filesystem.dlq_dir = "dlq";
	config.filesystem.meta_dir = "meta";
	return config;
}

// Helper: create a Hybrid BackendConfig pointing to a temp directory
inline auto make_hybrid_config(const std::string& temp_dir) -> BackendConfig
{
	BackendConfig config;
	config.type = BackendType::Hybrid;
	config.failed_root = temp_dir + "/failed";
	config.sqlite.db_path = temp_dir + "/hybrid.db";
	config.sqlite.kv_table = "kv";
	config.sqlite.message_index_table = "msg_index";
	config.sqlite.busy_timeout_ms = 5000;
	config.sqlite.journal_mode = "WAL";
	config.sqlite.synchronous = "NORMAL";
	config.filesystem.root = temp_dir + "/payload";
	config.filesystem.inbox_dir = "inbox";
	config.filesystem.processing_dir = "processing";
	config.filesystem.archive_dir = "archive";
	config.filesystem.dlq_dir = "dlq";
	config.filesystem.meta_dir = "meta";
	return config;
}

// Reading this file fails with EIO on Linux. Other systems do not have it, so a link to it leads nowhere there.
inline const std::filesystem::path unreadable_file = "/proc/self/mem";

// Helper: add a link to itself, whose status cannot be read. Folders are read in no particular order, so tests
// add eight of them in turn with eight files: a scan that stops at a link then misses a file.
inline auto add_unreadable_link(const std::filesystem::path& folder, int index) -> void
{
	const auto link = std::format("loop-{}.json", index);
	std::filesystem::create_symlink(link, folder / link);
}

// Helper: initialize logger for tests (silent mode)
inline auto init_test_logger() -> void
{
	static bool initialized = false;
	if (!initialized)
	{
		Utilities::Logger::handle().console_mode(Utilities::LogTypes::None);
		Utilities::Logger::handle().file_mode(Utilities::LogTypes::None);
		initialized = true;
	}
}

// Helper: return what was logged meanwhile. The logger is not running, so the records wait until it is started here.
inline auto records_of(const std::function<void(void)>& action) -> std::string
{
	TempDir log_root("test_records_");
	std::string records;
	auto& log = Utilities::Logger::handle();
	log.log_root(log_root.path());
	log.database_mode(true);
	log.set_notification_for_database(
		[&records](const std::string&, const std::vector<std::string>& messages) -> bool
		{
			for (const auto& message : messages)
			{
				records += message + "\n";
			}
			return true;
		});
	action();
	log.start("records");
	log.stop();
	log.set_notification_for_database(nullptr);
	log.database_mode(false);
	return records;
}
