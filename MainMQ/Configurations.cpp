#include "Configurations.h"

#include "Converter.h"
#include "File.h"
#include "Logger.h"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <filesystem>
#include <format>
#include <regex>
#include <set>

using json = nlohmann::json;

using namespace Utilities;

namespace
{
	auto is_valid_queue_name(const std::string& name) -> bool
	{
		if (name.empty() || name.length() > 256)
		{
			return false;
		}

		// Allow alphanumeric, hyphen, underscore
		return std::all_of(name.begin(), name.end(), [](char c) {
			return std::isalnum(c) || c == '-' || c == '_';
		});
	}

	auto is_valid_backoff_type(const std::string& backoff) -> bool
	{
		static const std::set<std::string> valid_types = { "exponential", "linear", "fixed" };
		return valid_types.find(backoff) != valid_types.end();
	}
}

		Configurations::Configurations(ArgumentParser&& arguments)
			: write_file_(LogTypes::None)
			, write_console_(LogTypes::Information)
			, root_path_("")
			, data_root_("./data")
			, log_root_("./logs")
			, schema_version_("0.1")
			, node_id_("local-01")
			, backend_type_(BackendType::SQLite)
			, operation_mode_(OperationMode::MailboxSqlite)
			, lease_visibility_timeout_sec_(30)
			, lease_sweep_interval_ms_(1000)
		{
			// SQLite defaults
			sqlite_config_.db_path = "./data/yirangmq.db";
			sqlite_config_.kv_table = "kv";
			sqlite_config_.message_index_table = "msg_index";
			sqlite_config_.busy_timeout_ms = 5000;
			sqlite_config_.journal_mode = "WAL";
			sqlite_config_.synchronous = "FULL";

			// FileSystem defaults
			filesystem_config_.root = "./data/fs";
			filesystem_config_.inbox_dir = "inbox";
			filesystem_config_.processing_dir = "processing";
			filesystem_config_.archive_dir = "archive";
			filesystem_config_.dlq_dir = "dlq";
			filesystem_config_.meta_dir = "meta";
			filesystem_config_.max_messages_per_queue = 10000;

			// IPC (Mailbox) defaults
			mailbox_config_.root = "./ipc";
			mailbox_config_.requests_dir = "requests";
			mailbox_config_.processing_dir = "processing";
			mailbox_config_.responses_dir = "responses";
			mailbox_config_.dead_dir = "dead";
			mailbox_config_.stale_timeout_ms = 30000;
			mailbox_config_.poll_interval_ms = 100;

			// Policy defaults
			policy_defaults_.visibility_timeout_sec = 30;
			policy_defaults_.ttl_sec = 0;
			policy_defaults_.retry.limit = 5;
			policy_defaults_.retry.backoff = "exponential";
			policy_defaults_.retry.initial_delay_sec = 1;
			policy_defaults_.retry.max_delay_sec = 60;
			policy_defaults_.dlq.enabled = true;
			policy_defaults_.dlq.queue = "";
			policy_defaults_.dlq.retention_days = 14;
			policy_defaults_.dlq.restart_ttl_on_reprocess = true;

			root_path_ = arguments.program_folder();

			load();
			parse(arguments);
			validate();
		}

		Configurations::~Configurations(void) {}

		auto Configurations::write_file() -> LogTypes { return write_file_; }
		auto Configurations::write_console() -> LogTypes { return write_console_; }

		auto Configurations::root_path() -> std::string { return root_path_; }
		auto Configurations::data_root() -> std::string { return data_root_; }
		auto Configurations::log_root() -> std::string { return log_root_; }

		auto Configurations::schema_version() -> std::string { return schema_version_; }
		auto Configurations::node_id() -> std::string { return node_id_; }
		auto Configurations::backend_type() -> BackendType { return backend_type_; }
		auto Configurations::operation_mode() -> OperationMode { return operation_mode_; }

		auto Configurations::mailbox_config() -> MailboxConfig
		{
			MailboxConfig config = mailbox_config_;
			config.visibility_timeout_sec = lease_visibility_timeout_sec_;
			return config;
		}

		auto Configurations::sqlite_config() -> SQLiteConfig { return sqlite_config_; }
		auto Configurations::sqlite_db_path() -> std::string { return sqlite_config_.db_path; }
		auto Configurations::sqlite_kv_table() -> std::string { return sqlite_config_.kv_table; }
		auto Configurations::sqlite_message_index_table() -> std::string { return sqlite_config_.message_index_table; }
		auto Configurations::sqlite_schema_path() -> std::string { return root_path_ + "sqlite_schema.sql"; }
		auto Configurations::sqlite_busy_timeout_ms() -> int32_t { return sqlite_config_.busy_timeout_ms; }
		auto Configurations::sqlite_journal_mode() -> std::string { return sqlite_config_.journal_mode; }
		auto Configurations::sqlite_synchronous() -> std::string { return sqlite_config_.synchronous; }

		auto Configurations::filesystem_config() -> FileSystemConfig { return filesystem_config_; }

		auto Configurations::lease_visibility_timeout_sec() -> int32_t { return lease_visibility_timeout_sec_; }
		auto Configurations::lease_sweep_interval_ms() -> int32_t { return lease_sweep_interval_ms_; }

		auto Configurations::policy_defaults() -> QueuePolicy { return policy_defaults_; }

		auto Configurations::queues() -> std::vector<QueueConfig>& { return queues_; }

		auto Configurations::backend_config() -> BackendConfig
		{
			BackendConfig config;
			config.type = backend_type_;
			config.sqlite = sqlite_config_;
			config.filesystem = filesystem_config_;
			config.failed_root = (std::filesystem::path(data_root_) / "failed").string();
			return config;
		}

		auto Configurations::startup_errors(void) -> const std::vector<std::string>& { return startup_errors_; }

		auto Configurations::store_lock_path(void) -> std::string
		{
			if (backend_type_ == BackendType::FileSystem)
			{
				return (std::filesystem::path(filesystem_config_.root) / ".lock").string();
			}
			// Not "<dbPath>.lock": where files cannot be locked, SQLite itself locks the database with a folder of that name.
			return sqlite_config_.db_path + ".daemon.lock";
		}

		auto Configurations::mailbox_lock_path(void) -> std::string
		{
			return (std::filesystem::path(mailbox_config_.root) / ".lock").string();
		}

		auto Configurations::load() -> void
		{
			std::filesystem::path path = root_path_ + "main_mq_configuration.json";
			std::error_code ec;
			if (!std::filesystem::exists(path, ec) && !ec)
			{
				Logger::handle().write(LogTypes::Error, std::format("Configuration file does not exist: {}", path.string()));
				return;
			}

			File source;
			auto open_result = source.open(path.string(), std::ios::in | std::ios::binary);
			if (!open_result)
			{
				Logger::handle().write(LogTypes::Error, open_result.error());
				return;
			}

			auto read_result = source.read_bytes();
			source.close();

			if (!read_result)
			{
				Logger::handle().write(LogTypes::Error, read_result.error());
				return;
			}

			try
			{
				json config = json::parse(Converter::to_string(read_result.value()));

				// Schema version
				if (config.contains("schemaVersion") && config["schemaVersion"].is_string())
				{
					schema_version_ = config["schemaVersion"].get<std::string>();
				}

				// Node ID
				if (config.contains("nodeId") && config["nodeId"].is_string())
				{
					node_id_ = config["nodeId"].get<std::string>();
				}

				// Backend type
				if (config.contains("backend"))
				{
					std::string backend = config["backend"].is_string() ? config["backend"].get<std::string>() : config["backend"].dump();
					if (backend == "sqlite")
					{
						backend_type_ = BackendType::SQLite;
					}
					else if (backend == "filesystem" || backend == "fs")
					{
						backend_type_ = BackendType::FileSystem;
					}
					else if (backend == "hybrid")
					{
						backend_type_ = BackendType::Hybrid;
					}
					else
					{
						startup_errors_.push_back(std::format("invalid backend ({}), must be sqlite, filesystem, fs or hybrid", backend));
					}
				}

				// Operation mode
				if (config.contains("mode") && config["mode"].is_string())
				{
					std::string mode = config["mode"].get<std::string>();
					if (mode == "mailbox_sqlite")
					{
						operation_mode_ = OperationMode::MailboxSqlite;
					}
					else if (mode == "mailbox_fs" || mode == "mailbox_filesystem")
					{
						operation_mode_ = OperationMode::MailboxFileSystem;
					}
					else if (mode == "hybrid")
					{
						operation_mode_ = OperationMode::Hybrid;
					}
				}

				// Paths
				if (config.contains("paths") && config["paths"].is_object())
				{
					auto& paths = config["paths"];
					if (paths.contains("dataRoot") && paths["dataRoot"].is_string())
					{
						data_root_ = paths["dataRoot"].get<std::string>();
					}
					if (paths.contains("logRoot") && paths["logRoot"].is_string())
					{
						log_root_ = paths["logRoot"].get<std::string>();
					}
				}

				// SQLite config
				if (config.contains("sqlite") && config["sqlite"].is_object())
				{
					auto& sqlite = config["sqlite"];
					if (sqlite.contains("dbPath") && sqlite["dbPath"].is_string())
					{
						sqlite_config_.db_path = sqlite["dbPath"].get<std::string>();
					}
					if (sqlite.contains("kvTable") && sqlite["kvTable"].is_string())
					{
						sqlite_config_.kv_table = sqlite["kvTable"].get<std::string>();
					}
					if (sqlite.contains("messageIndexTable") && sqlite["messageIndexTable"].is_string())
					{
						sqlite_config_.message_index_table = sqlite["messageIndexTable"].get<std::string>();
					}
					if (sqlite.contains("busyTimeoutMs") && sqlite["busyTimeoutMs"].is_number())
					{
						sqlite_config_.busy_timeout_ms = sqlite["busyTimeoutMs"].get<int32_t>();
					}
					if (sqlite.contains("journalMode"))
					{
						sqlite_config_.journal_mode = sqlite["journalMode"].is_string() ? sqlite["journalMode"].get<std::string>() : sqlite["journalMode"].dump();
					}
					if (sqlite.contains("synchronous"))
					{
						sqlite_config_.synchronous = sqlite["synchronous"].is_string() ? sqlite["synchronous"].get<std::string>() : sqlite["synchronous"].dump();
					}
				}

				// FileSystem config
				if (config.contains("filesystem") && config["filesystem"].is_object())
				{
					auto& fs = config["filesystem"];
					if (fs.contains("root") && fs["root"].is_string())
					{
						filesystem_config_.root = fs["root"].get<std::string>();
					}
					if (fs.contains("inboxDir") && fs["inboxDir"].is_string())
					{
						filesystem_config_.inbox_dir = fs["inboxDir"].get<std::string>();
					}
					if (fs.contains("processingDir") && fs["processingDir"].is_string())
					{
						filesystem_config_.processing_dir = fs["processingDir"].get<std::string>();
					}
					if (fs.contains("archiveDir") && fs["archiveDir"].is_string())
					{
						filesystem_config_.archive_dir = fs["archiveDir"].get<std::string>();
					}
					if (fs.contains("dlqDir") && fs["dlqDir"].is_string())
					{
						filesystem_config_.dlq_dir = fs["dlqDir"].get<std::string>();
					}
					if (fs.contains("metaDir") && fs["metaDir"].is_string())
					{
						filesystem_config_.meta_dir = fs["metaDir"].get<std::string>();
					}
					if (fs.contains("maxMessagesPerQueue") && fs["maxMessagesPerQueue"].is_number())
					{
						filesystem_config_.max_messages_per_queue = fs["maxMessagesPerQueue"].get<int64_t>();
					}
				}

				// IPC (Mailbox) config
				if (config.contains("ipc") && config["ipc"].is_object())
				{
					auto& ipc = config["ipc"];
					if (ipc.contains("root") && ipc["root"].is_string())
					{
						mailbox_config_.root = ipc["root"].get<std::string>();
					}
					if (ipc.contains("requestsDir") && ipc["requestsDir"].is_string())
					{
						mailbox_config_.requests_dir = ipc["requestsDir"].get<std::string>();
					}
					if (ipc.contains("processingDir") && ipc["processingDir"].is_string())
					{
						mailbox_config_.processing_dir = ipc["processingDir"].get<std::string>();
					}
					if (ipc.contains("responsesDir") && ipc["responsesDir"].is_string())
					{
						mailbox_config_.responses_dir = ipc["responsesDir"].get<std::string>();
					}
					if (ipc.contains("deadDir") && ipc["deadDir"].is_string())
					{
						mailbox_config_.dead_dir = ipc["deadDir"].get<std::string>();
					}
					if (ipc.contains("staleTimeoutMs") && ipc["staleTimeoutMs"].is_number())
					{
						mailbox_config_.stale_timeout_ms = ipc["staleTimeoutMs"].get<int32_t>();
					}
					if (ipc.contains("pollIntervalMs") && ipc["pollIntervalMs"].is_number())
					{
						mailbox_config_.poll_interval_ms = ipc["pollIntervalMs"].get<int32_t>();
					}
					if (ipc.contains("deadRetentionMs") && ipc["deadRetentionMs"].is_number())
					{
						mailbox_config_.dead_retention_ms = ipc["deadRetentionMs"].get<int64_t>();
					}
					if (ipc.contains("useFolderWatcher") && ipc["useFolderWatcher"].is_boolean())
					{
						mailbox_config_.use_folder_watcher = ipc["useFolderWatcher"].get<bool>();
					}
				}

				// Lease config
				if (config.contains("lease") && config["lease"].is_object())
				{
					auto& lease = config["lease"];
					if (lease.contains("visibilityTimeoutSec") && lease["visibilityTimeoutSec"].is_number())
					{
						lease_visibility_timeout_sec_ = lease["visibilityTimeoutSec"].get<int32_t>();
					}
					if (lease.contains("sweepIntervalMs") && lease["sweepIntervalMs"].is_number())
					{
						lease_sweep_interval_ms_ = lease["sweepIntervalMs"].get<int32_t>();
					}
				}

				// Policy defaults
				if (config.contains("policyDefaults") && config["policyDefaults"].is_object())
				{
					policy_defaults_ = load_queue_policy(&config["policyDefaults"]);
				}

				// Queues
				if (config.contains("queues") && config["queues"].is_array())
				{
					queues_.clear();
					for (auto& queue_json : config["queues"])
					{
						QueueConfig queue_config;
						if (queue_json.contains("name") && queue_json["name"].is_string())
						{
							queue_config.name = queue_json["name"].get<std::string>();
						}
						if (queue_json.contains("policy") && queue_json["policy"].is_object())
						{
							queue_config.policy = load_queue_policy(&queue_json["policy"]);
						}
						else
						{
							queue_config.policy = policy_defaults_;
						}
						if (queue_json.contains("messageSchema") && queue_json["messageSchema"].is_object())
						{
							queue_config.message_schema = load_message_schema(&queue_json["messageSchema"]);
						}
						queues_.push_back(queue_config);
					}
				}
			}
			catch (const json::exception& e)
			{
				Logger::handle().write(LogTypes::Error, std::format("JSON parse error: {}", e.what()));
			}
		}

		auto Configurations::parse(ArgumentParser& arguments) -> void
		{
			const auto valid = ArgumentParser::validate(arguments.given_arguments(), { "--backend", "--db-path", "--data-root", "--log-root", "--node-id" },
				{ { "--visibility-timeout", { INT32_MIN, INT32_MAX } }, { "--write-console-log", { 0, 7 } }, { "--write-file-log", { 0, 7 } } }, {});
			if (!valid)
			{
				// Apply none of them: a --write-console-log without its value would be read as 0 and hide this error.
				startup_errors_.push_back(valid.error());
				return;
			}

			// Must stay the first option: if it is wrong, none of the others may be applied.
			auto string_target = arguments.to_string("--backend");
			if (string_target != std::nullopt)
			{
				if (string_target.value() == "sqlite")
				{
					backend_type_ = BackendType::SQLite;
				}
				else if (string_target.value() == "filesystem" || string_target.value() == "fs")
				{
					backend_type_ = BackendType::FileSystem;
				}
				else
				{
					startup_errors_.push_back(std::format(
						"invalid --backend ({}), must be sqlite, filesystem or fs (hybrid can only be set in the configuration file)", string_target.value()));
					return;
				}
			}

			string_target = arguments.to_string("--db-path");
			if (string_target != std::nullopt)
			{
				sqlite_config_.db_path = string_target.value();
			}

			string_target = arguments.to_string("--data-root");
			if (string_target != std::nullopt)
			{
				data_root_ = string_target.value();
			}

			string_target = arguments.to_string("--log-root");
			if (string_target != std::nullopt)
			{
				log_root_ = string_target.value();
			}

			string_target = arguments.to_string("--node-id");
			if (string_target != std::nullopt)
			{
				node_id_ = string_target.value();
			}

			auto int_target = arguments.to_int("--visibility-timeout");
			if (int_target != std::nullopt)
			{
				lease_visibility_timeout_sec_ = int_target.value();
			}

			int_target = arguments.to_int("--write-console-log");
			if (int_target != std::nullopt)
			{
				write_console_ = static_cast<LogTypes>(int_target.value());
			}

			int_target = arguments.to_int("--write-file-log");
			if (int_target != std::nullopt)
			{
				write_file_ = static_cast<LogTypes>(int_target.value());
			}
		}

		auto Configurations::load_retry_policy(const void* json_obj) -> RetryPolicy
		{
			RetryPolicy policy;
			policy.limit = policy_defaults_.retry.limit;
			policy.backoff = policy_defaults_.retry.backoff;
			policy.initial_delay_sec = policy_defaults_.retry.initial_delay_sec;
			policy.max_delay_sec = policy_defaults_.retry.max_delay_sec;

			const json& obj = *static_cast<const json*>(json_obj);

			if (obj.contains("limit") && obj["limit"].is_number())
			{
				policy.limit = obj["limit"].get<int32_t>();
			}
			if (obj.contains("backoff") && obj["backoff"].is_string())
			{
				policy.backoff = obj["backoff"].get<std::string>();
			}
			if (obj.contains("initialDelaySec") && obj["initialDelaySec"].is_number())
			{
				policy.initial_delay_sec = obj["initialDelaySec"].get<int32_t>();
			}
			if (obj.contains("maxDelaySec") && obj["maxDelaySec"].is_number())
			{
				policy.max_delay_sec = obj["maxDelaySec"].get<int32_t>();
			}

			return policy;
		}

		auto Configurations::load_dlq_policy(const void* json_obj) -> DlqPolicy
		{
			DlqPolicy policy;
			policy.enabled = policy_defaults_.dlq.enabled;
			policy.queue = policy_defaults_.dlq.queue;
			policy.retention_days = policy_defaults_.dlq.retention_days;
			policy.restart_ttl_on_reprocess = policy_defaults_.dlq.restart_ttl_on_reprocess;

			const json& obj = *static_cast<const json*>(json_obj);

			if (obj.contains("enabled") && obj["enabled"].is_boolean())
			{
				policy.enabled = obj["enabled"].get<bool>();
			}
			if (obj.contains("queue") && obj["queue"].is_string())
			{
				policy.queue = obj["queue"].get<std::string>();
			}
			if (obj.contains("retentionDays") && obj["retentionDays"].is_number())
			{
				policy.retention_days = obj["retentionDays"].get<int32_t>();
			}

			if (obj.contains("restartTtlOnReprocess") && obj["restartTtlOnReprocess"].is_boolean())
			{
				policy.restart_ttl_on_reprocess = obj["restartTtlOnReprocess"].get<bool>();
			}

			return policy;
		}

		auto Configurations::load_queue_policy(const void* json_obj) -> QueuePolicy
		{
			QueuePolicy policy;
			policy.visibility_timeout_sec = policy_defaults_.visibility_timeout_sec;
			policy.ttl_sec = policy_defaults_.ttl_sec;

			const json& obj = *static_cast<const json*>(json_obj);

			if (obj.contains("visibilityTimeoutSec") && obj["visibilityTimeoutSec"].is_number())
			{
				policy.visibility_timeout_sec = obj["visibilityTimeoutSec"].get<int32_t>();
			}
			if (obj.contains("ttlSec") && obj["ttlSec"].is_number())
			{
				policy.ttl_sec = obj["ttlSec"].get<int32_t>();
			}
			if (obj.contains("retry") && obj["retry"].is_object())
			{
				policy.retry = load_retry_policy(&obj["retry"]);
			}
			else
			{
				policy.retry = policy_defaults_.retry;
			}
			if (obj.contains("dlq") && obj["dlq"].is_object())
			{
				policy.dlq = load_dlq_policy(&obj["dlq"]);
			}
			else
			{
				policy.dlq = policy_defaults_.dlq;
			}

			return policy;
		}

		auto Configurations::validate() -> void
		{
			if (backend_type_ != BackendType::FileSystem)
			{
				validate_pragma(sqlite_config_.journal_mode, "sqlite.journalMode", { "DELETE", "TRUNCATE", "PERSIST", "MEMORY", "WAL", "OFF" });
				validate_pragma(sqlite_config_.synchronous, "sqlite.synchronous", { "OFF", "NORMAL", "FULL", "EXTRA" });
			}

			if (mailbox_config_.poll_interval_ms <= 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("Invalid ipc.pollIntervalMs ({}), using default 100", mailbox_config_.poll_interval_ms));
				mailbox_config_.poll_interval_ms = 100;
			}

			if (mailbox_config_.stale_timeout_ms <= 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("Invalid ipc.staleTimeoutMs ({}), using default 30000", mailbox_config_.stale_timeout_ms));
				mailbox_config_.stale_timeout_ms = 30000;
			}

			if (mailbox_config_.dead_retention_ms < 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("Invalid ipc.deadRetentionMs ({}), using default 86400000", mailbox_config_.dead_retention_ms));
				mailbox_config_.dead_retention_ms = 86400000;
			}

			if (filesystem_config_.max_messages_per_queue < 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("Invalid filesystem.maxMessagesPerQueue ({}), using default 10000", filesystem_config_.max_messages_per_queue));
				filesystem_config_.max_messages_per_queue = 10000;
			}

			// Validate lease timeouts
			if (lease_visibility_timeout_sec_ <= 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("Invalid lease.visibilityTimeoutSec ({}), using default 30", lease_visibility_timeout_sec_));
				lease_visibility_timeout_sec_ = 30;
			}

			if (lease_sweep_interval_ms_ <= 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("Invalid lease.sweepIntervalMs ({}), using default 1000", lease_sweep_interval_ms_));
				lease_sweep_interval_ms_ = 1000;
			}

			// Validate policy defaults
			validate_queue_policy(policy_defaults_, "policyDefaults");

			// Validate queues
			std::set<std::string> seen_names;
			decltype(queues_) valid_queues;
			for (auto& queue : queues_)
			{
				if (!is_valid_queue_name(queue.name))
				{
					Logger::handle().write(LogTypes::Error,
						std::format("Rejecting queue with invalid name '{}': must be 1-256 alphanumeric/hyphen/underscore characters", queue.name));
					continue;
				}

				if (seen_names.find(queue.name) != seen_names.end())
				{
					Logger::handle().write(LogTypes::Error,
						std::format("Rejecting duplicate queue name: {}", queue.name));
					continue;
				}
				seen_names.insert(queue.name);

				validate_queue_policy(queue.policy, std::format("queue '{}'", queue.name));
				valid_queues.push_back(queue);
			}
			queues_ = std::move(valid_queues);
		}

		auto Configurations::validate_retry_policy(RetryPolicy& policy, const std::string& context) -> void
		{
			if (policy.limit < 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("{}: retry.limit ({}) must be >= 0, using 0", context, policy.limit));
				policy.limit = 0;
			}

			if (!is_valid_backoff_type(policy.backoff))
			{
				Logger::handle().write(LogTypes::Information,
					std::format("{}: invalid retry.backoff '{}', using 'exponential'", context, policy.backoff));
				policy.backoff = "exponential";
			}

			if (policy.initial_delay_sec <= 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("{}: retry.initialDelaySec ({}) must be > 0, using 1", context, policy.initial_delay_sec));
				policy.initial_delay_sec = 1;
			}

			if (policy.max_delay_sec <= 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("{}: retry.maxDelaySec ({}) must be > 0, using 60", context, policy.max_delay_sec));
				policy.max_delay_sec = 60;
			}

			if (policy.max_delay_sec < policy.initial_delay_sec)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("{}: retry.maxDelaySec ({}) < initialDelaySec ({}), swapping values",
						context, policy.max_delay_sec, policy.initial_delay_sec));
				std::swap(policy.max_delay_sec, policy.initial_delay_sec);
			}
		}

		auto Configurations::validate_queue_policy(QueuePolicy& policy, const std::string& context) -> void
		{
			if (policy.visibility_timeout_sec <= 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("{}: visibilityTimeoutSec ({}) must be > 0, using 30", context, policy.visibility_timeout_sec));
				policy.visibility_timeout_sec = 30;
			}

			if (policy.ttl_sec < 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("{}: ttlSec ({}) must be >= 0, using 0 (disabled)", context, policy.ttl_sec));
				policy.ttl_sec = 0;
			}

			validate_retry_policy(policy.retry, context);

			if (policy.dlq.retention_days <= 0)
			{
				Logger::handle().write(LogTypes::Information,
					std::format("{}: dlq.retentionDays ({}) must be > 0, using 14", context, policy.dlq.retention_days));
				policy.dlq.retention_days = 14;
			}
		}

		auto Configurations::validate_pragma(std::string& value, const std::string& name, const std::vector<std::string>& accepted) -> void
		{
			std::string pragma = value;
			std::transform(pragma.begin(), pragma.end(), pragma.begin(), ::toupper);
			if (!pragma.empty() && std::find(accepted.begin(), accepted.end(), pragma) == accepted.end())
			{
				// SQLite reports no error: it keeps the journal mode that the database has, or lowers synchronous to NORMAL.
				std::string names;
				for (const auto& accepted_name : accepted)
				{
					names += names.empty() ? accepted_name : ", " + accepted_name;
				}
				startup_errors_.push_back(std::format("invalid {} ({}), must be one of {}", name, value, names));
				return;
			}

			// The SQLite store only knows them in upper case.
			value = pragma;
		}

		auto Configurations::load_message_schema(const void* json_obj) -> std::optional<MessageSchema>
		{
			const json& obj = *static_cast<const json*>(json_obj);

			MessageSchema schema;

			if (obj.contains("name") && obj["name"].is_string())
			{
				schema.name = obj["name"].get<std::string>();
			}

			if (obj.contains("description") && obj["description"].is_string())
			{
				schema.description = obj["description"].get<std::string>();
			}

			if (obj.contains("rules") && obj["rules"].is_array())
			{
				for (const auto& rule_json : obj["rules"])
				{
					auto rule_opt = load_validation_rule(&rule_json);
					if (rule_opt.has_value())
					{
						schema.rules.push_back(rule_opt.value());
					}
					else
					{
						// Don't silently drop a misconfigured rule — the operator must know a
						// validation they configured is not active. (D-20)
						Logger::handle().write(LogTypes::Error,
							std::format("Dropped invalid validation rule in schema '{}' (check field/type/value keys)", schema.name));
					}
				}
			}

			if (schema.rules.empty())
			{
				return std::nullopt;
			}

			return schema;
		}

		auto Configurations::load_validation_rule(const void* json_obj) -> std::optional<ValidationRule>
		{
			const json& obj = *static_cast<const json*>(json_obj);

			if (!obj.contains("field") || !obj["field"].is_string())
			{
				return std::nullopt;
			}

			if (!obj.contains("type") || !obj["type"].is_string())
			{
				return std::nullopt;
			}

			std::string field = obj["field"].get<std::string>();
			std::string type_str = obj["type"].get<std::string>();
			std::string error_msg = obj.value("errorMessage", "");

			ValidationRule rule;
			rule.field = field;
			rule.error_message = error_msg;

			if (type_str == "required")
			{
				rule.type = ValidationRuleType::Required;
			}
			else if (type_str == "type")
			{
				rule.type = ValidationRuleType::Type;
				if (obj.contains("expectedType") && obj["expectedType"].is_string())
				{
					rule.expected_type = obj["expectedType"].get<std::string>();
				}
				else
				{
					return std::nullopt;
				}
			}
			else if (type_str == "minLength")
			{
				rule.type = ValidationRuleType::MinLength;
				if (obj.contains("value") && obj["value"].is_number())
				{
					rule.min_length = obj["value"].get<int64_t>();
				}
				else
				{
					return std::nullopt;
				}
			}
			else if (type_str == "maxLength")
			{
				rule.type = ValidationRuleType::MaxLength;
				if (obj.contains("value") && obj["value"].is_number())
				{
					rule.max_length = obj["value"].get<int64_t>();
				}
				else
				{
					return std::nullopt;
				}
			}
			else if (type_str == "minValue")
			{
				rule.type = ValidationRuleType::MinValue;
				if (obj.contains("value") && obj["value"].is_number())
				{
					rule.min_value = obj["value"].get<double>();
				}
				else
				{
					return std::nullopt;
				}
			}
			else if (type_str == "maxValue")
			{
				rule.type = ValidationRuleType::MaxValue;
				if (obj.contains("value") && obj["value"].is_number())
				{
					rule.max_value = obj["value"].get<double>();
				}
				else
				{
					return std::nullopt;
				}
			}
			else if (type_str == "pattern")
			{
				rule.type = ValidationRuleType::Pattern;
				if (obj.contains("value") && obj["value"].is_string())
				{
					rule.pattern = obj["value"].get<std::string>();
					try
					{
						std::regex test_compile(rule.pattern);
					}
					catch (const std::regex_error& e)
					{
						Logger::handle().write(LogTypes::Information,
							std::format("invalid regex pattern '{}' for field '{}': {}",
								rule.pattern, field, e.what()));
						return std::nullopt;
					}
				}
				else
				{
					return std::nullopt;
				}
			}
			else if (type_str == "enum")
			{
				rule.type = ValidationRuleType::Enum;
				if (obj.contains("values") && obj["values"].is_array())
				{
					for (const auto& val : obj["values"])
					{
						if (val.is_string())
						{
							rule.enum_values.push_back(val.get<std::string>());
						}
					}
					if (rule.enum_values.empty())
					{
						return std::nullopt;
					}
				}
				else
				{
					return std::nullopt;
				}
			}
			else if (type_str == "custom")
			{
				rule.type = ValidationRuleType::Custom;
				if (obj.contains("validator") && obj["validator"].is_string())
				{
					rule.custom_validator_name = obj["validator"].get<std::string>();
				}
				else
				{
					Logger::handle().write(LogTypes::Information,
						std::format("custom rule for field '{}' missing 'validator' name", field));
					return std::nullopt;
				}
			}
			else
			{
				Logger::handle().write(LogTypes::Information,
					std::format("unknown validation rule type '{}' for field '{}'", type_str, field));
				return std::nullopt;
			}

			return rule;
		}
