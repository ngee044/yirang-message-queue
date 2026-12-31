#include "Configurations.h"
#include "FileLock.h"
#include "FileSystemAdapter.h"
#include "HybridAdapter.h"
#include "Logger.h"
#include "MailboxHandler.h"
#include "QueueManager.h"
#include "SQLiteAdapter.h"

#include <atomic>
#include <csignal>
#include <expected>
#include <filesystem>
#include <format>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#ifndef _WIN32
#include <pthread.h>
#endif

using namespace Utilities;

auto lock_for_this_daemon(FileLock& lock, const std::string& path) -> std::expected<void, std::string>;
auto fail_to_start(const std::vector<std::string>& reasons) -> int;
auto create_backend_adapter(Configurations& config) -> std::tuple<std::shared_ptr<BackendAdapter>, std::optional<std::string>>;

std::shared_ptr<Configurations> configurations_ = nullptr;
std::shared_ptr<QueueManager> queue_manager_ = nullptr;
std::shared_ptr<MailboxHandler> mailbox_handler_ = nullptr;

auto main(int argc, char* argv[]) -> int
{
#ifdef _WIN32
	static std::atomic_flag shutdown_requested = ATOMIC_FLAG_INIT;
	const auto request_shutdown = [](int) { shutdown_requested.test_and_set(); };
	std::signal(SIGINT, request_shutdown);
	std::signal(SIGTERM, request_shutdown);
#else
	// The logger and workers inherit this mask. Keep later signals blocked through shutdown.
	sigset_t stop_signals;
	sigemptyset(&stop_signals);
	sigaddset(&stop_signals, SIGINT);
	sigaddset(&stop_signals, SIGTERM);
	if (const auto error = pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr); error != 0)
	{
		std::cerr << std::format("Failed to block shutdown signals: {}\n", error);
		return 1;
	}
	// A background process can inherit an ignored SIGINT from the shell.
	std::signal(SIGINT, SIG_DFL);
	std::signal(SIGTERM, SIG_DFL);
	// The program that reads the log may end first, as in "MainMQ | tee". That must not end the daemon.
	signal(SIGPIPE, SIG_IGN);
#endif

	configurations_ = std::make_shared<Configurations>(ArgumentParser(argc, argv));

	// Setup Logger from configurations
	Logger::handle().file_mode(configurations_->write_file());
	Logger::handle().console_mode(configurations_->write_console());
	Logger::handle().log_root(configurations_->log_root());
	Logger::handle().start("MainMQ");

	Logger::handle().write(LogTypes::Information, "Yi-Rang MQ starting...");

	// Before the store and the lock files are made. With another store than the intended one, the messages that are waiting
	// would not be found and new ones would go to the wrong place.
	if (!configurations_->startup_errors().empty())
	{
		std::vector<std::string> reasons;
		for (const auto& startup_error : configurations_->startup_errors())
		{
			reasons.push_back(std::format("Failed to start: {}", startup_error));
		}
		return fail_to_start(reasons);
	}

	Logger::handle().write(LogTypes::Information, std::format("Backend: {}",
		configurations_->backend_type() == BackendType::SQLite ? "SQLite" :
		configurations_->backend_type() == BackendType::FileSystem ? "FileSystem" : "Hybrid"));
	Logger::handle().write(LogTypes::Information, std::format("Node ID: {}", configurations_->node_id()));

	// Two daemons on one store or one mailbox would take each other's messages or requests. Opening the store can
	// already do that, so lock both first. The locks outlive the adapter and the handlers.
	FileLock store_lock;
	FileLock mailbox_lock;
	const auto store_lock_path = configurations_->store_lock_path();
	const auto mailbox_lock_path = configurations_->mailbox_lock_path();

	// A FileSystem store may share the folder of the mailbox. A second lock on the same file would be refused.
	std::error_code ec;
	auto locked = lock_for_this_daemon(store_lock, store_lock_path);
	if (locked && !std::filesystem::equivalent(store_lock_path, mailbox_lock_path, ec))
	{
		locked = lock_for_this_daemon(mailbox_lock, mailbox_lock_path);
	}
	if (!locked)
	{
		return fail_to_start({ locked.error() });
	}

	// Initialize backend adapter using factory
	auto [adapter, factory_error] = create_backend_adapter(*configurations_);
	if (!adapter)
	{
		return fail_to_start({ std::format("Failed to create backend adapter: {}", factory_error.value_or("unknown error")) });
	}

	auto [opened, open_error] = adapter->open(configurations_->backend_config());
	if (!opened)
	{
		return fail_to_start({ std::format("Failed to initialize backend: {}", open_error.value_or("unknown error")) });
	}

	Logger::handle().write(LogTypes::Information, "Backend initialized successfully");

	// Initialize QueueManager
	QueueManagerConfig mgr_config;
	mgr_config.lease_sweep_interval_ms = configurations_->lease_sweep_interval_ms();
	mgr_config.retry_sweep_interval_ms = 1000; // Default 1s

	queue_manager_ = std::make_shared<QueueManager>(adapter, mgr_config);

	// Register queues with manager
	for (auto& queue_config : configurations_->queues())
	{
		queue_manager_->register_queue(queue_config.name, queue_config.policy);
	}

	// Start QueueManager
	auto [started, start_error] = queue_manager_->start();
	if (!started)
	{
		return fail_to_start({ std::format("Failed to start QueueManager: {}", start_error.value_or("unknown error")) });
	}

	// Initialize and start MailboxHandler
	mailbox_handler_ = std::make_shared<MailboxHandler>(
		adapter,
		queue_manager_,
		configurations_->mailbox_config()
	);

	// Register message schemas from configuration
	for (auto& queue_config : configurations_->queues())
	{
		if (queue_config.message_schema.has_value())
		{
			mailbox_handler_->register_schema(queue_config.name, queue_config.message_schema.value());
		}
	}

	auto [mailbox_started, mailbox_error] = mailbox_handler_->start();
	if (!mailbox_started)
	{
		return fail_to_start({ std::format("Failed to start MailboxHandler: {}", mailbox_error.value_or("unknown error")) });
	}

	Logger::handle().write(LogTypes::Information, std::format("Operation mode: {}",
		configurations_->operation_mode() == OperationMode::MailboxSqlite ? "mailbox_sqlite" :
		configurations_->operation_mode() == OperationMode::MailboxFileSystem ? "mailbox_fs" : "hybrid"));

	Logger::handle().write(LogTypes::Information, "Yi-Rang MQ is running. Press Ctrl+C to stop.");

	int exit_code = 0;
#ifdef _WIN32
	while (!shutdown_requested.test())
	{
		std::this_thread::sleep_for(std::chrono::milliseconds(100));
	}
#else
	int received = 0;
	if (const auto error = sigwait(&stop_signals, &received); error != 0)
	{
		Logger::handle().write(LogTypes::Error, std::format("Failed to wait for shutdown signal: {}", error));
		exit_code = 1;
	}
#endif

	// Stop MailboxHandler gracefully
	if (mailbox_handler_)
	{
		mailbox_handler_->stop();
		mailbox_handler_.reset();
	}

	// Stop QueueManager gracefully
	if (queue_manager_)
	{
		queue_manager_->stop();
		queue_manager_.reset();
	}

	// Cleanup
	configurations_.reset();

	Logger::handle().write(LogTypes::Information, "Yi-Rang MQ stopped.");
	Logger::handle().stop();
	Logger::destroy();

	return exit_code;
}

auto lock_for_this_daemon(FileLock& lock, const std::string& path) -> std::expected<void, std::string>
{
	auto lock_result = lock.try_lock(path);
	if (!lock_result)
	{
		// Not every file system can lock files, so this alone must not keep the daemon from starting.
		Logger::handle().write(LogTypes::Error, std::format("Cannot keep a second daemon from starting: {}",
			lock_result.error()));
		return {};
	}

	if (!*lock_result)
	{
		return std::unexpected(std::format("Failed to start: another daemon has locked {}", path));
	}

	return {};
}

auto fail_to_start(const std::vector<std::string>& reasons) -> int
{
	for (const auto& reason : reasons)
	{
		Logger::handle().write(LogTypes::Error, reason);
	}

	mailbox_handler_.reset();
	if (queue_manager_)
	{
		queue_manager_->stop();
		queue_manager_.reset();
	}
	configurations_.reset();

	Logger::handle().stop();
	const bool hidden = Logger::handle().console_mode() < LogTypes::Error;
	Logger::destroy();

	// The console level is for a daemon that runs. One that ends at once must say why, whatever the level is.
	if (hidden)
	{
		for (const auto& reason : reasons)
		{
			std::cout << reason << '\n';
		}
		std::cout.flush();
	}

	return 1;
}

auto create_backend_adapter(Configurations& config) -> std::tuple<std::shared_ptr<BackendAdapter>, std::optional<std::string>>
{
	switch (config.backend_type())
	{
	case BackendType::SQLite:
		return { std::make_shared<SQLiteAdapter>(config.sqlite_schema_path()), std::nullopt };

	case BackendType::FileSystem:
		return { std::make_shared<FileSystemAdapter>(), std::nullopt };

	case BackendType::Hybrid:
		return { std::make_shared<HybridAdapter>(config.sqlite_schema_path()), std::nullopt };

	default:
		return { nullptr, "Unknown backend type" };
	}
}
