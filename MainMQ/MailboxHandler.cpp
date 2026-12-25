#include "MailboxHandler.h"

#include "File.h"
#include "Folder.h"
#include "Generator.h"
#include "Job.h"
#include "Logger.h"
#include "QueueManager.h"
#include "ThreadWorker.h"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>
#include <expected>
#include <filesystem>
#include <format>
#include <fstream>
#include <stdexcept>
#include <thread>
#include <utility>

#include <sys/stat.h>

using json = nlohmann::json;

using namespace Utilities;

namespace
{
	// Copying or writing JSON recurses once per level, so deeply nested input overflows the stack of a worker thread.
	constexpr int MAX_JSON_DEPTH = 100;

	auto is_deeper_than(const json& value, int levels) -> bool
	{
		const auto item_is_deeper = [levels](const json& item) { return is_deeper_than(item, levels - 1); };
		return value.is_structured() && (levels == 0 || std::any_of(value.begin(), value.end(), item_is_deeper));
	}

	auto join_errors(const std::vector<std::string>& errors) -> std::string
	{
		std::string result;
		for (const auto& error : errors)
		{
			result += result.empty() ? error : "; " + error;
		}
		return result;
	}

	auto parse_json(const std::string& text) -> json
	{
		auto value = json::parse(text);
		if (is_deeper_than(value, MAX_JSON_DEPTH))
		{
			throw std::length_error(std::format("nested more than {} levels deep", MAX_JSON_DEPTH));
		}
		return value;
	}

	// The number in this field without its fraction, or the default if the field is missing. Converting a number to a type that
	// cannot hold it gives another number, or is undefined if it is a double, so the range is checked first.
	auto read_integer(const json& fields, const std::string& name, int64_t default_value, int64_t minimum, int64_t maximum)
		-> std::tuple<int64_t, std::optional<std::string>>
	{
		const auto field = fields.find(name);
		if (field == fields.end())
		{
			return { default_value, std::nullopt };
		}

		const bool fits = field->is_number_float() ? field->get<double>() >= -0x1p63 && field->get<double>() < 0x1p63
												   : !field->is_number_unsigned() || std::in_range<int64_t>(field->get<uint64_t>());
		// This throws if the field is not a number.
		const auto value = fits ? field->get<int64_t>() : 0;
		if (!fits || value < minimum || value > maximum)
		{
			return { default_value, std::format("{} must be from {} to {}", name, minimum, maximum) };
		}

		return { value, std::nullopt };
	}

	auto enqueue_error_code(const std::optional<std::string>& error) -> const char*
	{
		return error.value_or("").starts_with(queue_full) ? MailboxErrorCode::QUEUE_FULL : MailboxErrorCode::INTERNAL_ERROR;
	}
}

MailboxHandler::MailboxHandler(
	std::shared_ptr<BackendAdapter> backend,
	std::shared_ptr<QueueManager> queue_manager,
	const MailboxConfig& config
)
	: running_(false)
	, config_(config)
	, backend_(backend)
	, queue_manager_(queue_manager)
	, use_folder_watcher_(config.use_folder_watcher)
{
	thread_pool_ = std::make_shared<Thread::ThreadPool>("MailboxHandler");
}

MailboxHandler::~MailboxHandler(void)
{
	stop();
}

auto MailboxHandler::register_schema(const std::string& queue, const MessageSchema& schema) -> void
{
	auto resolved_schema = schema;
	validator_.resolve_custom_validators(resolved_schema);
	validator_.register_schema(queue, resolved_schema);
	Logger::handle().write(
		LogTypes::Information,
		std::format("Registered message schema '{}' for queue '{}'", schema.name, queue)
	);
}

auto MailboxHandler::unregister_schema(const std::string& queue) -> void
{
	validator_.unregister_schema(queue);
}

auto MailboxHandler::register_custom_validator(const std::string& name, std::function<bool(const std::string&)> validator) -> void
{
	validator_.register_custom_validator(name, std::move(validator));
}

auto MailboxHandler::start(void) -> std::tuple<bool, std::optional<std::string>>
{
	if (running_.load())
	{
		return { false, "already running" };
	}

	auto [dirs_ok, dirs_error] = ensure_directories();
	if (!dirs_ok)
	{
		return { false, dirs_error };
	}

	// Add ThreadWorkers for LongTerm jobs
	auto request_worker = std::make_shared<Thread::ThreadWorker>(
		std::vector<Thread::JobPriorities>{ Thread::JobPriorities::LongTerm },
		"mailbox_worker_1"
	);
	thread_pool_->push(request_worker);

	auto cleanup_worker = std::make_shared<Thread::ThreadWorker>(
		std::vector<Thread::JobPriorities>{ Thread::JobPriorities::LongTerm },
		"mailbox_worker_2"
	);
	thread_pool_->push(cleanup_worker);

	auto start_result = thread_pool_->start();
	if (!start_result)
	{
		return { false, start_result.error() };
	}

	// Initialize metrics
	{
		std::lock_guard<std::mutex> lock(metrics_mutex_);
		metrics_ = MailboxMetrics{};
		metrics_.start_time_ms = current_time_ms();
	}

	running_.store(true);

	// Setup FolderWatcher if enabled
	if (use_folder_watcher_)
	{
		auto& watcher = FolderWatcher::handle();
		watcher.set_callback([this](const std::string& dir, const std::string& filename, efsw::Action action, const std::string& old_filename)
		{
			on_file_changed(dir, filename, action, old_filename);
		});

		auto request_dir = build_path(config_.requests_dir);
		watcher.start({ { request_dir, false } });

		Logger::handle().write(
			LogTypes::Information,
			std::format("FolderWatcher started on: {}", request_dir)
		);
	}

	// Launch request processing worker
	auto request_job = std::make_shared<Thread::Job>(
		Thread::JobPriorities::LongTerm,
		[this]() -> std::expected<void, std::string>
		{
			request_processing_worker();
			return {};
		},
		"request_processing_worker"
	);
	thread_pool_->push(request_job);

	// Launch stale cleanup worker
	auto cleanup_job = std::make_shared<Thread::Job>(
		Thread::JobPriorities::LongTerm,
		[this]() -> std::expected<void, std::string>
		{
			stale_cleanup_worker();
			return {};
		},
		"stale_cleanup_worker"
	);
	thread_pool_->push(cleanup_job);

	Logger::handle().write(
		LogTypes::Information,
		std::format("MailboxHandler started (root: {}, mode: {})", config_.root, use_folder_watcher_ ? "event-driven" : "polling")
	);

	return { true, std::nullopt };
}

auto MailboxHandler::stop(void) -> void
{
	if (!running_.load())
	{
		return;
	}

	{
		// Without the lock, a worker that has just checked running_ but does not wait yet would miss the wake-up.
		std::lock_guard<std::mutex> lock(pending_mutex_);
		running_.store(false);
	}

	// Notify waiting threads
	pending_cv_.notify_all();

	// Stop and destroy FolderWatcher
	if (use_folder_watcher_)
	{
		FolderWatcher::handle().stop();
		FolderWatcher::destroy();
	}

	thread_pool_->stop(true);

	Logger::handle().write(
		LogTypes::Information,
		"MailboxHandler stopped"
	);
}

auto MailboxHandler::ensure_directories(void) -> std::tuple<bool, std::optional<std::string>>
{
	std::vector<std::string> dirs = {
		build_path(config_.requests_dir),
		build_path(config_.processing_dir),
		build_path(config_.responses_dir),
		build_path(config_.dead_dir)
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

auto MailboxHandler::build_path(const std::string& sub_dir, const std::string& filename) -> std::string
{
	std::filesystem::path path = config_.root;
	path /= sub_dir;
	if (!filename.empty())
	{
		path /= filename;
	}
	return path.string();
}

auto MailboxHandler::build_response_path(const std::string& client_id, const std::string& filename) -> std::string
{
	std::filesystem::path path = config_.root;
	path /= config_.responses_dir;
	path /= client_id;

	std::error_code ec;
	if (!std::filesystem::exists(path, ec))
	{
		std::filesystem::create_directories(path, ec);
	}

	if (!filename.empty())
	{
		path /= filename;
	}
	return path.string();
}

auto MailboxHandler::on_file_changed(const std::string& dir, const std::string& filename, efsw::Action action, const std::string& old_filename) -> void
{
	// A standard client publishes a request by writing "<id>.json.tmp" and renaming it
	// to "<id>.json" in this same directory. efsw's inotify backend reports that rename
	// as Moved (not Add), so filtering on Add alone drops every real request. Treat any
	// non-delete change as a candidate; the event loop rescan is the authoritative net.
	if (action == efsw::Action::Delete)
	{
		return;
	}

	if (filename.size() < 5 || filename.substr(filename.size() - 5) != ".json")
	{
		return;
	}

	// Wake hint only: flag that a rescan is due and let the event loop scan requests/ as the
	// single source of truth. Enqueuing here too would double-add every request (the loop
	// rescan re-adds the same file), producing spurious "file disappeared" logs. (D-01)
	{
		std::lock_guard<std::mutex> lock(pending_mutex_);
		rescan_requested_ = true;
	}
	// notify_all (not notify_one): the request worker and the stale-cleanup worker both wait
	// on pending_cv_, so notify_one could wake the wrong one and delay the request. (D-31)
	pending_cv_.notify_all();
}

auto MailboxHandler::process_pending_requests(void) -> void
{
	std::vector<std::string> requests_to_process;

	{
		std::lock_guard<std::mutex> lock(pending_mutex_);
		while (!pending_requests_.empty())
		{
			requests_to_process.push_back(pending_requests_.front());
			pending_requests_.pop();
		}
	}

	// Track peak pending depth
	{
		std::lock_guard<std::mutex> lock(metrics_mutex_);
		auto depth = static_cast<uint64_t>(requests_to_process.size());
		if (depth > metrics_.peak_pending_depth)
		{
			metrics_.peak_pending_depth = depth;
		}
	}

	for (const auto& file_path : requests_to_process)
	{
		if (!running_.load())
		{
			break;
		}

		std::lock_guard<std::mutex> lock(processing_mutex_);

		// Check if file still exists
		std::error_code ec;
		if (!std::filesystem::exists(file_path, ec))
		{
			Logger::handle().write(
				LogTypes::Information,
				std::format("Request file disappeared before processing: {}", file_path)
			);
			continue;
		}

		// Move to processing
		auto [processing_path, move_error] = move_to_processing(file_path);
		if (move_error.has_value())
		{
			Logger::handle().write(
				LogTypes::Error,
				std::format("Failed to move request to processing: {}", move_error.value())
			);
			continue;
		}

		// Phase 1: Parse request
		auto parse_start = current_time_ms();
		auto [request_opt, read_error] = read_request_file(processing_path);
		if (!request_opt.has_value())
		{
			Logger::handle().write(
				LogTypes::Error,
				std::format("Failed to read request: {}", read_error.value_or("unknown"))
			);
			move_to_dead(processing_path, read_error.value_or("parse error"));
			continue;
		}
		auto parse_end = current_time_ms();

		auto& request = request_opt.value();

		// Start metrics timing
		auto start_time = record_request_start();

		// Check deadline
		auto now = current_time_ms();
		if (request.deadline_ms > 0 && now > request.deadline_ms)
		{
			Logger::handle().write(
				LogTypes::Information,
				std::format("Request {} expired (deadline: {}, now: {})",
					request.request_id, request.deadline_ms, now)
			);
			move_to_dead(processing_path, "deadline exceeded");
			record_request_end(request.command, false, MailboxErrorCode::TIMEOUT, start_time);
			continue;
		}

		// Phase 2: Backend operation
		auto backend_start = current_time_ms();
		auto response = handle_request(request);
		auto backend_end = current_time_ms();

		// Record metrics
		record_request_end(request.command, response.ok, response.error_code, start_time);

		// Phase 3: Write response
		auto write_start = current_time_ms();
		auto [write_ok, write_error] = write_response_file(request.client_id, response);
		auto write_end = current_time_ms();

		if (!write_ok)
		{
			Logger::handle().write(
				LogTypes::Error,
				std::format("Failed to write response for request {}: {}",
					request.request_id, write_error.value_or("unknown"))
			);
		}

		// Record phase-level timing
		{
			std::lock_guard<std::mutex> mlock(metrics_mutex_);
			metrics_.total_parse_time_ms += static_cast<uint64_t>(parse_end - parse_start);
			metrics_.total_backend_time_ms += static_cast<uint64_t>(backend_end - backend_start);
			metrics_.total_response_write_time_ms += static_cast<uint64_t>(write_end - write_start);
		}

		// Delete processed file
		delete_processed(processing_path);
	}
}

auto MailboxHandler::scan_and_enqueue_requests(const std::string& request_dir) -> void
{
	auto files = list_files(request_dir);
	if (files.empty())
	{
		return;
	}

	std::lock_guard<std::mutex> lock(pending_mutex_);
	for (const auto& file_path : files)
	{
		pending_requests_.push(file_path);
	}
}

auto MailboxHandler::request_processing_worker(void) -> void
{
	auto request_dir = build_path(config_.requests_dir);

	while (running_.load())
	{
		// One path for both modes: the requests/ rescan is the single source of truth because efsw
		// reports the client's atomic rename as Moved (not Add) and can drop events. The watcher only
		// sets rescan_requested_ to wake this loop sooner; polling never sets it. (D-01, D-58)
		scan_and_enqueue_requests(request_dir);
		process_pending_requests();

		if (!running_.load())
		{
			break;
		}

		// Interruptible wait (not sleep_for) so stop()'s notify_all wakes the loop immediately
		// instead of blocking up to a full interval. (Defect D-31)
		std::unique_lock<std::mutex> lock(pending_mutex_);
		pending_cv_.wait_for(lock, std::chrono::milliseconds(config_.poll_interval_ms), [this]()
		{
			return rescan_requested_ || !running_.load();
		});
		rescan_requested_ = false;
	}
}

auto MailboxHandler::stale_cleanup_worker(void) -> void
{
	while (running_.load())
	{
		cleanup_stale_requests();
		cleanup_stale_responses();
		cleanup_stale_dead();

		// Use condition variable so stop() can wake us immediately
		std::unique_lock<std::mutex> lock(pending_mutex_);
		pending_cv_.wait_for(lock, std::chrono::seconds(10), [this]()
		{
			return !running_.load();
		});
	}
}

auto MailboxHandler::read_request_file(const std::string& file_path)
	-> std::tuple<std::optional<MailboxRequest>, std::optional<std::string>>
{
	// A link can lead to a file outside the IPC folder, whose content must not be run or quoted in the reason.
	std::error_code ec;
	if (std::filesystem::is_symlink(file_path, ec))
	{
		return { std::nullopt, "request file is a link" };
	}

	// Opening a FIFO waits for someone to write to it, which would stop the request worker.
	if (!std::filesystem::is_regular_file(file_path, ec))
	{
		return { std::nullopt, "request file is not a regular file" };
	}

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

	return parse_request(content, file_path);
}

auto MailboxHandler::write_response_file(const std::string& client_id, const MailboxResponse& response)
	-> std::tuple<bool, std::optional<std::string>>
{
	json response_json;
	response_json["requestId"] = response.request_id;
	response_json["ok"] = response.ok;

	if (response.ok)
	{
		try
		{
			response_json["data"] = json::parse(response.data_json);
		}
		catch (...)
		{
			response_json["data"] = json::object();
		}
	}
	else
	{
		response_json["error"] = {
			{ "code", response.error_code },
			{ "message", response.error_message }
		};
	}

	auto filename = std::format("{}.json", response.request_id);
	auto target_path = build_response_path(client_id, filename);

	// A parse error quotes the rejected bytes, which may not be valid UTF-8. A throw here would end the request worker.
	const auto content = response_json.dump(2, ' ', false, json::error_handler_t::replace);

	// The folder may have become a link since parse_request looked. A change after this check is not detected.
	std::error_code ec;
	if (std::filesystem::is_symlink(build_path(config_.responses_dir, client_id), ec))
	{
		return { false, "response folder of clientId is a link" };
	}

	return atomic_write(target_path, content);
}

auto MailboxHandler::atomic_write(const std::string& target_path, const std::string& content)
	-> std::tuple<bool, std::optional<std::string>>
{
	auto temp_path = target_path + ".tmp";

	// write_file_durable refuses a link, so one left at this name would block the response.
	std::error_code ec;
	std::filesystem::remove(temp_path, ec);

	// Durable, fail-closed write: abort before rename if the temp cannot be fully written
	// (e.g. ENOSPC), so a truncated response never replaces a valid one. (Defect D-02)
	auto write_result = write_file_durable(temp_path, content);
	if (!write_result)
	{
		std::filesystem::remove(temp_path, ec);
		return { false, write_result.error() };
	}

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

auto MailboxHandler::move_to_processing(const std::string& request_file)
	-> std::tuple<std::string, std::optional<std::string>>
{
	std::filesystem::path src_path(request_file);
	auto filename = src_path.filename().string();
	auto dest_path = build_path(config_.processing_dir, filename);

	std::error_code ec;
	std::filesystem::rename(request_file, dest_path, ec);
	if (ec)
	{
		return { "", std::format("move failed: {}", ec.message()) };
	}

	return { dest_path, std::nullopt };
}

auto MailboxHandler::move_to_dead(const std::string& processing_file, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::filesystem::path src_path(processing_file);
	auto filename = src_path.filename().string();
	auto dest_path = build_path(config_.dead_dir, filename);

	std::error_code ec;
	std::filesystem::rename(processing_file, dest_path, ec);
	if (ec)
	{
		return { false, std::format("move to dead failed: {}", ec.message()) };
	}

	// Write reason file. The reason can hold invalid UTF-8, as in write_response_file.
	auto reason_path = dest_path + ".reason";
	json reason_json;
	reason_json["reason"] = reason;
	reason_json["movedAt"] = current_time_ms();

	auto [write_ok, write_error] = atomic_write(reason_path, reason_json.dump(2, ' ', false, json::error_handler_t::replace));
	if (!write_ok)
	{
		Logger::handle().write(
			LogTypes::Error,
			std::format("Failed to write the reason for {}: {}", dest_path, write_error.value_or("unknown"))
		);
	}

	return { true, std::nullopt };
}

auto MailboxHandler::delete_processed(const std::string& processing_file)
	-> std::tuple<bool, std::optional<std::string>>
{
	std::error_code ec;
	std::filesystem::remove(processing_file, ec);
	if (ec)
	{
		return { false, std::format("delete failed: {}", ec.message()) };
	}
	return { true, std::nullopt };
}

namespace
{
	auto is_safe_path_component(const std::string& value, size_t max_length = 128) -> bool
	{
		if (value.empty() || value.size() > max_length)
		{
			return false;
		}

		if (value == "." || value == "..")
		{
			return false;
		}

		for (const char character : value)
		{
			const bool allowed = (character >= 'A' && character <= 'Z') || (character >= 'a' && character <= 'z')
				|| (character >= '0' && character <= '9') || character == '.' || character == '_' || character == '-';
			if (!allowed)
			{
				return false;
			}
		}

		return true;
	}

	auto is_safe_message_key(const std::string& value) -> bool
	{
		if (!value.starts_with("msg:"))
		{
			return false;
		}
		auto separator = value.find(':', 4);
		return separator != std::string::npos
			&& is_safe_path_component(value.substr(4, separator - 4), 256)
			&& is_safe_path_component(value.substr(separator + 1), 256);
	}
}

auto MailboxHandler::parse_request(const std::string& json_content, const std::string& file_path)
	-> std::tuple<std::optional<MailboxRequest>, std::optional<std::string>>
{
	try
	{
		json req_json = parse_json(json_content);

		MailboxRequest request;
		request.file_path = file_path;

		if (!req_json.contains("requestId") || !req_json["requestId"].is_string())
		{
			return { std::nullopt, "missing requestId" };
		}
		request.request_id = req_json["requestId"].get<std::string>();
		if (!is_safe_path_component(request.request_id))
		{
			return { std::nullopt, "invalid requestId" };
		}

		if (!req_json.contains("clientId") || !req_json["clientId"].is_string())
		{
			return { std::nullopt, "missing clientId" };
		}
		request.client_id = req_json["clientId"].get<std::string>();
		if (!is_safe_path_component(request.client_id))
		{
			return { std::nullopt, "invalid clientId" };
		}

		// Refused here, before the command runs: its answer could not be delivered afterwards.
		std::error_code ec;
		if (std::filesystem::is_symlink(build_path(config_.responses_dir, request.client_id), ec))
		{
			return { std::nullopt, "response folder of clientId is a link" };
		}

		if (!req_json.contains("command") || !req_json["command"].is_string())
		{
			return { std::nullopt, "missing command" };
		}
		request.command = parse_command(req_json["command"].get<std::string>());

		request.timestamp_ms = req_json.value("timestampMs", static_cast<int64_t>(0));
		request.deadline_ms = req_json.value("deadlineMs", static_cast<int64_t>(0));

		if (req_json.contains("payload") && req_json["payload"].is_object())
		{
			request.payload_json = req_json["payload"].dump();
		}
		else
		{
			request.payload_json = "{}";
		}

		return { request, std::nullopt };
	}
	catch (const std::exception& e)
	{
		return { std::nullopt, std::format("JSON parse error: {}", e.what()) };
	}
}

auto MailboxHandler::parse_command(const std::string& command_str) -> MailboxCommand
{
	std::string cmd = command_str;
	std::transform(cmd.begin(), cmd.end(), cmd.begin(), ::tolower);

	if (cmd == "publish")
	{
		return MailboxCommand::Publish;
	}
	else if (cmd == "consume_next" || cmd == "consumenext" || cmd == "consume")
	{
		return MailboxCommand::ConsumeNext;
	}
	else if (cmd == "ack")
	{
		return MailboxCommand::Ack;
	}
	else if (cmd == "nack")
	{
		return MailboxCommand::Nack;
	}
	else if (cmd == "extend_lease" || cmd == "extendlease" || cmd == "extend")
	{
		return MailboxCommand::ExtendLease;
	}
	else if (cmd == "status")
	{
		return MailboxCommand::Status;
	}
	else if (cmd == "health")
	{
		return MailboxCommand::Health;
	}
	else if (cmd == "metrics")
	{
		return MailboxCommand::Metrics;
	}
	else if (cmd == "list_dlq" || cmd == "listdlq" || cmd == "dlq")
	{
		return MailboxCommand::ListDlq;
	}
	else if (cmd == "reprocess_dlq" || cmd == "reprocessdlq" || cmd == "reprocess")
	{
		return MailboxCommand::ReprocessDlq;
	}
	else if (cmd == "batch_publish" || cmd == "batchpublish")
	{
		return MailboxCommand::BatchPublish;
	}
	else if (cmd == "batch_consume" || cmd == "batchconsume")
	{
		return MailboxCommand::BatchConsume;
	}

	return MailboxCommand::Unknown;
}

auto MailboxHandler::handle_request(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		const auto payload = json::parse(request.payload_json);
		if (payload.contains("queue") && (!payload["queue"].is_string()
			|| !is_safe_path_component(payload["queue"].get<std::string>(), 256)))
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "invalid queue in payload");
		}
		if (payload.contains("messageKey") && (!payload["messageKey"].is_string()
			|| !is_safe_message_key(payload["messageKey"].get<std::string>())))
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "invalid messageKey in payload");
		}
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}

	switch (request.command)
	{
	case MailboxCommand::Publish:
		return handle_publish(request);
	case MailboxCommand::ConsumeNext:
		return handle_consume_next(request);
	case MailboxCommand::Ack:
		return handle_ack(request);
	case MailboxCommand::Nack:
		return handle_nack(request);
	case MailboxCommand::ExtendLease:
		return handle_extend_lease(request);
	case MailboxCommand::Status:
		return handle_status(request);
	case MailboxCommand::Health:
		return handle_health(request);
	case MailboxCommand::Metrics:
		return handle_metrics(request);
	case MailboxCommand::ListDlq:
		return handle_list_dlq(request);
	case MailboxCommand::ReprocessDlq:
		return handle_reprocess_dlq(request);
	case MailboxCommand::BatchPublish:
		return handle_batch_publish(request);
	case MailboxCommand::BatchConsume:
		return handle_batch_consume(request);
	default:
		return build_error_response(request.request_id, MailboxErrorCode::UNKNOWN_COMMAND, "unknown command");
	}
}

auto MailboxHandler::handle_publish(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		if (!payload.contains("queue") || !payload["queue"].is_string())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "missing queue in payload");
		}

		MessageEnvelope envelope;
		envelope.message_id = generate_uuid();
		envelope.key = std::format("msg:{}:{}", payload["queue"].get<std::string>(), envelope.message_id);
		envelope.queue = payload["queue"].get<std::string>();
		envelope.payload_json = payload.value("message", "{}");
		envelope.attributes_json = payload.value("attributes", "{}");
		envelope.created_at_ms = current_time_ms();
		envelope.target_consumer_id = payload.value("targetConsumerId", "");

		const auto [priority, priority_error] = read_integer(payload, "priority", 0, INT32_MIN, INT32_MAX);
		const auto [delay_ms, delay_error] = read_integer(payload, "delayMs", 0, INT64_MIN, INT64_MAX - envelope.created_at_ms);
		if (priority_error.has_value() || delay_error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, priority_error.has_value() ? *priority_error : *delay_error);
		}
		envelope.priority = static_cast<int32_t>(priority);
		envelope.available_at_ms = envelope.created_at_ms + delay_ms;

		// Calculate TTL expiration from queue policy
		if (queue_manager_)
		{
			auto policy_opt = queue_manager_->get_policy(envelope.queue);
			if (policy_opt.has_value() && policy_opt->ttl_sec > 0)
			{
				envelope.expired_at_ms = envelope.created_at_ms + (static_cast<int64_t>(policy_opt->ttl_sec) * 1000);
			}
		}

		// Refused here because a consumer would only get the raw text back. Text that is not JSON is still accepted.
		for (const auto* text : { &envelope.payload_json, &envelope.attributes_json })
		{
			if (is_deeper_than(json::parse(*text, nullptr, false), MAX_JSON_DEPTH))
			{
				return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST,
					std::format("message or attributes nested more than {} levels deep", MAX_JSON_DEPTH));
			}
		}

		// Validate message if schema is registered for this queue
		if (validator_.has_schema(envelope.queue))
		{
			auto validation = validator_.validate(envelope);
			if (!validation.valid)
			{
				return build_error_response(request.request_id, MailboxErrorCode::VALIDATION_FAILED, join_errors(validation.errors));
			}
		}

		auto [ok, error] = backend_->enqueue(envelope);
		if (!ok)
		{
			return build_error_response(request.request_id, enqueue_error_code(error), error.value_or("enqueue failed"));
		}

		json result;
		result["messageId"] = envelope.message_id;
		result["messageKey"] = envelope.key;

		return build_success_response(request.request_id, result.dump());
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}
}

auto MailboxHandler::handle_consume_next(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		if (!payload.contains("queue") || !payload["queue"].is_string())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "missing queue in payload");
		}

		std::string queue = payload["queue"].get<std::string>();
		std::string consumer_id = payload.value("consumerId", request.client_id);
		const auto policy = queue_manager_ ? queue_manager_->get_policy(queue) : std::nullopt;
		const auto [visibility_timeout, visibility_error] = read_integer(payload, "visibilityTimeoutSec", default_visibility_timeout(policy), 1, INT32_MAX);
		if (visibility_error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, *visibility_error);
		}

		auto result = backend_->lease_next(queue, consumer_id, static_cast<int32_t>(visibility_timeout));

		if (!result.leased)
		{
			if (result.error.has_value())
			{
				return build_error_response(request.request_id, MailboxErrorCode::INTERNAL_ERROR, result.error.value());
			}

			json empty_result;
			empty_result["message"] = nullptr;
			return build_success_response(request.request_id, empty_result.dump());
		}

		json response_data;
		if (result.message.has_value())
		{
			auto& msg = result.message.value();

			// Parse payload/attributes as JSON objects (not escaped strings)
			json payload_obj;
			json attributes_obj;
			try { payload_obj = parse_json(msg.payload_json); }
			catch (...) { payload_obj = msg.payload_json; }
			try { attributes_obj = parse_json(msg.attributes_json); }
			catch (...) { attributes_obj = msg.attributes_json; }

			response_data["message"] = {
				{ "messageId", msg.message_id },
				{ "messageKey", msg.key },
				{ "queue", msg.queue },
				{ "payload", payload_obj },
				{ "attributes", attributes_obj },
				{ "priority", msg.priority },
				{ "attempt", msg.attempt },
				{ "createdAt", msg.created_at_ms }
			};
		}

		if (result.lease.has_value())
		{
			auto& lease = result.lease.value();
			response_data["lease"] = {
				{ "leaseId", lease.lease_id },
				{ "messageKey", lease.message_key },
				{ "consumerId", lease.consumer_id },
				{ "leaseUntil", lease.lease_until_ms }
			};
		}

		return build_success_response(request.request_id, response_data.dump());
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}
}

auto MailboxHandler::handle_ack(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		if (!payload.contains("messageKey") || !payload["messageKey"].is_string())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "missing messageKey in payload");
		}

		LeaseToken lease;
		lease.lease_id = payload.value("leaseId", "");
		lease.message_key = payload["messageKey"].get<std::string>();
		lease.consumer_id = payload.value("consumerId", request.client_id);

		auto [ok, error] = backend_->ack(lease);
		if (!ok)
		{
			return build_settle_error_response(request.request_id, "ack", error);
		}

		return build_success_response(request.request_id);
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}
}

auto MailboxHandler::find_policy(const std::string& message_key) -> std::optional<QueuePolicy>
{
	// message_key is "msg:{queue}:{id}"
	const auto first = message_key.find(':');
	const auto last = message_key.rfind(':');
	if (!queue_manager_ || first == last)
	{
		return std::nullopt;
	}

	return queue_manager_->get_policy(message_key.substr(first + 1, last - first - 1));
}

auto MailboxHandler::default_visibility_timeout(const std::optional<QueuePolicy>& policy) -> int32_t
{
	return policy.has_value() ? policy->visibility_timeout_sec : config_.visibility_timeout_sec;
}

auto MailboxHandler::handle_nack(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		if (!payload.contains("messageKey") || !payload["messageKey"].is_string())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "missing messageKey in payload");
		}

		LeaseToken lease;
		lease.lease_id = payload.value("leaseId", "");
		lease.message_key = payload["messageKey"].get<std::string>();
		lease.consumer_id = payload.value("consumerId", request.client_id);

		std::string reason = payload.value("reason", "");
		bool requeue = payload.value("requeue", false);

		// Pass the retry limit so the backend caps requeue at it (poison-loop guard). A queue that is not registered
		// gets the same limit as when a lease expires. (D-06)
		const auto policy = find_policy(lease.message_key).value_or(queue_manager_->default_policy());

		auto [ok, error] = backend_->nack(lease, reason, requeue, policy.retry.limit, policy.dlq.enabled);
		if (!ok)
		{
			return build_settle_error_response(request.request_id, "nack", error);
		}

		return build_success_response(request.request_id);
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}
}

auto MailboxHandler::handle_extend_lease(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		if (!payload.contains("messageKey") || !payload["messageKey"].is_string())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "missing messageKey in payload");
		}

		LeaseToken lease;
		lease.lease_id = payload.value("leaseId", "");
		lease.message_key = payload["messageKey"].get<std::string>();
		lease.consumer_id = payload.value("consumerId", request.client_id);

		const auto [visibility_timeout, visibility_error] = read_integer(payload, "visibilityTimeoutSec", default_visibility_timeout(find_policy(lease.message_key)), 1, INT32_MAX);
		if (visibility_error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, *visibility_error);
		}

		auto [ok, error] = backend_->extend_lease(lease, static_cast<int32_t>(visibility_timeout));
		if (!ok)
		{
			return build_settle_error_response(request.request_id, "extend_lease", error);
		}

		return build_success_response(request.request_id);
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}
}

auto MailboxHandler::handle_status(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		if (!payload.contains("queue") || !payload["queue"].is_string())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "missing queue in payload");
		}

		std::string queue = payload["queue"].get<std::string>();

		auto [metrics_data, error] = backend_->metrics(queue);
		if (error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INTERNAL_ERROR, error.value());
		}

		json result;
		result["queue"] = queue;
		result["metrics"] = {
			{ "ready", metrics_data.ready },
			{ "inflight", metrics_data.inflight },
			{ "delayed", metrics_data.delayed },
			{ "dlq", metrics_data.dlq }
		};

		// Add policy if available
		if (queue_manager_)
		{
			auto policy_opt = queue_manager_->get_policy(queue);
			if (policy_opt.has_value())
			{
				auto& p = policy_opt.value();
				result["policy"] = {
					{ "visibilityTimeoutSec", p.visibility_timeout_sec },
					{ "retry", {
						{ "limit", p.retry.limit },
						{ "backoff", p.retry.backoff },
						{ "initialDelaySec", p.retry.initial_delay_sec },
						{ "maxDelaySec", p.retry.max_delay_sec }
					}},
					{ "dlq", {
						{ "enabled", p.dlq.enabled },
						{ "queue", p.dlq.queue },
						{ "retentionDays", p.dlq.retention_days }
					}}
				};
			}
		}

		return build_success_response(request.request_id, result.dump());
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}
}

auto MailboxHandler::handle_health(const MailboxRequest& request) -> MailboxResponse
{
	json result;
	result["status"] = "ok";
	result["timestamp"] = current_time_ms();

	return build_success_response(request.request_id, result.dump());
}

auto MailboxHandler::build_success_response(const std::string& request_id, const std::string& data_json) -> MailboxResponse
{
	MailboxResponse response;
	response.request_id = request_id;
	response.ok = true;
	response.data_json = data_json;
	return response;
}

auto MailboxHandler::build_error_response(const std::string& request_id, const std::string& error_code, const std::string& error_message) -> MailboxResponse
{
	MailboxResponse response;
	response.request_id = request_id;
	response.ok = false;
	response.error_code = error_code;
	response.error_message = error_message;
	return response;
}

auto MailboxHandler::build_settle_error_response(const std::string& request_id, const std::string& command, const std::optional<std::string>& error) -> MailboxResponse
{
	if (error == lease_not_held)
	{
		return build_error_response(request_id, MailboxErrorCode::LEASE_MISMATCH, std::format("{} rejected: {}", command, lease_not_held));
	}

	return build_error_response(request_id, MailboxErrorCode::INTERNAL_ERROR, error.value_or(std::format("{} failed", command)));
}

auto MailboxHandler::cleanup_stale_requests(void) -> void
{
	auto now = current_time_ms();
	auto processing_dir = build_path(config_.processing_dir);
	auto files = list_files(processing_dir);

	for (const auto& file_path : files)
	{
		std::error_code ec;
		auto last_write = std::filesystem::last_write_time(file_path, ec);
		if (ec)
		{
			continue;
		}

		auto file_age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
			std::filesystem::file_time_type::clock::now() - last_write
		).count();

		if (file_age_ms > config_.stale_timeout_ms)
		{
			Logger::handle().write(
				LogTypes::Information,
				std::format("Moving stale request to dead: {}", file_path)
			);
			move_to_dead(file_path, "stale timeout");
		}
	}
}

auto MailboxHandler::cleanup_stale_responses(void) -> void
{
	auto response_base = build_path(config_.responses_dir);

	std::error_code ec;
	for (std::filesystem::directory_iterator entry(response_base, ec), end; entry != end; entry.increment(ec))
	{
		// is_directory() follows links, and the files behind one are not responses.
		if (entry->is_symlink(ec) || !entry->is_directory(ec))
		{
			continue;
		}

		auto client_dir = entry->path().string();
		auto files = list_files(client_dir);

		for (const auto& file_path : files)
		{
			std::error_code file_ec;
			auto last_write = std::filesystem::last_write_time(file_path, file_ec);
			if (file_ec)
			{
				continue;
			}

			auto file_age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
				std::filesystem::file_time_type::clock::now() - last_write
			).count();

			// Remove responses older than 5 minutes. The folder may have become a link since the scan read its type; a
			// change after this check is not detected.
			if (file_age_ms > 300000 && !std::filesystem::is_symlink(client_dir, file_ec))
			{
				std::filesystem::remove(file_path, file_ec);
			}
		}
	}
}

auto MailboxHandler::cleanup_stale_dead(void) -> void
{
	// dead/ holds rejected/expired requests (and their .reason sidecars) kept for field
	// diagnosis. Without GC they accumulate forever and exhaust small embedded flash, so
	// remove entries older than the configured retention. (Defect D-14)
	auto dead_dir = build_path(config_.dead_dir);

	std::error_code ec;
	for (std::filesystem::directory_iterator entry(dead_dir, ec), end; entry != end; entry.increment(ec))
	{
		std::error_code file_ec;
		if (entry->is_symlink(ec) || entry->is_other(ec))
		{
			// last_write_time() follows links, but the target may be gone or have any age.
			struct stat info;
			if (::lstat(entry->path().c_str(), &info) == 0
				&& current_time_ms() - static_cast<int64_t>(info.st_mtime) * 1000 > config_.dead_retention_ms)
			{
				std::filesystem::remove(entry->path(), file_ec);
			}
			continue;
		}

		if (!entry->is_regular_file(ec))
		{
			continue;
		}

		auto last_write = std::filesystem::last_write_time(entry->path(), file_ec);
		if (file_ec)
		{
			continue;
		}

		auto file_age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
			std::filesystem::file_time_type::clock::now() - last_write
		).count();

		if (file_age_ms > config_.dead_retention_ms)
		{
			std::filesystem::remove(entry->path(), file_ec);
		}
	}
}

auto MailboxHandler::current_time_ms(void) -> int64_t
{
	return std::chrono::duration_cast<std::chrono::milliseconds>(
		std::chrono::system_clock::now().time_since_epoch()
	).count();
}

auto MailboxHandler::generate_uuid(void) -> std::string
{
	return Generator::guid();
}

auto MailboxHandler::list_files(const std::string& dir_path) -> std::vector<std::string>
{
	std::vector<std::string> files;

	std::error_code ec;
	if (!std::filesystem::exists(dir_path, ec))
	{
		return files;
	}

	// The overloads without an error code throw, for example on a link that cannot be followed, and end the worker.
	for (std::filesystem::directory_iterator entry(dir_path, ec), end; entry != end; entry.increment(ec))
	{
		if (entry->is_regular_file(ec))
		{
			auto path = entry->path();
			if (path.extension() == ".json")
			{
				files.push_back(path.string());
			}
		}
	}

	// Sort by filename (oldest first)
	std::sort(files.begin(), files.end());

	return files;
}

auto MailboxHandler::handle_list_dlq(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		if (!payload.contains("queue") || !payload["queue"].is_string())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "missing queue in payload");
		}

		std::string queue = payload["queue"].get<std::string>();
		const auto [limit, limit_error] = read_integer(payload, "limit", 100, INT64_MIN, INT64_MAX);
		if (limit_error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, *limit_error);
		}

		auto [dlq_messages, error] = backend_->list_dlq_messages(queue, static_cast<int32_t>(std::clamp<int64_t>(limit, INT32_MIN, INT32_MAX)));

		if (error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INTERNAL_ERROR, error.value());
		}

		json response_data;
		response_data["queue"] = queue;
		response_data["count"] = dlq_messages.size();
		response_data["messages"] = json::array();

		for (const auto& msg : dlq_messages)
		{
			json msg_obj;
			msg_obj["messageKey"] = msg.message_key;
			msg_obj["queue"] = msg.queue;
			msg_obj["reason"] = msg.reason;
			msg_obj["dlqAt"] = msg.dlq_at_ms;
			msg_obj["attempt"] = msg.attempt;
			response_data["messages"].push_back(msg_obj);
		}

		return build_success_response(request.request_id, response_data.dump());
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}
}

auto MailboxHandler::handle_reprocess_dlq(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		if (!payload.contains("messageKey") || !payload["messageKey"].is_string())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "missing messageKey in payload");
		}

		std::string message_key = payload["messageKey"].get<std::string>();

		// Without a policy, a message is published without a TTL as well.
		int32_t restart_ttl_sec = 0;
		if (const auto policy = find_policy(message_key); policy.has_value())
		{
			restart_ttl_sec = policy->dlq.restart_ttl_on_reprocess ? policy->ttl_sec : -1;
		}

		auto [ok, error] = backend_->reprocess_dlq_message(message_key, restart_ttl_sec);

		if (!ok)
		{
			return build_error_response(request.request_id, MailboxErrorCode::DLQ_NOT_FOUND, error.value_or("failed to reprocess DLQ message"));
		}

		json response_data;
		response_data["messageKey"] = message_key;
		response_data["reprocessed"] = true;

		return build_success_response(request.request_id, response_data.dump());
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR, e.what());
	}
}

auto MailboxHandler::handle_metrics(const MailboxRequest& request) -> MailboxResponse
{
	std::lock_guard<std::mutex> lock(metrics_mutex_);

	auto now = current_time_ms();
	auto uptime_ms = now - metrics_.start_time_ms;

	json result;
	result["timestamp"] = now;
	result["uptimeMs"] = uptime_ms;

	// Request counters
	result["requests"] = {
		{ "total", metrics_.total_requests },
		{ "success", metrics_.success_count },
		{ "error", metrics_.error_count }
	};

	// Per-command counters
	result["commands"] = {
		{ "publish", metrics_.publish_count },
		{ "consume", metrics_.consume_count },
		{ "ack", metrics_.ack_count },
		{ "nack", metrics_.nack_count },
		{ "status", metrics_.status_count },
		{ "health", metrics_.health_count },
		{ "dlq", metrics_.dlq_count }
	};

	// Error type counters
	result["errors"] = {
		{ "parse", metrics_.parse_errors },
		{ "validation", metrics_.validation_errors },
		{ "timeout", metrics_.timeout_errors },
		{ "internal", metrics_.internal_errors }
	};

	// Timing
	double avg_processing_ms = 0.0;
	if (metrics_.total_requests > 0)
	{
		avg_processing_ms = static_cast<double>(metrics_.total_processing_time_ms) / metrics_.total_requests;
	}

	result["timing"] = {
		{ "totalProcessingMs", metrics_.total_processing_time_ms },
		{ "avgProcessingMs", avg_processing_ms },
		{ "lastRequestMs", metrics_.last_request_time_ms },
		{ "totalParseMs", metrics_.total_parse_time_ms },
		{ "totalBackendMs", metrics_.total_backend_time_ms },
		{ "totalResponseWriteMs", metrics_.total_response_write_time_ms }
	};

	result["queue"] = {
		{ "peakPendingDepth", metrics_.peak_pending_depth }
	};

	return build_success_response(request.request_id, result.dump());
}

auto MailboxHandler::record_request_start(void) -> int64_t
{
	return current_time_ms();
}

auto MailboxHandler::record_request_end(MailboxCommand command, bool success, const std::string& error_code, int64_t start_time) -> void
{
	std::lock_guard<std::mutex> lock(metrics_mutex_);

	auto now = current_time_ms();
	auto processing_time = now - start_time;

	metrics_.total_requests++;
	metrics_.total_processing_time_ms += processing_time;
	metrics_.last_request_time_ms = now;

	if (success)
	{
		metrics_.success_count++;
	}
	else
	{
		metrics_.error_count++;

		// Categorize error
		if (error_code == MailboxErrorCode::PARSE_ERROR || error_code == MailboxErrorCode::INVALID_REQUEST)
		{
			metrics_.parse_errors++;
		}
		else if (error_code == MailboxErrorCode::VALIDATION_FAILED)
		{
			metrics_.validation_errors++;
		}
		else if (error_code == MailboxErrorCode::TIMEOUT)
		{
			metrics_.timeout_errors++;
		}
		else
		{
			metrics_.internal_errors++;
		}
	}

	// Per-command counters
	switch (command)
	{
	case MailboxCommand::Publish:
		metrics_.publish_count++;
		break;
	case MailboxCommand::ConsumeNext:
		metrics_.consume_count++;
		break;
	case MailboxCommand::Ack:
		metrics_.ack_count++;
		break;
	case MailboxCommand::Nack:
		metrics_.nack_count++;
		break;
	case MailboxCommand::Status:
		metrics_.status_count++;
		break;
	case MailboxCommand::Health:
		metrics_.health_count++;
		break;
	case MailboxCommand::ListDlq:
	case MailboxCommand::ReprocessDlq:
		metrics_.dlq_count++;
		break;
	case MailboxCommand::BatchPublish:
		metrics_.publish_count++;
		break;
	case MailboxCommand::BatchConsume:
		metrics_.consume_count++;
		break;
	default:
		break;
	}
}

auto MailboxHandler::handle_batch_publish(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		std::string queue = payload.value("queue", "");
		if (queue.empty())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "queue is required");
		}

		if (!payload.contains("messages") || !payload["messages"].is_array())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "messages array is required");
		}

		auto& messages_array = payload["messages"];
		std::vector<MessageEnvelope> envelopes;
		std::string first_failure;

		auto now = current_time_ms();
		const auto [default_priority, default_error] = read_integer(payload, "priority", 0, INT32_MIN, INT32_MAX);
		if (default_error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, *default_error);
		}

		size_t position = 0;
		for (const auto& msg_json : messages_array)
		{
			++position;
			const auto [priority, priority_error] = read_integer(msg_json, "priority", default_priority, INT32_MIN, INT32_MAX);
			const auto [delay_ms, delay_error] = read_integer(msg_json, "delayMs", 0, INT64_MIN, INT64_MAX - now);
			if (priority_error.has_value() || delay_error.has_value())
			{
				return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, std::format("message {} of {}: {}",
					position, messages_array.size(), priority_error.has_value() ? *priority_error : *delay_error));
			}

			MessageEnvelope envelope;
			envelope.message_id = generate_uuid();
			envelope.key = std::format("msg:{}:{}", queue, envelope.message_id);
			envelope.queue = queue;
			envelope.payload_json = msg_json.contains("message") ? msg_json["message"].dump() : msg_json.dump();
			envelope.attributes_json = msg_json.contains("attributes") ? msg_json["attributes"].dump() : "{}";
			envelope.priority = static_cast<int32_t>(priority);
			envelope.created_at_ms = now;
			envelope.available_at_ms = now + delay_ms;

			envelope.target_consumer_id = msg_json.value("targetConsumerId", "");

			// TTL
			auto policy = queue_manager_->get_policy(queue);
			if (policy.has_value() && policy->ttl_sec > 0)
			{
				envelope.expired_at_ms = now + (static_cast<int64_t>(policy->ttl_sec) * 1000);
			}

			// Validate if schema exists
			if (validator_.has_schema(queue))
			{
				auto validation = validator_.validate(envelope);
				if (!validation.valid)
				{
					if (first_failure.empty())
					{
						first_failure = join_errors(validation.errors);
					}
					continue; // Skip invalid messages in batch
				}
			}

			envelopes.push_back(envelope);
		}

		if (envelopes.empty() && !messages_array.empty())
		{
			return build_error_response(request.request_id, MailboxErrorCode::VALIDATION_FAILED,
				std::format("all {} messages failed validation, the first with: {}", messages_array.size(), first_failure));
		}

		auto [success_count, error] = backend_->batch_enqueue(envelopes);

		// Messages dropped by validation reduce envelopes.size() up front and are reported as
		// skipped; a shortfall below that count means the backend failed to persist some — do
		// not report the batch as fully successful in that case. (Defect D-21)
		if (success_count < static_cast<int32_t>(envelopes.size()))
		{
			return build_error_response(request.request_id, enqueue_error_code(error),
				std::format("batch enqueue persisted {} of {} messages: {}",
					success_count, envelopes.size(), error.value_or("backend error")));
		}

		json result;
		result["published"] = success_count;
		result["total"] = static_cast<int32_t>(messages_array.size());
		result["skipped"] = static_cast<int32_t>(messages_array.size()) - static_cast<int32_t>(envelopes.size());

		return build_success_response(request.request_id, result.dump());
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR,
			std::format("batch publish parse error: {}", e.what()));
	}
}

auto MailboxHandler::handle_batch_consume(const MailboxRequest& request) -> MailboxResponse
{
	try
	{
		json payload = json::parse(request.payload_json);

		std::string queue = payload.value("queue", "");
		if (queue.empty())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, "queue is required");
		}

		// Default to the requesting client's id, matching single consume, so the lease owner
		// is consistent between consume and batch-consume flows. (Defect D-30)
		std::string consumer_id = payload.value("consumerId", request.client_id);
		const auto policy = queue_manager_ ? queue_manager_->get_policy(queue) : std::nullopt;
		const auto [visibility_timeout, visibility_error] = read_integer(payload, "visibilityTimeoutSec", default_visibility_timeout(policy), 1, INT32_MAX);
		if (visibility_error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, *visibility_error);
		}
		const auto [max_messages, max_error] = read_integer(payload, "maxMessages", 10, INT64_MIN, INT64_MAX);
		if (max_error.has_value())
		{
			return build_error_response(request.request_id, MailboxErrorCode::INVALID_REQUEST, *max_error);
		}

		auto [results, error] = backend_->batch_lease_next(queue, consumer_id, static_cast<int32_t>(visibility_timeout),
			static_cast<int32_t>(std::clamp<int64_t>(max_messages, 1, 100)));
		if (error.has_value())
		{
			Logger::handle().write(LogTypes::Error, std::format("Batch consume failed for queue {}: {}", queue, error.value()));
			if (results.empty())
			{
				return build_error_response(request.request_id, MailboxErrorCode::INTERNAL_ERROR, error.value());
			}
		}

		json response_data;
		json messages_array = json::array();

		for (const auto& result : results)
		{
			if (result.leased && result.message.has_value() && result.lease.has_value())
			{
				auto& msg = result.message.value();
				auto& lease = result.lease.value();

				json payload_obj;
				json attributes_obj;
				try { payload_obj = parse_json(msg.payload_json); }
				catch (...) { payload_obj = msg.payload_json; }
				try { attributes_obj = parse_json(msg.attributes_json); }
				catch (...) { attributes_obj = msg.attributes_json; }

				json item;
				item["message"] = {
					{ "messageId", msg.message_id },
					{ "messageKey", msg.key },
					{ "queue", msg.queue },
					{ "payload", payload_obj },
					{ "attributes", attributes_obj },
					{ "priority", msg.priority },
					{ "attempt", msg.attempt },
					{ "createdAt", msg.created_at_ms }
				};
				item["lease"] = {
					{ "leaseId", lease.lease_id },
					{ "messageKey", lease.message_key },
					{ "consumerId", lease.consumer_id },
					{ "leaseUntil", lease.lease_until_ms }
				};
				messages_array.push_back(item);
			}
		}

		response_data["messages"] = messages_array;
		response_data["count"] = static_cast<int32_t>(messages_array.size());
		if (error.has_value())
		{
			// Preserve issued lease tokens so a partial batch can still be acknowledged.
			response_data["error"] = { { "code", MailboxErrorCode::INTERNAL_ERROR }, { "message", error.value() } };
		}

		// The error can quote invalid UTF-8, as in write_response_file. A throw here would lose the lease tokens.
		return build_success_response(request.request_id, response_data.dump(-1, ' ', false, json::error_handler_t::replace));
	}
	catch (const json::exception& e)
	{
		return build_error_response(request.request_id, MailboxErrorCode::PARSE_ERROR,
			std::format("batch consume parse error: {}", e.what()));
	}
}
