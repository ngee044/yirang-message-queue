#include "Logger.h"

#include "File.h"
#include "Converter.h"

#include <tuple>
#include <chrono>
#include <fcntl.h>
#include <iostream>
#include <filesystem>
#include <codecvt>
#include <fstream>
#include <format>

#if defined(__unix__) || defined(__APPLE__)
#include <unistd.h>
#endif

namespace Utilities
{
	Logger::Logger(void)
		: log_name_("log")
		, max_file_size_(2097152)
		, life_cycle_period_(7)
		, thread_(nullptr)
		, file_mode_(LogTypes::Information)
		, console_mode_(LogTypes::Error)
		, database_mode_(false)
		, write_interval_(0)
		, max_lines_(10000)
		, file_backup_mode_(false)
	{
		log_root("");

		log_types_ = std::max(file_mode_, console_mode_);
	}

	Logger::~Logger(void) { stop(); }

	void Logger::life_cycle(const uint16_t& cycle) { life_cycle_period_ = cycle; }

	uint16_t Logger::life_cycle(void) const { return life_cycle_period_; }

	void Logger::max_file_size(const size_t& size) { max_file_size_.store(size); }

	size_t Logger::max_file_size(void) const { return max_file_size_.load(); }

	void Logger::max_lines(const size_t& line_count) { max_lines_ = line_count; }

	size_t Logger::max_lines(void) const { return max_lines_; }

	void Logger::locale_mode(const std::locale& mode)
	{
		locale_ = mode;

		std::wcout.imbue(locale_);
	}

	std::locale Logger::locale_mode(void) const { return locale_; }

	void Logger::log_root(const std::string& root)
	{
		log_root_ = root;

		if (log_root_.empty())
		{
			// Without ec, current_path() throws if the working folder is gone.
			std::error_code ec;
			const auto folder = std::filesystem::current_path(ec);
			log_root_ = ec ? "." : folder.string();
		}

		// write_log() concatenates log_root_ with the file name, so a root without a trailing
		// separator ("./logs") wrote "./logsMainMQ_<date>.log" — outside the Docker log volume.
		// File::open creates the directory on demand, so none is created here. (D-57)
		if (log_root_.back() != '/' && log_root_.back() != '\\')
		{
			log_root_.push_back('/');
		}
	}

	std::string Logger::log_root(void) const { return log_root_; }

	void Logger::file_mode(const LogTypes& mode)
	{
		file_mode_ = mode;

		log_types_ = std::max(file_mode_, console_mode_);
	}

	LogTypes Logger::file_mode(void) const { return file_mode_; }

	void Logger::console_mode(const LogTypes& mode)
	{
		console_mode_ = mode;

		log_types_ = std::max(file_mode_, console_mode_);
	}

	LogTypes Logger::console_mode(void) const { return console_mode_; }

	void Logger::database_mode(const bool& mode) { database_mode_ = mode; }

	bool Logger::database_mode(void) const { return database_mode_; }

	void Logger::write_interval(const uint16_t& milli_seconds) { write_interval_ = milli_seconds; }

	uint16_t Logger::write_interval(void) const { return write_interval_; }

	void Logger::set_notification_for_database(const std::function<bool(const std::string&, const std::vector<std::string>&)>& notification)
	{
		notification_ = notification;
	}

	void Logger::start(const std::string& name)
	{
		stop();

		log_name_ = name;

		thread_stop_.store(false);

#if defined(__unix__) || defined(__APPLE__)
		// The next file to be opened would get the descriptor of a closed standard output, and the console log with it.
		if (::fcntl(STDOUT_FILENO, F_GETFD) < 0)
		{
			const int fd = ::open("/dev/null", O_WRONLY);
			if (fd >= 0 && fd != STDOUT_FILENO)
			{
				::dup2(fd, STDOUT_FILENO);
				::close(fd);
			}
		}
#endif

		thread_ = std::make_unique<std::thread>(&Logger::run, this);
	}

	std::chrono::time_point<std::chrono::high_resolution_clock> Logger::chrono_start(void) const { return std::chrono::high_resolution_clock::now(); }

	void Logger::write(const LogTypes& type, const std::string& message, const std::optional<std::chrono::time_point<std::chrono::high_resolution_clock>>& time)
	{
		std::scoped_lock<std::mutex> guard(mutex_);

		if (thread_stop_.load())
		{
			return;
		}

		// The database takes every level. Without it, a record above the console and file level has no output.
		if (type > log_types_ && !database_mode_)
		{
			return;
		}

		messages_.push_back(std::dynamic_pointer_cast<Log>(std::make_shared<StringLog>(type, message, time)));

		if (write_interval_ == 0)
		{
			condition_.notify_one();
		}
	}

	void Logger::write(const LogTypes& type, const std::wstring& message, const std::optional<std::chrono::time_point<std::chrono::high_resolution_clock>>& time)
	{
		std::scoped_lock<std::mutex> guard(mutex_);

		if (thread_stop_.load())
		{
			return;
		}

		if (type > log_types_ && !database_mode_)
		{
			return;
		}

		messages_.push_back(std::dynamic_pointer_cast<Log>(std::make_shared<WStringLog>(type, message, time)));

		if (write_interval_ == 0)
		{
			condition_.notify_one();
		}
	}

	void Logger::write(const LogTypes& type, const std::u16string& message, const std::optional<std::chrono::time_point<std::chrono::high_resolution_clock>>& time)
	{
		std::scoped_lock<std::mutex> guard(mutex_);

		if (thread_stop_.load())
		{
			return;
		}

		if (type > log_types_ && !database_mode_)
		{
			return;
		}

		messages_.push_back(std::dynamic_pointer_cast<Log>(std::make_shared<U16StringLog>(type, message, time)));

		if (write_interval_ == 0)
		{
			condition_.notify_one();
		}
	}

	void Logger::write(const LogTypes& type, const std::u32string& message, const std::optional<std::chrono::time_point<std::chrono::high_resolution_clock>>& time)
	{
		std::scoped_lock<std::mutex> guard(mutex_);

		if (thread_stop_.load())
		{
			return;
		}

		if (type > log_types_ && !database_mode_)
		{
			return;
		}

		messages_.push_back(std::dynamic_pointer_cast<Log>(std::make_shared<U32StringLog>(type, message, time)));

		if (write_interval_ == 0)
		{
			condition_.notify_one();
		}
	}

	void Logger::stop(void)
	{
		if (thread_ == nullptr)
		{
			return;
		}

		{
			// run() checks thread_stop_ under mutex_ and then waits. Without the lock this wake-up
			// could fall in between and be lost, and the join below would never return.
			std::scoped_lock<std::mutex> guard(mutex_);

			thread_stop_.store(true);
			condition_.notify_one();
		}

		if (thread_->joinable())
		{
			thread_->join();
		}
		thread_.reset();

		thread_stop_.store(false);
	}

	void Logger::run(void)
	{
		check_life_cycle();

		write_log({ std::dynamic_pointer_cast<Log>(std::make_shared<StringLog>(LogTypes::None, "[START]")) });
		while (true)
		{
			std::unique_lock<std::mutex> unique(mutex_);

			if (write_interval_ == 0)
			{
				condition_.wait(unique, [this]() { return thread_stop_.load() || !messages_.empty(); });
			}
			else
			{
				condition_.wait_for(unique, std::chrono::milliseconds(write_interval_), [this]() { return thread_stop_.load() || !messages_.empty(); });
			}

			std::vector<std::shared_ptr<Log>> messages;
			messages.swap(messages_);
			const bool stopping = thread_stop_.load();
			unique.unlock();

			if (!messages.empty())
			{
				write_log(messages);
			}

			if (stopping && messages.empty())
			{
				break;
			}
		}
		write_log({ std::dynamic_pointer_cast<Log>(std::make_shared<StringLog>(LogTypes::None, "[STOP]")) });

		check_life_cycle();
	}

	auto Logger::write_log(const std::vector<std::shared_ptr<Log>>& messages) -> void
	{
		const auto now = std::chrono::system_clock::now();
		std::string file_name = std::format("{}{}_{:%Y-%m-%d}", log_root_, log_name_, now);

		const auto [console_messages, file_messages, database_messages] = convert_log(messages);

		write_console(console_messages);
		write_database(database_messages);
		auto removed_lines = write_file(std::format("{}.log", file_name), file_messages);

		if (!file_backup_mode_)
		{
			return;
		}

		if (max_lines_ > 0)
		{
			backup_file(removed_lines, std::format("{}.backup", file_name));
			return;
		}

		backup_file(std::format("{}.log", file_name), std::format("{}.backup", file_name));
	}

	std::tuple<std::vector<std::string>, std::vector<std::string>, std::vector<std::string>> Logger::convert_log(const std::vector<std::shared_ptr<Log>>& messages)
	{
		std::string temp_json;
		std::string temp_string;
		std::vector<std::string> database_messages;
		std::vector<std::string> console_messages;
		std::vector<std::string> file_messages;
		for (auto& message : messages)
		{
			temp_json = message->to_json();
			temp_string = message->to_string();

			database_messages.push_back(temp_json);

			if (message->log_type() <= console_mode_)
			{
				console_messages.push_back(temp_string);
			}

			if (message->log_type() <= file_mode_)
			{
				file_messages.push_back(temp_string);
			}
		}

		return { console_messages, file_messages, database_messages };
	}

	void Logger::write_console(const std::vector<std::string>& messages)
	{
		if (console_mode_ == LogTypes::None)
		{
			return;
		}

		if (messages.empty())
		{
			return;
		}

		// After a write has failed, as on a full disk, the stream drops everything until its error is cleared.
		std::cout.clear();
		for (const auto& msg : messages)
		{
			std::cout << msg;
		}

		// A file or a pipe gets nothing before the buffer is full, and a killed process loses what is in it.
		std::cout.flush();
	}

	void Logger::write_database(const std::vector<std::string>& messages)
	{
		if (!database_mode_)
		{
			return;
		}

		if (notification_ == nullptr)
		{
			return;
		}

		if (messages.empty())
		{
			return;
		}

		notification_(log_name_, messages);
	}

	std::deque<std::string> Logger::write_file(const std::string& target_path, const std::vector<std::string>& messages)
	{
		std::deque<std::string> removed_lines;

		if (file_mode_ == LogTypes::None)
		{
			return removed_lines;
		}

		if (messages.empty())
		{
			return removed_lines;
		}

		if (max_lines_ == 0)
		{
			File file;
			const auto open_result = file.open(target_path, std::ios::out | std::ios::app, locale_);
			if (open_result)
			{
				file.write_lines(messages);
				file.close();
			}

			return removed_lines;
		}

		File file;
		std::deque<std::string> read_lines;
		const auto open_result = file.open(target_path, std::ios::in, locale_);
		if (open_result)
		{
			const auto read_result = file.read_lines();
			file.close();

			if (read_result)
			{
				read_lines = read_result.value();
			}
		}

		for (const auto& message : messages)
		{
			if (read_lines.size() >= max_lines_)
			{
				removed_lines.push_back(read_lines.front());
				read_lines.pop_front();
			}
			read_lines.push_back(message);
		}

		file.open(target_path, std::ios::out | std::ios::trunc, locale_);
		file.write_lines(read_lines);
		file.close();

		return removed_lines;
	}

	void Logger::backup_file(const std::string& source_path, const std::string& backup_path)
	{
		if (file_mode_ == LogTypes::None)
		{
			return;
		}

		if (!std::filesystem::exists(source_path))
		{
			return;
		}

		if (std::filesystem::file_size(source_path) < max_file_size_.load())
		{
			return;
		}

		File source;
		source.open(source_path, std::ios::in | std::ios::binary, locale_);
		auto read_result = source.read_bytes();
		if (!read_result)
		{
			return;
		}
		source.close();

		File backup;
		backup.open(backup_path, std::ios::out | std::ios::binary | std::ios::app, locale_);
		backup.write_bytes(read_result.value());
		backup.close();

		std::filesystem::resize_file(source_path, 0);
	}

	void Logger::backup_file(const std::deque<std::string>& source_data, const std::string& backup_path)
	{
		if (file_mode_ == LogTypes::None)
		{
			return;
		}

		if (source_data.empty())
		{
			return;
		}

		File backup;
		backup.open(backup_path, std::ios::out | std::ios::app, locale_);
		backup.write_lines(source_data, true);
		backup.close();
	}

	std::string Logger::check_life_cycle(const std::string& previous_check_flag)
	{
		const auto now = std::chrono::system_clock::now();
		std::string current = std::format("{:%Y-%m-%d}", now);
		if (current == previous_check_flag)
		{
			return previous_check_flag;
		}

		// This runs on the writer thread, where an exception ends the process.
		std::error_code ec;
		std::filesystem::path targetDir(log_root_);
		if (std::filesystem::exists(log_root_, ec) != true)
		{
			return previous_check_flag;
		}

		std::string extension;
		std::chrono::system_clock::time_point file_time;
		std::filesystem::directory_iterator iterator(targetDir, ec), endItr;

		for (; iterator != endItr; iterator.increment(ec))
		{
			if (std::filesystem::is_regular_file(iterator->path(), ec) != true)
			{
				continue;
			}

			if (iterator->path().extension().string().compare(".log") != 0)
			{
				continue;
			}

			const auto last_write = std::filesystem::last_write_time(iterator->path(), ec);
			if (ec)
			{
				continue;
			}

			// Use the file clock's own now(): mixing system_clock and file_clock epochs (they
			// differ on libstdc++) made every .log look decades old and be deleted at startup. (D-08)
			auto hours = std::chrono::duration_cast<std::chrono::hours>(
				std::filesystem::file_time_type::clock::now() - last_write);

			if ((hours.count() / 24) > life_cycle_period_.load())
			{
				std::filesystem::remove(iterator->path(), ec);
			}
		}

		return std::format("{:%Y-%m-%d}", std::chrono::system_clock::now());
	}

#pragma region Handle
	std::unique_ptr<Logger> Logger::handle_;
	std::once_flag Logger::once_;

	Logger& Logger::handle(void)
	{
		std::call_once(once_, []() { handle_.reset(new Logger); });

		return *handle_.get();
	}

	void Logger::destroy(void) { handle_.reset(); }
#pragma endregion
}
