#include "Log.h"
#include "Logger.h"
#include "TestHelpers.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <format>
#include <fstream>
#include <future>
#include <iostream>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <unistd.h>
#endif

using namespace Utilities;

// ============================================================
// Logger::run() concurrency (Logger.cpp:226)
//
// run() previously read messages_ in the loop condition without holding mutex_
// while write() mutated it under lock — a data race. This test drives many
// concurrent writers while the drain loop runs actively (write_interval > 0) and
// asserts every message reaches the sink (delivered via the database callback,
// which is independent of file path / log level).
// ============================================================

TEST(LoggerTest, ConcurrentWritesAreAllDelivered)
{
	std::atomic<int> delivered{ 0 };

	auto& log = Logger::handle();
	log.console_mode(LogTypes::None);
	log.file_mode(LogTypes::None);
	log.database_mode(true);
	log.write_interval(5); // active periodic draining: run() loops concurrently with writers
	log.set_notification_for_database(
		[&delivered](const std::string&, const std::vector<std::string>& messages) -> bool
		{
			delivered.fetch_add(static_cast<int>(messages.size()));
			return true;
		});

	log.start("concurrency");

	constexpr int thread_count = 8;
	constexpr int per_thread = 200;

	std::vector<std::thread> workers;
	for (int t = 0; t < thread_count; ++t)
	{
		workers.emplace_back(
			[&log, t]()
			{
				for (int i = 0; i < per_thread; ++i)
				{
					log.write(LogTypes::Information, std::format("MARK t{} n{}", t, i));
				}
			});
	}

	for (auto& worker : workers)
	{
		worker.join();
	}

	log.stop(); // drains any remaining queued messages before returning

	// All data messages must be delivered (the [START]/[STOP] markers add a few more).
	EXPECT_GE(delivered.load(), thread_count * per_thread);

	log.set_notification_for_database(nullptr);
	log.database_mode(false);
}

// ============================================================
// Logger::stop() wake-up
//
// run() checks the stop flag and then waits. stop() used to set the flag and notify without
// mutex_, so a wake-up that fell in between was lost and the join never returned. The callback
// runs just before that gap, and calling stop() a nanosecond later each round sweeps across it.
// The sweep repeats because a single pass sometimes misses the gap. With one CPU it is hardly
// ever hit, so a pass there proves little.
// ============================================================

TEST(LoggerTest, StopAlwaysEndsTheWriter)
{
	std::promise<void> finished;
	std::thread watchdog(
		[done = finished.get_future()]()
		{
			if (done.wait_for(std::chrono::seconds(60)) == std::future_status::timeout)
			{
				std::cerr << "Logger::stop() did not return" << std::endl;
				std::_Exit(EXIT_FAILURE); // Nothing else can end the join inside stop().
			}
		});

	std::atomic<bool> written{ false };

	auto& log = Logger::handle();
	log.console_mode(LogTypes::None);
	log.file_mode(LogTypes::None);
	log.log_root("no-such-directory"); // start() and stop() scan it for old logs every round
	log.database_mode(true);
	log.write_interval(0);
	log.set_notification_for_database(
		[&written](const std::string&, const std::vector<std::string>&) -> bool
		{
			written.store(true);
			return true;
		});

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
	for (int round = 0; round < 5000 && std::chrono::steady_clock::now() < deadline; ++round)
	{
		written.store(false);
		log.start("stop");
		while (!written.load())
		{
			std::this_thread::yield();
		}

		const auto stop_at = std::chrono::steady_clock::now() + std::chrono::nanoseconds(round % 1000);
		while (std::chrono::steady_clock::now() < stop_at)
		{
		}
		log.stop();
	}

	finished.set_value();
	watchdog.join();

	log.set_notification_for_database(nullptr);
	log.database_mode(false);
}

// ============================================================
// Logger::write() level check
//
// write() used to queue every record and wake the writer only for those within the console and
// file level. The rest stayed in memory, so an idle daemon kept growing. The database callback
// takes every level, so it shows what write() queued while nothing else wanted the records.
// ============================================================

TEST(LoggerTest, RecordsWithoutAnOutputAreNotQueued)
{
	std::string queued;

	auto& log = Logger::handle();
	log.console_mode(LogTypes::Error);
	log.file_mode(LogTypes::None);
	log.database_mode(false);

	// The writer is not running yet, so whatever is queued now arrives after start().
	log.write(LogTypes::Error, "within the level");
	log.write(LogTypes::Information, "above the level");
	log.write(LogTypes::Information, std::wstring(L"above the level"));
	log.write(LogTypes::Information, std::u16string(u"above the level"));
	log.write(LogTypes::Information, std::u32string(U"above the level"));

	log.console_mode(LogTypes::None);
	log.database_mode(true);
	log.set_notification_for_database(
		[&queued](const std::string&, const std::vector<std::string>& messages) -> bool
		{
			for (const auto& message : messages)
			{
				queued += message;
			}
			return true;
		});
	log.start("level");
	log.stop();

	EXPECT_NE(queued.find("within the level"), std::string::npos);
	EXPECT_EQ(queued.find("above the level"), std::string::npos);

	log.set_notification_for_database(nullptr);
	log.database_mode(false);
}

TEST(LoggerTest, DatabaseRecordsOfAnyLevelWakeTheWriter)
{
	std::promise<void> delivered;

	auto& log = Logger::handle();
	log.console_mode(LogTypes::None);
	log.file_mode(LogTypes::None);
	log.database_mode(true);
	log.write_interval(0);
	log.set_notification_for_database(
		[&delivered](const std::string&, const std::vector<std::string>& messages) -> bool
		{
			if (messages.front().find("above the level") != std::string::npos)
			{
				delivered.set_value();
			}
			return true;
		});
	log.start("database");
	std::this_thread::sleep_for(std::chrono::milliseconds(100)); // let the writer reach its wait
	log.write(LogTypes::Packet, "above the level");

	EXPECT_EQ(delivered.get_future().wait_for(std::chrono::seconds(10)), std::future_status::ready);

	log.stop();
	log.set_notification_for_database(nullptr);
	log.database_mode(false);
}

// ============================================================
// Log::create_json() with invalid UTF-8
//
// A JSON parse error quotes the bytes it rejected, so a message can end in part of a character.
// The serializer threw on such a message. On the writer thread that ended the process.
// ============================================================

TEST(LoggerTest, InvalidUtf8IsReplacedInJson)
{
	const auto broken = StringLog(LogTypes::Error, "last read: '\xed'").to_json();
	EXPECT_NE(broken.find("last read: '\xef\xbf\xbd'"), std::string::npos) << broken;

	const auto valid = StringLog(LogTypes::Error, "한글").to_json();
	EXPECT_NE(valid.find("한글"), std::string::npos) << valid;
}

// ============================================================
// Logger::check_life_cycle() beside files it cannot use
//
// The writer removes expired logs when it starts and stops. A file system error thrown there, for
// example on a link to itself or on a log that another program had just removed, ended the process.
// ============================================================

TEST(LoggerTest, ExpiredLogsAreRemovedBesideUnreadableLinks)
{
	TempDir temp("logger_test_");
	const auto folder = temp.path_obj();
	const auto expired_log = [&folder](int index) { return folder / std::format("expired-{}.log", index); };
	const auto month_ago = std::filesystem::file_time_type::clock::now() - std::chrono::days(30);
	for (int index = 0; index < 8; ++index)
	{
		add_unreadable_link(folder, index);
		std::ofstream(expired_log(index)) << "expired";
		std::filesystem::last_write_time(expired_log(index), month_ago);
	}
	std::ofstream(folder / "recent.log") << "recent";
	std::ofstream(folder / "far.log") << "far";
#ifndef _WIN32
	// libstdc++ reads a file time through its system clock, which ends in 2262, so this time, in 2446,
	// cannot be read there. Cut to 32 bits it is in 2038, which has not expired either.
	const timespec far_time[2] = { {}, { static_cast<time_t>(0x3'7FFF'FFFF), 0 } };
	ASSERT_EQ(utimensat(AT_FDCWD, (folder / "far.log").c_str(), far_time, 0), 0);
#endif

	auto& log = Logger::handle();
	log.console_mode(LogTypes::None);
	log.file_mode(LogTypes::None);
	// The second folder is a link to itself.
	for (const auto& root : { folder, folder / "loop-0.json" })
	{
		log.log_root(root.string());
		log.start("life-cycle");
		log.stop();
	}

	for (int index = 0; index < 8; ++index)
	{
		EXPECT_FALSE(std::filesystem::exists(expired_log(index))) << index;
	}
	EXPECT_TRUE(std::filesystem::exists(folder / "recent.log"));
	EXPECT_TRUE(std::filesystem::exists(folder / "far.log"));
}

// The daemon and the clients clean up the same folder. The gap between two looks at a file is short,
// so one round seldom hits it.
TEST(LoggerTest, LogsRemovedMeanwhileAreSkipped)
{
	TempDir temp("logger_test_");
	const auto month_ago = std::filesystem::file_time_type::clock::now() - std::chrono::days(30);

	auto& log = Logger::handle();
	log.console_mode(LogTypes::None);
	log.file_mode(LogTypes::None);
	log.log_root(temp.path());
	for (int round = 0; round < 50; ++round)
	{
		std::vector<std::filesystem::path> logs;
		for (int index = 0; index < 40; ++index)
		{
			logs.push_back(temp.path_obj() / std::format("{}.log", index));
			std::ofstream{ logs.back() };
			std::filesystem::last_write_time(logs.back(), month_ago);
		}

		const auto other = std::async(std::launch::async,
			[&logs]()
			{
				std::error_code ec;
				for (std::size_t index = 0; index < logs.size(); index += 2)
				{
					std::filesystem::remove(logs[index], ec);
				}
			});
		log.start("life-cycle");
		log.stop();
	}
	EXPECT_TRUE(std::filesystem::is_empty(temp.path_obj()));
}

// The disk of a redirected console may be full for a while.
TEST(LoggerTest, ConsoleRecoversFromAFailedWrite)
{
	TempDir temp("logger_test_");
	auto& log = Logger::handle();
	log.log_root(temp.path());
	log.console_mode(LogTypes::Information);
	log.file_mode(LogTypes::None);

	testing::internal::CaptureStdout();
	std::cout.setstate(std::ios::badbit);
	log.start("console");
	log.write(LogTypes::Information, "written after the failure");
	log.stop();
	std::cout.clear();
	const auto output = testing::internal::GetCapturedStdout();
	log.console_mode(LogTypes::None);

	EXPECT_NE(output.find("written after the failure"), std::string::npos) << output;
}

#ifndef _WIN32
// A program started with ">&-" has no standard output, and the next file it opens would get that descriptor.
TEST(LoggerTest, ClosedConsoleDoesNotReachOtherFiles)
{
	TempDir temp("logger_test_");
	const auto path = temp.path_obj() / "request.json";
	auto& log = Logger::handle();
	log.log_root(temp.path());
	log.console_mode(LogTypes::Information);
	log.file_mode(LogTypes::None);

	// If the standard input is closed too, the logger's /dev/null gets that descriptor and has to move.
	for (const bool close_input : { false, true })
	{
		// A plain dup() could take the descriptor of a standard input that is already closed.
		const int console = fcntl(STDOUT_FILENO, F_DUPFD, 3);
		ASSERT_GE(console, 0);
		const int input = close_input ? fcntl(STDIN_FILENO, F_DUPFD, 3) : -1;
		close(STDOUT_FILENO);
		if (input >= 0)
		{
			close(STDIN_FILENO);
		}
		log.start("console");
		{
			std::ofstream file(path);
			file << "{}" << std::flush;
			log.write(LogTypes::Information, "not for the file");
			log.stop();
		}
		dup2(console, STDOUT_FILENO);
		close(console);
		if (input >= 0)
		{
			dup2(input, STDIN_FILENO);
			close(input);
		}

		std::string content;
		std::getline(std::ifstream(path), content, '\0');
		EXPECT_EQ(content, "{}") << "standard input closed too: " << close_input;
	}
	log.console_mode(LogTypes::None);
}
#endif

TEST(LoggerTest, EmptyLogRootNeedsNoWorkingFolder)
{
	const auto kept = std::filesystem::current_path();
	{
		TempDir temp("logger_test_");
		std::filesystem::current_path(temp.path_obj());
	}
	EXPECT_NO_THROW(Logger::handle().log_root(""));
	std::filesystem::current_path(kept);
#ifndef _WIN32
	// Windows keeps the working folder of a process, so there the path is known.
	EXPECT_EQ(Logger::handle().log_root(), "./");
#endif

	// Otherwise the logs stay in the folder of this moment, wherever the process goes later.
	Logger::handle().log_root("");
	EXPECT_EQ(std::filesystem::path(Logger::handle().log_root()), kept / "");
}
