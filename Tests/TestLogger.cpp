#include "Log.h"
#include "Logger.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <format>
#include <future>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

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
