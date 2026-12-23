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
