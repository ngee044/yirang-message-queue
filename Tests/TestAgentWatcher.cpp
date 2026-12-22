#include "QueueWatcher.h"
#include "TempDir.h"
#include "ThreadWorker.h"
#include <gtest/gtest.h>
#include <deque>
#include <fstream>
#include <future>

using namespace Agent;

namespace
{
// Each health call starts a cycle and takes the next DLQ count; nullopt fails the whole cycle.
class CycleClient final : public IMqClient
{
public:
	std::deque<std::optional<int>> cycles;
	std::string failure = "TIMEOUT";

	auto call(const std::string& command, const Json&) -> Reply override
	{
		if (command == "health")
		{
			if (cycles.empty())
			{
				ADD_FAILURE() << "unexpected poll";
				return {false, true, nullptr, "TIMEOUT", "timeout"};
			}
			dlq_ = cycles.front();
			cycles.pop_front();
		}
		if (!dlq_)
		{
			return {false, failure == "TIMEOUT", nullptr, failure, "no reply"};
		}
		if (command == "health")
		{
			return {true, false, Json::object(), {}, {}};
		}
		if (command == "status")
		{
			return {true, false, {{"metrics", {{"ready", 0}, {"delayed", 0}, {"inflight", 0}, {"dlq", *dlq_}}}}, {}, {}};
		}
		if (command == "list_dlq")
		{
			Json messages = Json::array();
			for (int index = 0; index < *dlq_; ++index)
			{
				messages.push_back({{"messageKey", std::format("key-{}", index)}});
			}
			return {true, false, {{"messages", messages}}, {}, {}};
		}
		return {false, false, nullptr, "ERR_INTERNAL", "not scripted"};
	}

	auto counters(void) -> Counters override
	{
		return {};
	}

private:
	std::optional<int> dlq_;
};

class Sink final : public IReportSink
{
public:
	std::vector<Json> events;
	std::function<Result(void)> on_event = []() -> Result { return {}; };

	auto event(const Json& row) -> Result override
	{
		events.push_back(row);
		return on_event();
	}

	auto report(Json) -> Result override
	{
		return {};
	}
};

struct Fixture
{
	AgentConfigurations config;
	AgentEventQueue queue;
	Sink sink;
	std::shared_ptr<Thread::ThreadPool> pool = std::make_shared<Thread::ThreadPool>("AgentWatcherTest");

	Fixture(void)
	{
		config.interval = std::chrono::milliseconds(1);
		config.rules.cooldown_ms = 0;
		config.rules.thresholds["q"] = 0;
		pool->push(std::make_shared<Thread::ThreadWorker>(
			std::vector<Thread::JobPriorities>{Thread::JobPriorities::LongTerm}, "watcher_worker"));
		EXPECT_TRUE(pool->start());
	}

	auto run(QueueWatcher& watcher) -> void
	{
		EXPECT_TRUE(watcher.start());
		while (!watcher.wait_for_exit())
		{
		}
		EXPECT_TRUE(pool->stop(true));
	}
};
} // namespace

// TC-AGT-16
TEST(AgentWatcherTest, MissedReplyKeepsDlqBaseline)
{
	Fixture f;
	CycleClient client;
	client.cycles = {0, std::nullopt, 1, 1};
	f.config.max_cycles = 4;
	QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [] { return int64_t{0}; });
	f.run(watcher);
	EXPECT_FALSE(watcher.failed());
	ASSERT_EQ(f.sink.events.size(), 1u);
	const auto& event = f.sink.events.front();
	EXPECT_EQ(event["kind"], "dlq.increased");
	EXPECT_EQ(event["payload"]["previous"], 0);
	EXPECT_EQ(event["payload"]["current"], 1);
	EXPECT_EQ(event["payload"]["newKeys"], Json::array({"key-0"}));
	EXPECT_EQ(event["payload"]["partialKeys"], false);
}

// TC-AGT-17
TEST(AgentWatcherTest, UnwritableMailboxFailsButSilentDaemonDoesNot)
{
	TempDir temp;
	const auto blocked = temp.path_obj() / "file";
	std::ofstream(blocked) << "not a directory";
	{
		Fixture f;
		f.config.ipc = {blocked.string(), "requests", "responses", 50};
		f.config.max_cycles = 2;
		MailboxMqClient client(f.config.ipc, "agent");
		QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [] { return int64_t{0}; });
		f.run(watcher);
		EXPECT_TRUE(watcher.failed());
	}
	Fixture f;
	f.config.ipc = {(temp.path_obj() / "ipc").string(), "requests", "responses", 50};
	f.config.max_cycles = 2;
	MailboxMqClient client(f.config.ipc, "agent");
	QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [] { return int64_t{0}; });
	f.run(watcher);
	EXPECT_FALSE(watcher.failed());
	ASSERT_EQ(f.sink.events.size(), 1u);
	EXPECT_EQ(f.sink.events.front()["kind"], "daemon.unreachable");
}

// TC-AGT-17: once started, a failed request write counts like a missed reply.
TEST(AgentWatcherTest, WriteFailureAfterStartKeepsWatching)
{
	Fixture f;
	CycleClient client;
	client.failure = "TRANSPORT";
	client.cycles = {0, std::nullopt, 1, std::nullopt, std::nullopt};
	f.config.max_cycles = 5;
	QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [] { return int64_t{0}; });
	f.run(watcher);
	EXPECT_FALSE(watcher.failed());
	ASSERT_EQ(f.sink.events.size(), 2u);
	EXPECT_EQ(f.sink.events[0]["kind"], "dlq.increased");
	EXPECT_EQ(f.sink.events[1]["kind"], "daemon.unreachable");
}

// TC-AGT-18
TEST(AgentWatcherTest, EventWriteFailureDuringStopIsReported)
{
	Fixture f;
	CycleClient client;
	client.cycles = {0, 1};
	std::promise<void> writing;
	std::promise<void> stopped;
	f.sink.on_event = [&]() -> Result
	{
		writing.set_value();
		stopped.get_future().wait();
		return std::unexpected("disk full");
	};
	QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [] { return int64_t{0}; });
	ASSERT_TRUE(watcher.start());
	writing.get_future().wait();
	watcher.stop();
	stopped.set_value();
	EXPECT_TRUE(f.pool->stop(true));
	EXPECT_TRUE(watcher.failed());
	EXPECT_TRUE(f.queue.begin_dequeue(1).empty());
}
