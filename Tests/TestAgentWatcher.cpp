#include "QueueWatcher.h"
#include "TempDir.h"
#include "ThreadWorker.h"
#include <gtest/gtest.h>
#include <deque>
#include <fstream>
#include <future>
#include <thread>

using namespace Agent;

namespace
{
// Each health call starts a cycle and takes the next DLQ count; nullopt fails the whole cycle.
class CycleClient final : public IMqClient
{
public:
	std::deque<std::optional<int>> cycles;
	std::string failure = "TIMEOUT";
	// This command alone cannot be written from the given cycle on.
	std::string unwritable;
	int unwritable_from = 1;
	// status alone fails in every cycle with this code.
	std::string status_failure;
	// list_dlq answers in the second cycle with this many keys instead of the status count.
	std::optional<int> listed;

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
			++cycle_;
		}
		if (command == unwritable && cycle_ >= unwritable_from)
		{
			return {false, false, nullptr, "TRANSPORT", "failed to write request"};
		}
		if (!dlq_)
		{
			return {false, failure == "TIMEOUT", nullptr, failure, "no reply"};
		}
		if (command == "health")
		{
			return {true, false, Json::object(), {}, {}};
		}
		if (command == "status" && !status_failure.empty())
		{
			return {false, status_failure == "TIMEOUT", nullptr, status_failure, "/private/path"};
		}
		if (command == "status")
		{
			return {true, false, {{"metrics", {{"ready", 0}, {"delayed", 0}, {"inflight", 0}, {"dlq", *dlq_}}}}, {}, {}};
		}
		if (command == "list_dlq")
		{
			Json messages = Json::array();
			const int count = cycle_ == 2 ? listed.value_or(*dlq_) : *dlq_;
			for (int index = 0; index < count; ++index)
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
	int cycle_ = 0;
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

// TC-AGT-16: status and list_dlq are two requests, so their counts can differ.
TEST(AgentWatcherTest, DlqListMayDifferFromCount)
{
	struct Case
	{
		int counted, listed;
		Json keys;
		bool partial;
	};
	// A dead letter that arrived in between is reported at once; an unreadable one still raises the count.
	for (const auto& expected : {Case{1, 2, {"key-1"}, false}, Case{2, 1, Json::array(), true}})
	{
		Fixture f;
		CycleClient client;
		client.cycles = {1, expected.counted, 2};
		client.listed = expected.listed;
		f.config.max_cycles = 3;
		QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [] { return int64_t{0}; });
		f.run(watcher);
		ASSERT_EQ(f.sink.events.size(), 1u) << expected.counted;
		const auto& payload = f.sink.events.front()["payload"];
		EXPECT_EQ(payload["previous"], 1);
		EXPECT_EQ(payload["current"], 2);
		EXPECT_EQ(payload["newKeys"], expected.keys);
		EXPECT_EQ(payload["partialKeys"], expected.partial);
	}
}

// TC-AGT-21: missed replies right before the suppressed growth and right before the cooldown ends.
TEST(AgentWatcherTest, SuppressedDlqIncreaseIsReportedAfterCooldown)
{
	Fixture f;
	CycleClient client;
	client.cycles = {0, 1, std::nullopt, 4, 4, std::nullopt, 4, 4, 4, 4, 4, 4, 4};
	f.config.max_cycles = 13;
	f.config.rules.cooldown_ms = 5;
	int64_t now = 0;
	QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [&now] { return now++; });
	f.run(watcher);
	EXPECT_FALSE(watcher.failed());
	ASSERT_EQ(f.sink.events.size(), 2u);
	EXPECT_EQ(f.sink.events[0]["ts"], 1);
	EXPECT_EQ(f.sink.events[0]["payload"]["current"], 1);
	const auto& event = f.sink.events[1];
	EXPECT_EQ(event["kind"], "dlq.increased");
	EXPECT_EQ(event["ts"], 6);
	EXPECT_EQ(event["payload"]["previous"], 1);
	EXPECT_EQ(event["payload"]["current"], 4);
	EXPECT_EQ(event["payload"]["newKeys"], Json::array({"key-1", "key-2", "key-3"}));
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
		// The daemon never saw the request, so nothing may be subtracted from its totals.
		const auto count = client.counters()["health"];
		EXPECT_EQ(count.sent, 0);
		EXPECT_EQ(count.errors, 0);
		EXPECT_EQ(count.timeouts, 0);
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
	EXPECT_EQ(client.counters()["health"].sent, 2);
	EXPECT_EQ(client.counters()["health"].timeouts, 2);
}

// TC-AGT-17: a request that cannot be encoded was not sent either.
TEST(AgentWatcherTest, RequestThatIsNotUtf8CountsAsUnsent)
{
	TempDir temp;
	MailboxMqClient client({temp.path(), "requests", "responses", 50}, "\xc7\xd1");
	const auto reply = client.call("health", Json::object());
	EXPECT_EQ(reply.error_code, "TRANSPORT");
	EXPECT_NE(reply.error_message.find("invalid UTF-8"), std::string::npos) << reply.error_message;
	EXPECT_EQ(client.counters()["health"].sent, 0);
	EXPECT_TRUE(std::filesystem::is_empty(temp.path_obj()));
}

// TC-AGT-17: an answer that cannot be read is damaged, not missing. It ended the program on Linux.
TEST(AgentWatcherTest, UnreadableResponseIsNotATimeout)
{
	TempDir temp;
	const auto requests = temp.path_obj() / "requests";
	std::filesystem::create_directory(requests);
	std::jthread daemon(
		[&](std::stop_token stop)
		{
			while (!stop.stop_requested())
			{
				for (const auto& entry : std::filesystem::directory_iterator(requests))
				{
					if (entry.path().extension() == ".json")
					{
						std::filesystem::create_directory(temp.path_obj() / "responses" / "agent" / entry.path().filename());
						return;
					}
				}
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			}
		});
	MailboxMqClient client({temp.path(), "requests", "responses", 5000}, "agent");
	const auto reply = client.call("health", Json::object());
	EXPECT_EQ(reply.error_code, "INVALID_RESPONSE") << reply.error_message;
	EXPECT_EQ(client.counters()["health"].sent, 1);
	EXPECT_EQ(client.counters()["health"].timeouts, 0);
}

// TC-AGT-17: the first cycle fails on any request it cannot write; a later cycle only counts it.
TEST(AgentWatcherTest, WriteFailureInsideCycle)
{
	for (const std::string command : {"status", "list_dlq", "metrics"})
	{
		Fixture first;
		CycleClient client;
		client.unwritable = command;
		client.cycles = {1};
		first.config.max_cycles = 1;
		QueueWatcher watcher(first.pool, first.config, client, first.queue, first.sink, [] { return int64_t{0}; });
		first.run(watcher);
		EXPECT_TRUE(watcher.failed()) << command;

		Fixture later;
		CycleClient started;
		started.unwritable = command;
		started.unwritable_from = 2;
		started.cycles = {1, 1, 1};
		later.config.max_cycles = 3;
		QueueWatcher running(later.pool, later.config, started, later.queue, later.sink, [] { return int64_t{0}; });
		later.run(running);
		EXPECT_FALSE(running.failed()) << command;
		ASSERT_EQ(later.sink.events.size(), 1u) << command;
		EXPECT_EQ(later.sink.events.front()["kind"], "daemon.unreachable");
	}
}

// TC-AGT-17: once started, a failed request write or an answer that cannot be used counts like a missed reply.
TEST(AgentWatcherTest, FailureAfterStartKeepsWatching)
{
	for (const std::string failure : {"TRANSPORT", "INVALID_RESPONSE"})
	{
		Fixture f;
		CycleClient client;
		client.failure = failure;
		client.cycles = {0, std::nullopt, 1, std::nullopt, std::nullopt};
		f.config.max_cycles = 5;
		QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [] { return int64_t{0}; });
		f.run(watcher);
		EXPECT_FALSE(watcher.failed()) << failure;
		ASSERT_EQ(f.sink.events.size(), 2u) << failure;
		EXPECT_EQ(f.sink.events[0]["kind"], "dlq.increased");
		EXPECT_EQ(f.sink.events[1]["kind"], "daemon.unreachable");
	}
}

// TC-AGT-22: the daemon answers, but the state of the queue cannot be read.
TEST(AgentWatcherTest, FailedStatusIsReported)
{
	for (const std::string failure : {"ERR_INTERNAL_ERROR", "TIMEOUT", "INVALID_RESPONSE"})
	{
		Fixture f;
		CycleClient client;
		client.status_failure = failure;
		client.cycles = {0, std::nullopt, 0};
		f.config.max_cycles = 3;
		int64_t now = 0;
		QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [&now] { return now++; });
		f.run(watcher);
		EXPECT_FALSE(watcher.failed()) << failure;
		ASSERT_EQ(f.sink.events.size(), 1u) << failure;
		EXPECT_EQ(f.sink.events.front(), Json({{"ts", 2},
											   {"kind", "queue.unreachable"},
											   {"scope", "queue"},
											   {"queue", "q"},
											   {"severity", "alert"},
											   {"payload", {{"failures", 2}, {"error", failure}}},
											   {"relatedIssues", Json::array()}}));
	}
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

// TC-AGT-14: the watcher hands its own requests to the rules, so only outside traffic is judged.
TEST(AgentWatcherTest, OwnRequestsAreSubtracted)
{
	// A daemon that counts like the real one: a metrics reply does not include its own request yet.
	class CountingClient final : public IMqClient
	{
	public:
		auto call(const std::string& command, const Json&) -> Reply override
		{
			auto& count = counts_[command];
			++count.sent;
			if (command == "status")
			{
				++count.errors;
				++total_;
				++error_;
				return {false, false, nullptr, "ERR_INTERNAL", "refused"};
			}
			Json data = Json::object();
			if (command == "metrics")
			{
				data = {{"timestamp", 1},
						{"uptimeMs", 1},
						{"requests", {{"total", total_}, {"error", error_}}},
						{"commands", {{"consume", 0}, {"nack", 0}}}};
				total_ += 20;
				error_ += 4;
			}
			++total_;
			return {true, false, std::move(data), {}, {}};
		}

		auto counters(void) -> Counters override
		{
			return counts_;
		}

	private:
		Counters counts_;
		int total_ = 0, error_ = 0;
	};
	Fixture f;
	CountingClient client;
	f.config.max_cycles = 2;
	// The errors counted here are those of status, which must not add queue.unreachable to the events.
	f.config.rules.unreachable = 3;
	QueueWatcher watcher(f.pool, f.config, client, f.queue, f.sink, [] { return int64_t{0}; });
	f.run(watcher);
	ASSERT_EQ(f.sink.events.size(), 1u);
	EXPECT_EQ(f.sink.events.front()["payload"], Json({{"ratio", 0.2}, {"total", 20}, {"errors", 4}}));
}
