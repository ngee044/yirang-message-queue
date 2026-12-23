#include "EventConsumer.h"
#include "TempDir.h"
#include "ThreadWorker.h"
#include <gtest/gtest.h>
#include <atomic>
#ifndef _WIN32
#include <csignal>
#include <sys/resource.h>
#endif

using namespace Agent;

namespace
{
class TestConsumer : public EventConsumer
{
public:
	using EventConsumer::consume_batch;
	using EventConsumer::EventConsumer;
};

class Sink final : public IReportSink
{
public:
	Json row;
	std::atomic<bool> fail = true;

	auto event(const Json&) -> Result override
	{
		return {};
	}

	auto report(Json value) -> Result override
	{
		row = std::move(value);
		if (fail)
		{
			return std::unexpected("failed");
		}
		return {};
	}
};
} // namespace

TEST(AgentEventQueueTest, RollbackAndSingleDelivery)
{
	AgentEventQueue queue;
	queue.enqueue(1);
	queue.enqueue(2);
	{
		auto first = queue.begin_dequeue(2);
		auto moved = std::move(first);
		queue.enqueue(3);
		EXPECT_TRUE(queue.begin_dequeue(1).empty());
		EXPECT_FALSE(queue.wait_for_events(std::chrono::milliseconds(0)));
	}
	auto batch = queue.begin_dequeue(3);
	EXPECT_EQ(batch.events(), (std::vector<AgentEvent>{1, 2, 3}));
	batch.commit();
	EXPECT_TRUE(queue.begin_dequeue(1).empty());
	queue.shutdown();
	EXPECT_FALSE(queue.wait_for_events(std::chrono::seconds(1)));
}

TEST(AgentEventQueueTest, FailedReportRetriesSameBatch)
{
	AgentEventQueue queue;
	Sink sink;
	TestConsumer consumer(nullptr, queue, sink, std::chrono::milliseconds(1000), 1);
	queue.enqueue({{"kind", "daemon.unreachable"}, {"queue", nullptr}, {"payload", {{"timeouts", 2}}}});
	EXPECT_FALSE(consumer.consume_batch());
	auto events = sink.row["events"];
	sink.fail = false;
	sink.row = nullptr;
	ASSERT_TRUE(consumer.consume_batch());
	EXPECT_EQ(sink.row["events"], events);
	EXPECT_EQ(sink.row["summary"], "daemon.unreachable daemon: timeouts=2");
	EXPECT_TRUE(queue.begin_dequeue(1).empty());
}

// A bounded watch waits for its reports; this is what ends that wait when they cannot be written.
TEST(AgentEventQueueTest, FailingFollowsTheLastBatch)
{
	AgentEventQueue queue;
	Sink sink;
	auto pool = std::make_shared<Thread::ThreadPool>("AgentEventQueueTest");
	pool->push(std::make_shared<Thread::ThreadWorker>(
		std::vector<Thread::JobPriorities>{Thread::JobPriorities::LongTerm}, "consumer_worker"));
	ASSERT_TRUE(pool->start());
	EventConsumer consumer(pool, queue, sink, std::chrono::milliseconds(1), 1);
	EXPECT_FALSE(consumer.failing());
	queue.enqueue({{"kind", "daemon.unreachable"}, {"queue", nullptr}, {"payload", {{"timeouts", 2}}}});
	ASSERT_TRUE(consumer.start());
	for (int step = 0; step < 500 && !consumer.failing(); ++step)
	{
		EXPECT_FALSE(queue.wait_empty(std::chrono::milliseconds(10)));
	}
	EXPECT_TRUE(consumer.failing());
	sink.fail = false;
	EXPECT_TRUE(queue.wait_empty(std::chrono::seconds(5)));
	consumer.stop();
	EXPECT_TRUE(pool->stop(true));
	EXPECT_FALSE(consumer.failing());
}

TEST(AgentEventQueueTest, ReportsAreReadableBeforeClose)
{
	TempDir temp;
	ReportWriter writer;
	ASSERT_TRUE(writer.open(temp.path()));
	ASSERT_TRUE(writer.report({{"type", "baseline"}}));
	ASSERT_TRUE(writer.event({{"kind", "error.rate"}}));
	for (const auto& entry : std::filesystem::directory_iterator(temp.path_obj()))
	{
		std::ifstream input(entry.path());
		auto row = Json::parse(input);
		if (entry.path().filename().string().starts_with("report-"))
		{
			EXPECT_TRUE(row.contains("sessionId"));
		}
		else
		{
			EXPECT_EQ(row["kind"], "error.rate");
		}
	}
}

#ifndef _WIN32
// TC-AGT-04: a row cut off by a full disk must not survive the retry.
TEST(AgentEventQueueTest, FailedAppendLeavesNoPartialRow)
{
	TempDir temp;
	const auto path = temp.path_obj() / "rows.jsonl";
	JsonlFile file;
	ASSERT_TRUE(file.open(path));
	ASSERT_TRUE(file.append({{"n", 1}}));
	const Json large = {{"text", std::string(20000, 'x')}};

	rlimit original{};
	ASSERT_EQ(getrlimit(RLIMIT_FSIZE, &original), 0);
	auto previous = std::signal(SIGXFSZ, SIG_IGN);
	rlimit limited = original;
	limited.rlim_cur = 10000;
	ASSERT_EQ(setrlimit(RLIMIT_FSIZE, &limited), 0);
	const bool first = file.append(large).has_value();
	const bool second = file.append(large).has_value();
	setrlimit(RLIMIT_FSIZE, &original);
	std::signal(SIGXFSZ, previous);
	EXPECT_FALSE(first);
	EXPECT_FALSE(second);

	ASSERT_TRUE(file.append(large));
	std::ifstream input(path);
	std::vector<Json> rows;
	for (std::string line; std::getline(input, line);)
	{
		rows.push_back(Json::parse(line));
	}
	EXPECT_EQ(rows, (std::vector<Json>{{{"n", 1}}, large}));
}
#endif
