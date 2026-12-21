#include "EventConsumer.h"
#include "TempDir.h"
#include <gtest/gtest.h>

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
	bool fail = true;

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
	ASSERT_TRUE(consumer.consume_batch());
	EXPECT_EQ(sink.row["events"], events);
	EXPECT_EQ(sink.row["summary"], "daemon.unreachable daemon: timeouts=2");
	EXPECT_TRUE(queue.begin_dequeue(1).empty());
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
