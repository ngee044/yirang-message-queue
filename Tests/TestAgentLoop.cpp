#include "EventConsumer.h"
#include "Logger.h"
#include "MqTools.h"
#include "ScriptedProvider.h"
#include "TempDir.h"
#include <gtest/gtest.h>
#include <fstream>
#include <mutex>
#include <stdexcept>

using namespace Agent;
using namespace Utilities;

namespace
{
class FakeClient final : public IMqClient
{
public:
	Reply response{true, false, {{"status", "ok"}}, {}, {}};
	std::vector<std::string> commands;
	std::function<void(void)> on_call;

	auto call(const std::string& command, const Json&) -> Reply override
	{
		commands.push_back(command);
		if (on_call)
		{
			on_call();
		}
		return response;
	}

	auto counters(void) -> Counters override
	{
		return {};
	}
};

class Sink final : public IReportSink
{
public:
	std::vector<Json> rows;

	auto event(const Json&) -> Result override
	{
		return {};
	}

	auto report(Json row) -> Result override
	{
		rows.push_back(std::move(row));
		return {};
	}
};

class CancellingApprover final : public IApprover
{
public:
	explicit CancellingApprover(std::stop_source& stop) : stop_(stop)
	{
	}

	auto approve(const std::string&, const Json&) -> bool override
	{
		stop_.request_stop();
		return true;
	}

private:
	std::stop_source& stop_;
};

class TestConsumer : public EventConsumer
{
public:
	using EventConsumer::consume_batch;
	using EventConsumer::EventConsumer;
};

auto text(const std::string& value) -> Json
{
	return {{"type", "text"}, {"text", value}};
}

auto tool_use(const std::string& id, const std::string& name, Json input = Json::object()) -> Json
{
	return {{"type", "tool_use"}, {"id", id}, {"name", name}, {"input", std::move(input)}};
}

auto reply(Json content, const std::string& stop_reason) -> Json
{
	return {{"type", "message"},
			{"role", "assistant"},
			{"model", "scripted"},
			{"content", std::move(content)},
			{"stop_reason", stop_reason}};
}

auto read_lines(const std::filesystem::path& directory) -> std::vector<std::string>
{
	std::vector<std::string> lines;
	for (const auto& entry : std::filesystem::directory_iterator(directory))
	{
		std::ifstream input(entry.path());
		for (std::string line; std::getline(input, line);)
		{
			lines.push_back(line);
		}
	}
	return lines;
}

auto event(void) -> AgentEvent
{
	return {{"kind", "dlq.increased"}, {"queue", "q"}, {"payload", {{"current", 1}}}};
}

struct Fixture
{
	TempDir temp;
	FakeClient client;
	ToolRegistry tools;
	Transcript transcript;
	DenyApprover approver;

	Fixture(void)
	{
		EXPECT_TRUE(register_mq_tools(tools, client, false));
		EXPECT_TRUE(transcript.open(temp.path(), "session"));
	}
};
} // namespace

// TC-AGT-07
TEST(AgentLoopTest, ToolUseRoundTripKeepsOrderAndIds)
{
	Fixture f;
	const Json first = Json::array({text("checking"), {{"type", "thinking"}, {"thinking", ""}, {"signature", "sig"}},
									tool_use("t1", "mq_queue_status", {{"queue", "q"}}),
									tool_use("t2", "mq_list_dlq", {{"queue", "q"}})});
	ScriptedProvider provider({reply(first, "tool_use"), reply({text("done")}, "end_turn")});
	AgentLoop loop(provider, f.tools, f.approver, f.transcript, {"system", 8, true});
	auto outcome = loop.run(Json::array({text("why?")}), "ask", {});
	ASSERT_TRUE(outcome);
	EXPECT_EQ(outcome->status, "completed");
	EXPECT_EQ(outcome->assistant_text, "done");
	EXPECT_EQ(outcome->turns, 2);
	auto requests = provider.requests();
	ASSERT_EQ(requests.size(), 2u);
	EXPECT_EQ(requests[0]["system"], "system");
	EXPECT_EQ(requests[0]["tool_choice"], "auto");
	EXPECT_EQ(requests[0]["tools"].size(), 4u);
	const auto& messages = requests[1]["messages"];
	ASSERT_EQ(messages.size(), 3u);
	EXPECT_EQ(messages[0]["role"], "user");
	EXPECT_EQ(messages[1]["role"], "assistant");
	EXPECT_EQ(messages[1]["content"], first);
	EXPECT_EQ(messages[2]["role"], "user");
	const auto& results = messages[2]["content"];
	ASSERT_EQ(results.size(), 2u);
	EXPECT_EQ(results[0]["type"], "tool_result");
	EXPECT_EQ(results[0]["tool_use_id"], "t1");
	EXPECT_EQ(results[1]["tool_use_id"], "t2");
	EXPECT_TRUE(results[0]["content"].is_string());
	EXPECT_EQ(results[0]["is_error"], false);
	EXPECT_EQ(f.client.commands, (std::vector<std::string>{"status", "list_dlq"}));
	EXPECT_EQ(loop.state(), AgentState::Idle);
}

// TC-AGT-08
TEST(AgentLoopTest, MaxTurnsStopsAndReportsReason)
{
	Fixture f;
	const auto again = reply({tool_use("t", "mq_health")}, "tool_use");
	ScriptedProvider provider({again, again, again});
	AgentLoop loop(provider, f.tools, f.approver, f.transcript, {"system", 2, true});
	auto outcome = loop.run(Json::array({text("loop")}), "ask", {});
	ASSERT_TRUE(outcome);
	EXPECT_EQ(outcome->status, "max_turns");
	EXPECT_FALSE(outcome->succeeded());
	EXPECT_EQ(provider.requests().size(), 2u);

	ScriptedProvider batch_provider({again, again, again});
	AgentLoop batch_loop(batch_provider, f.tools, f.approver, f.transcript, {"system", 2, true});
	CallBudget budget(1, [] { return int64_t{0}; });
	auto processor = llm_processor(batch_loop, budget);
	auto row = processor({event()}, {});
	ASSERT_TRUE(row);
	EXPECT_EQ((*row)["mode"], "rules");
	EXPECT_EQ((*row)["llmError"], "max_turns");
	EXPECT_EQ((*row)["summary"], "dlq.increased q: current=1");
	row = processor({event()}, {});
	ASSERT_TRUE(row);
	EXPECT_EQ((*row)["llmError"], "hourly_limit");
	EXPECT_EQ(batch_provider.requests().size(), 2u);

	int64_t now = 0;
	CallBudget window(1, [&now] { return now; });
	EXPECT_TRUE(window.try_acquire());
	now = 3600 * 1000 - 1;
	EXPECT_FALSE(window.try_acquire());
	now = 3600 * 1000;
	EXPECT_TRUE(window.try_acquire());
}

// FR-AGT-03 in LLM mode: the batch is committed only after the transcript is written.
TEST(AgentLoopTest, TranscriptFailureKeepsBatchQueued)
{
	Fixture f;
	Transcript closed;
	ScriptedProvider failing_provider({reply({text("ok")}, "end_turn")});
	AgentLoop failing_loop(failing_provider, f.tools, f.approver, closed, {"system", 8, true});
	CallBudget budget(5, [] { return int64_t{0}; });
	AgentEventQueue queue;
	Sink sink;
	TestConsumer failing(nullptr, queue, sink, std::chrono::milliseconds(1000), 5,
						 llm_processor(failing_loop, budget));
	queue.enqueue(event());
	EXPECT_FALSE(failing.consume_batch());
	EXPECT_TRUE(sink.rows.empty());

	ScriptedProvider provider({reply({text("diagnosis")}, "end_turn")});
	AgentLoop loop(provider, f.tools, f.approver, f.transcript, {"system", 8, true});
	TestConsumer consumer(nullptr, queue, sink, std::chrono::milliseconds(1000), 5, llm_processor(loop, budget));
	ASSERT_TRUE(consumer.consume_batch());
	ASSERT_EQ(sink.rows.size(), 1u);
	EXPECT_EQ(sink.rows[0]["type"], "batch");
	EXPECT_EQ(sink.rows[0]["mode"], "llm");
	EXPECT_EQ(sink.rows[0]["stopReason"], "end_turn");
	EXPECT_EQ(sink.rows[0]["assistantText"], "diagnosis");
	EXPECT_EQ(sink.rows[0]["events"], Json::array({event()}));
	EXPECT_TRUE(queue.begin_dequeue(5).empty());
	auto user = Json::parse(read_lines(f.temp.path_obj()).front());
	EXPECT_NE(user["content"][0]["text"].get<std::string>().find("<external-events>"), std::string::npos);
}

// TC-AGT-09
TEST(AgentLoopTest, CircuitBreakerForcesNoneThenKills)
{
	CircuitBreaker breaker;
	for (int i = 0; i < 4; ++i)
	{
		breaker.record("a", false);
	}
	breaker.record("b", false);
	breaker.record("a", true);
	for (int i = 0; i < 4; ++i)
	{
		breaker.record("a", false);
	}
	EXPECT_FALSE(breaker.tripped());
	breaker.record("a", false);
	EXPECT_TRUE(breaker.tripped());

	Fixture f;
	f.client.response = {false, false, nullptr, "ERR_INTERNAL", "failed"};
	const auto failing = reply({tool_use("t", "mq_health")}, "tool_use");
	ScriptedProvider provider({failing, failing, failing, failing, failing, failing, reply({text("x")}, "end_turn")});
	AgentLoop loop(provider, f.tools, f.approver, f.transcript, {"system", 8, true});
	auto outcome = loop.run(Json::array({text("health")}), "ask", {});
	ASSERT_TRUE(outcome);
	EXPECT_EQ(outcome->status, "circuit_breaker");
	auto requests = provider.requests();
	ASSERT_EQ(requests.size(), 6u);
	EXPECT_EQ(requests[4]["tool_choice"], "auto");
	EXPECT_EQ(requests[5]["tool_choice"], "none");
	EXPECT_EQ(f.client.commands.size(), 5u);

	// A breaker that opens inside one response runs none of its remaining calls; the run continues with none.
	Fixture g;
	g.client.response = {false, false, nullptr, "ERR_INTERNAL", "failed"};
	Json burst = Json::array();
	for (int i = 0; i < 6; ++i)
	{
		burst.push_back(tool_use("b" + std::to_string(i), "mq_health"));
	}
	ScriptedProvider burst_provider({reply(burst, "tool_use"), reply({text("summary")}, "end_turn")});
	AgentLoop burst_loop(burst_provider, g.tools, g.approver, g.transcript, {"system", 8, true});
	auto summary = burst_loop.run(Json::array({text("health")}), "ask", {});
	ASSERT_TRUE(summary);
	EXPECT_EQ(summary->status, "completed");
	EXPECT_EQ(g.client.commands.size(), 5u);
	auto burst_requests = burst_provider.requests();
	ASSERT_EQ(burst_requests.size(), 2u);
	EXPECT_EQ(burst_requests[1]["tool_choice"], "none");
	const auto& skipped = burst_requests[1]["messages"].back()["content"].back();
	EXPECT_EQ(skipped["tool_use_id"], "b5");
	EXPECT_EQ(Json::parse(skipped["content"].get<std::string>())["code"], "CIRCUIT_BREAKER");
}

// TC-AGT-08
TEST(AgentLoopTest, ExceptionEndsRunWithOutcomeAndIdle)
{
	Fixture f;
	ScriptedProvider provider({reply({text("unreachable")}, "end_turn")});
	AgentLoop loop(provider, f.tools, f.approver, f.transcript, {"system", 8, false});
	auto outcome = loop.run(Json::array({text("bad \xc3\x28 utf8")}), "ask", {});
	ASSERT_TRUE(outcome);
	EXPECT_EQ(outcome->status, "internal_error");
	EXPECT_EQ(loop.state(), AgentState::Idle);
	EXPECT_TRUE(provider.requests().empty());
	auto lines = read_lines(f.temp.path_obj());
	ASSERT_EQ(lines.size(), 1u);
	auto entry = Json::parse(lines[0]);
	EXPECT_EQ(entry["type"], "outcome");
	EXPECT_EQ(entry["status"], "internal_error");

	// In a batch the same exception falls back to the rules row and the batch is committed, not retried.
	f.client.on_call = [] { throw std::runtime_error("malformed daemon reply"); };
	ScriptedProvider batch_provider({reply({tool_use("t1", "mq_health")}, "tool_use")});
	AgentLoop batch_loop(batch_provider, f.tools, f.approver, f.transcript, {"system", 8, true});
	CallBudget budget(5, [] { return int64_t{0}; });
	AgentEventQueue queue;
	Sink sink;
	TestConsumer consumer(nullptr, queue, sink, std::chrono::milliseconds(1000), 5, llm_processor(batch_loop, budget));
	queue.enqueue(event());
	ASSERT_TRUE(consumer.consume_batch());
	ASSERT_EQ(sink.rows.size(), 1u);
	EXPECT_EQ(sink.rows[0]["mode"], "rules");
	EXPECT_EQ(sink.rows[0]["llmError"], "internal_error");
	EXPECT_TRUE(queue.begin_dequeue(5).empty());
	EXPECT_EQ(batch_loop.state(), AgentState::Idle);
}

// TC-AGT-10
TEST(AgentLoopTest, CancelDuringApprovalIsNotAToolFailure)
{
	TempDir temp;
	FakeClient client;
	ToolRegistry tools;
	ASSERT_TRUE(register_mq_tools(tools, client, true));
	Transcript transcript;
	// The logger still holds records of earlier tests; a session of its own tells this run apart.
	ASSERT_TRUE(transcript.open(temp.path(), "approval"));
	std::stop_source stop;
	CancellingApprover approver(stop);
	ScriptedProvider provider({reply({tool_use("t1", "mq_reprocess_dlq", {{"message_key", "k"}})}, "tool_use")});
	AgentLoop loop(provider, tools, approver, transcript, {"system", 1, false});
	std::mutex mutex;
	std::string logs;
	auto& log = Logger::handle();
	log.console_mode(LogTypes::None);
	log.file_mode(LogTypes::None);
	// start() and stop() delete old .log files in the log folder, by default the one the test was started from.
	log.log_root(temp.path());
	log.database_mode(true);
	log.set_notification_for_database(
		[&](const std::string&, const std::vector<std::string>& messages) -> bool
		{
			std::lock_guard lock(mutex);
			for (const auto& message : messages)
			{
				logs += message + "\n";
			}
			return true;
		});
	log.start("approval");
	auto outcome = loop.run(Json::array({text("reprocess")}), "ask", stop.get_token());
	log.stop();
	log.set_notification_for_database(nullptr);
	log.database_mode(false);
	ASSERT_TRUE(outcome);
	EXPECT_EQ(outcome->status, "cancelled");
	EXPECT_TRUE(client.commands.empty());
	// The run ends as cancelled either way; only the log shows whether the call was recorded as a failed one.
	EXPECT_NE(logs.find("agent.request.end request_id=" + outcome->request_id), std::string::npos);
	EXPECT_EQ(logs.find("agent.tool.call request_id=" + outcome->request_id), std::string::npos);
}

// TC-AGT-10
TEST(AgentLoopTest, CancellationPairsPendingCallsAndReturnsIdle)
{
	Fixture f;
	std::stop_source stop;
	f.client.on_call = [&stop] { stop.request_stop(); };
	ScriptedProvider provider({reply({tool_use("t1", "mq_health"), tool_use("t2", "mq_metrics")}, "tool_use"),
							   reply({text("unreachable")}, "end_turn")});
	AgentLoop loop(provider, f.tools, f.approver, f.transcript, {"system", 8, false});
	auto outcome = loop.run(Json::array({text("status")}), "ask", stop.get_token());
	ASSERT_TRUE(outcome);
	EXPECT_EQ(outcome->status, "cancelled");
	EXPECT_EQ(loop.state(), AgentState::Idle);
	EXPECT_EQ(f.client.commands.size(), 1u);
	EXPECT_EQ(provider.requests().size(), 1u);
	std::vector<Json> entries;
	for (const auto& line : read_lines(f.temp.path_obj()))
	{
		entries.push_back(Json::parse(line));
	}
	ASSERT_EQ(entries.size(), 4u);
	const auto& results = entries[2]["content"];
	ASSERT_EQ(results.size(), 2u);
	EXPECT_EQ(results[0]["tool_use_id"], "t1");
	EXPECT_EQ(results[0]["is_error"], false);
	EXPECT_EQ(results[1]["tool_use_id"], "t2");
	EXPECT_EQ(results[1]["is_error"], true);
	EXPECT_EQ(Json::parse(results[1]["content"].get<std::string>())["code"], "CANCELLED");
	EXPECT_EQ(entries[3]["type"], "outcome");
	EXPECT_EQ(entries[3]["status"], "cancelled");

	ScriptedProvider unused({reply({text("x")}, "end_turn")});
	AgentLoop idle(unused, f.tools, f.approver, f.transcript, {"system", 8, false});
	outcome = idle.run(Json::array({text("again")}), "ask", stop.get_token());
	ASSERT_TRUE(outcome);
	EXPECT_EQ(outcome->status, "cancelled");
	EXPECT_TRUE(unused.requests().empty());

	// A cancel during the last allowed turn is still a cancel, not max_turns.
	std::stop_source last;
	f.client.on_call = [&last] { last.request_stop(); };
	ScriptedProvider final_provider({reply({tool_use("t1", "mq_health")}, "tool_use")});
	AgentLoop final_turn(final_provider, f.tools, f.approver, f.transcript, {"system", 1, false});
	outcome = final_turn.run(Json::array({text("status")}), "ask", last.get_token());
	ASSERT_TRUE(outcome);
	EXPECT_EQ(outcome->status, "cancelled");
}

// TC-AGT-11
TEST(AgentLoopTest, TranscriptIsAppendOnlyAndKeepsRawBlocks)
{
	TempDir temp;
	const Json blocks = Json::array({{{"type", "thinking"}, {"thinking", ""}, {"signature", "c2ln"}},
									 {{"type", "fallback"}, {"detail", {{"opaque", true}, {"n", 1}}}},
									 text("hello")});
	{
		Transcript transcript;
		ASSERT_TRUE(transcript.open(temp.path(), "s1"));
		auto request = transcript.begin_request();
		EXPECT_EQ(request, "s1-r1");
		ASSERT_TRUE(transcript.append(request, {{"type", "message"}, {"role", "assistant"}, {"content", blocks}}));
		ASSERT_TRUE(transcript.append(request, {{"type", "outcome"}, {"status", "completed"}}));
	}
	auto before = read_lines(temp.path_obj());
	ASSERT_EQ(before.size(), 2u);
	auto first = Json::parse(before[0]);
	EXPECT_EQ(first["content"], blocks);
	EXPECT_EQ(first["content"].dump(), blocks.dump());
	EXPECT_EQ(first["entry_id"], 1);
	EXPECT_EQ(first["request_id"], "s1-r1");
	EXPECT_EQ(Json::parse(before[1])["entry_id"], 2);
	{
		Transcript reopened;
		ASSERT_TRUE(reopened.open(temp.path(), "s1"));
		ASSERT_TRUE(reopened.append(reopened.begin_request(), {{"type", "outcome"}, {"status", "cancelled"}}));
	}
	auto after = read_lines(temp.path_obj());
	ASSERT_EQ(after.size(), 3u);
	EXPECT_EQ(after[0], before[0]);
	EXPECT_EQ(after[1], before[1]);
	EXPECT_EQ(Json::parse(after[2])["status"], "cancelled");
}

// TC-AGT-07: a folder cannot be read as a script; on Linux the failed read throws.
TEST(AgentLoopTest, UnreadableScriptIsReported)
{
	TempDir temp;
	EXPECT_FALSE(load_script(temp.path()).has_value());
}
