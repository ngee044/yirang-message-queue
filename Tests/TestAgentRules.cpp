#include "DetectionRules.h"
#include <gtest/gtest.h>
#include <algorithm>

using namespace Agent;

namespace
{
auto sample(int ready = 1) -> Snapshot
{
	Snapshot s;
	s.reachable = true;
	s.queues["q"] = {{{"ready", ready}, {"delayed", 0}, {"inflight", 2}, {"dlq", 0}},
					 {{"dlq", {{"enabled", false}}}},
					 std::set<std::string>{}};
	s.daemon = {{"timestamp", 1000},
				{"uptimeMs", 400},
				{"requests", {{"total", 10}, {"error", 0}}},
				{"commands", {{"consume", 0}, {"nack", 0}}}};
	return s;
}

auto has(const std::vector<AgentEvent>& events, std::string kind, std::string scope, std::string severity) -> bool
{
	return std::ranges::any_of(
		events,
		[&](const auto& e) { return e.at("kind") == kind && e.at("scope") == scope && e.at("severity") == severity; });
}

// Feeds the DLQ keys of each queue cycle by cycle, like the watcher; a queue left out did not answer.
struct DlqCycles
{
	RuleSettings rules;
	RuleState state;
	std::optional<Snapshot> previous;

	auto next(int64_t ts, const std::map<std::string, std::set<std::string>>& dlq) -> std::vector<AgentEvent>
	{
		auto now = sample();
		now.ts = ts;
		const auto answered = now.queues.at("q");
		now.queues.clear();
		for (const auto& [name, keys] : dlq)
		{
			auto& queue = now.queues[name] = answered;
			queue.metrics["dlq"] = keys.size();
			queue.keys = keys;
		}
		auto events = evaluate(previous, now, state, rules);
		std::erase_if(events, [](const auto& e) { return e.at("kind") != "dlq.increased"; });
		if (previous)
		{
			now.queues.merge(previous->queues);
		}
		previous = std::move(now);
		return events;
	}
};

auto dlq_payload(int previous, int current, const std::vector<std::string>& keys) -> Json
{
	return {{"previous", previous},
			{"current", current},
			{"newKeys", keys},
			{"partialKeys", false},
			{"dlqEnabled", false}};
}
} // namespace

TEST(AgentRulesTest, ThresholdsAndDeltas)
{
	RuleSettings rules;
	RuleState state;
	auto before = sample();
	rules.retry = 1;
	auto now = before;
	now.queues.at("q").metrics["dlq"] = 1;
	now.queues.at("q").keys->insert("new");
	now.queues.at("q").metrics["delayed"] = 1;
	now.daemon["requests"] = {{"total", 29}, {"error", 4}};
	now.daemon["commands"]["nack"] = 20;
	EXPECT_TRUE(evaluate(std::nullopt, now, state, rules).empty());
	auto events = evaluate(before, now, state, rules);
	ASSERT_EQ(events.size(), 3u);
	EXPECT_TRUE(has(events, "retry.storm", "queue", "suspect"));
	EXPECT_TRUE(has(events, "retry.storm", "daemon", "suspect"));
	EXPECT_TRUE(has(events, "dlq.increased", "queue", "alert"));
	state = {};
	rules.thresholds["q"] = 1;
	now.daemon["requests"]["total"] = 30;
	events = evaluate(before, now, state, rules);
	EXPECT_TRUE(has(events, "error.rate", "daemon", "alert"));
	EXPECT_TRUE(has(events, "backlog.threshold", "queue", "alert"));
	Snapshot down;
	down.timeout = true;
	EXPECT_TRUE(evaluate(now, down, state, rules).empty());
	evaluate(down, now, state, rules);
	EXPECT_TRUE(evaluate(now, down, state, rules).empty());
	EXPECT_TRUE(has(evaluate(down, down, state, rules), "daemon.unreachable", "daemon", "alert"));
}

TEST(AgentRulesTest, StreakBoundaryAndPolicy)
{
	RuleSettings rules;
	rules.inflight = rules.stalled = 2;
	rules.cooldown_ms = 0;
	RuleState state;
	auto s = sample(2);
	EXPECT_TRUE(evaluate(s, s, state, rules).empty());
	auto events = evaluate(s, s, state, rules);
	EXPECT_TRUE(has(events, "backlog.stalled", "queue", "suspect"));
	EXPECT_TRUE(has(events, "inflight.suspect", "queue", "suspect"));
	auto lower = sample();
	lower.queues.at("q").metrics["inflight"] = 1;
	EXPECT_TRUE(evaluate(s, lower, state, rules).empty());
	EXPECT_TRUE(evaluate(lower, lower, state, rules).empty());
	// A cycle without a reply breaks the streak even though the watcher keeps comparing with the last observation.
	auto missed = sample();
	missed.queues.clear();
	evaluate(s, s, state, rules);
	evaluate(s, missed, state, rules);
	EXPECT_TRUE(evaluate(s, s, state, rules).empty());
	for (auto policy : {Json(nullptr), Json{{"dlq", {{"enabled", true}}}}})
	{
		lower.queues.at("q").policy = policy;
		EXPECT_FALSE(has(evaluate(lower, lower, state, rules), "inflight.suspect", "queue", "suspect"));
	}
	rules.retry = 2;
	auto delayed = sample();
	delayed.queues.at("q").metrics["delayed"] = 1;
	auto grown = delayed;
	grown.queues.at("q").metrics["delayed"] = 2;
	evaluate(lower, delayed, state, rules);
	evaluate(delayed, delayed, state, rules);
	EXPECT_FALSE(has(evaluate(delayed, grown, state, rules), "retry.storm", "queue", "suspect"));
}

TEST(AgentRulesTest, CooldownIsPerQueue)
{
	RuleSettings rules;
	rules.thresholds = {{"q", 1}, {"other", 1}};
	RuleState state;
	auto s = sample();
	EXPECT_EQ(evaluate(std::nullopt, s, state, rules).size(), 1u);
	s.queues["other"] = s.queues.at("q");
	s.ts = 1;
	auto events = evaluate(std::nullopt, s, state, rules);
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["queue"], "other");
	s.ts = rules.cooldown_ms;
	EXPECT_EQ(evaluate(std::nullopt, s, state, rules).size(), 1u);
}

TEST(AgentRulesTest, SelfTrafficRestartAndMetaCollision)
{
	RuleSettings rules;
	RuleState state;
	auto before = sample();
	auto now = before;
	now.daemon["requests"] = {{"total", 35}, {"error", 5}};
	now.self["status"] = {5, 2, 0};
	EXPECT_TRUE(evaluate(before, now, state, rules).empty());
	now.self["status"] = {5, 0, 1};
	EXPECT_TRUE(evaluate(before, now, state, rules).empty());
	now.self["status"] = {6, 0, 0};
	EXPECT_TRUE(evaluate(before, now, state, rules).empty());
	now.self["status"] = {5, 0, 0};
	EXPECT_TRUE(has(evaluate(before, now, state, rules), "error.rate", "daemon", "alert"));
	state = {};
	before.daemon["commands"]["consume"] = 1;
	now.daemon["commands"]["nack"] = 20;
	EXPECT_TRUE(evaluate(before, now, state, rules).empty());
	rules.retry = 1;
	rules.collisions =
		find_meta_dir_collisions({{"backend", "filesystem"}, {"filesystem", {{"metaDir", "q"}}}}, {"q", "other"});
	EXPECT_EQ(rules.collisions, std::vector<std::string>{"q"});
	EXPECT_TRUE(find_meta_dir_collisions({{"backend", "sqlite"}}, {"meta"}).empty());
	EXPECT_EQ(find_meta_dir_collisions({{"backend", "fs"}}, {"meta"}).size(), 1u);
	now.queues.at("q").metrics["delayed"] = 1;
	EXPECT_TRUE(has(evaluate(before, now, state, rules), "retry.storm", "queue", "suspect"));
}

TEST(AgentRulesTest, PartialDlqSampleDoesNotInventKeys)
{
	auto before = sample();
	auto& prior = before.queues.at("q");
	prior.metrics["dlq"] = 51;
	prior.keys->insert("old");
	auto after = before;
	auto& next = after.queues.at("q");
	next.metrics["dlq"] = 52;
	next.keys->insert("unknown");
	RuleState state;
	auto events = evaluate(before, after, state, {});
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["payload"]["partialKeys"], true);
	EXPECT_TRUE(events.front()["payload"]["newKeys"].empty());
	EXPECT_EQ(events.front()["relatedIssues"], Json::array({"INC-24"}));
}

// TC-AGT-14: a restarted daemon whose counters already caught up must not be diffed with the old process.
TEST(AgentRulesTest, RestartIsDetectedWithoutCounterDecrease)
{
	RuleSettings rules;
	RuleState state;
	auto before = sample();
	auto now = before;
	now.daemon["timestamp"] = 6000;
	now.daemon["uptimeMs"] = 5400;
	now.daemon["requests"] = {{"total", 30}, {"error", 4}};
	now.daemon["commands"]["nack"] = 20;
	EXPECT_EQ(evaluate(before, now, state, rules).size(), 2u);

	state = {};
	now.daemon["uptimeMs"] = 3000;
	now.queues.at("q").metrics["dlq"] = 1;
	auto events = evaluate(before, now, state, rules);
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["kind"], "dlq.increased");
}

// TC-AGT-20: growth hidden by the cooldown is reported once, as a whole, when the cooldown ends.
TEST(AgentRulesTest, SuppressedDlqIncreaseIsReportedOnceAfterCooldown)
{
	DlqCycles cycles;
	cycles.rules.cooldown_ms = 100;
	EXPECT_TRUE(cycles.next(0, {{"q", {}}}).empty());
	auto events = cycles.next(10, {{"q", {"a"}}});
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["payload"], dlq_payload(0, 1, {"a"}));
	// The growth comes in two steps and then stops, so only the first step still knows the reported count.
	EXPECT_TRUE(cycles.next(20, {{"q", {"a", "b"}}}).empty());
	EXPECT_TRUE(cycles.next(30, {{"q", {"a", "b", "c", "d"}}}).empty());
	EXPECT_TRUE(cycles.next(109, {{"q", {"a", "b", "c", "d"}}}).empty());
	events = cycles.next(110, {{"q", {"a", "b", "c", "d"}}});
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["ts"], 110);
	EXPECT_EQ(events.front()["payload"], dlq_payload(1, 4, {"b", "c", "d"}));
	EXPECT_EQ(events.front()["relatedIssues"], Json::array({"INC-24"}));
	for (const int64_t ts : {120, 210, 310})
	{
		EXPECT_TRUE(cycles.next(ts, {{"q", {"a", "b", "c", "d"}}}).empty()) << ts;
	}
}

// TC-AGT-20: growth that is gone before the cooldown ends is not reported and leaves no baseline behind.
TEST(AgentRulesTest, DrainedDlqForgetsSuppressedIncrease)
{
	DlqCycles cycles;
	cycles.rules.cooldown_ms = 100;
	cycles.next(0, {{"q", {}}});
	EXPECT_EQ(cycles.next(10, {{"q", {"a"}}}).size(), 1u);
	EXPECT_TRUE(cycles.next(20, {{"q", {"a", "b", "c", "d"}}}).empty());
	EXPECT_TRUE(cycles.next(30, {{"q", {"d"}}}).empty());
	EXPECT_TRUE(cycles.next(110, {{"q", {"d"}}}).empty());

	auto events = cycles.next(120, {{"q", {"b", "d"}}});
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["payload"], dlq_payload(1, 2, {"b"}));
	EXPECT_TRUE(cycles.next(130, {{"q", {"b", "c", "d"}}}).empty());
	EXPECT_TRUE(cycles.next(140, {{"q", {}}}).empty());
	EXPECT_TRUE(cycles.next(150, {{"q", {"e", "f"}}}).empty());
	events = cycles.next(220, {{"q", {"e", "f"}}});
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["payload"], dlq_payload(0, 2, {"e", "f"}));
}

// TC-AGT-20
TEST(AgentRulesTest, PartlyDrainedDlqReportsRemainingIncrease)
{
	DlqCycles cycles;
	cycles.rules.cooldown_ms = 100;
	cycles.next(0, {{"q", {}}});
	EXPECT_EQ(cycles.next(10, {{"q", {"a"}}}).size(), 1u);
	EXPECT_TRUE(cycles.next(20, {{"q", {"a", "b", "c", "d"}}}).empty());
	EXPECT_TRUE(cycles.next(30, {{"q", {"a", "b"}}}).empty());
	const auto events = cycles.next(110, {{"q", {"a", "b"}}});
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["payload"], dlq_payload(1, 2, {"b"}));
}

// TC-AGT-20: a missed reply resets the streaks but not the suppressed growth.
TEST(AgentRulesTest, MissedReplyKeepsSuppressedIncrease)
{
	DlqCycles cycles;
	cycles.rules.cooldown_ms = 100;
	cycles.next(0, {{"q", {}}});
	EXPECT_EQ(cycles.next(10, {{"q", {"a"}}}).size(), 1u);
	EXPECT_TRUE(cycles.next(20, {{"q", {"a", "b", "c", "d"}}}).empty());
	EXPECT_TRUE(cycles.next(30, {}).empty());
	EXPECT_TRUE(cycles.next(40, {{"q", {"a", "b", "c", "d"}}}).empty());
	cycles.previous->queues.at("q").keys.reset();
	EXPECT_TRUE(cycles.next(110, {}).empty());
	const auto events = cycles.next(120, {{"q", {"a", "b", "c", "d"}}});
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["payload"], dlq_payload(1, 4, {"b", "c", "d"}));
}

// TC-AGT-20
TEST(AgentRulesTest, SuppressedDlqIncreaseIsPerQueue)
{
	DlqCycles cycles;
	cycles.rules.cooldown_ms = 100;
	cycles.next(0, {{"q", {}}, {"other", {}}});
	EXPECT_EQ(cycles.next(10, {{"q", {"a"}}, {"other", {"x", "y"}}}).size(), 2u);
	EXPECT_TRUE(cycles.next(20, {{"q", {"a", "b"}}, {"other", {"x", "y", "z"}}}).empty());
	auto events = cycles.next(110, {{"q", {"a", "b"}}, {"other", {"x", "y", "z"}}});
	ASSERT_EQ(events.size(), 2u);
	EXPECT_EQ(events[0]["queue"], "other");
	EXPECT_EQ(events[0]["payload"], dlq_payload(2, 3, {"z"}));
	EXPECT_EQ(events[1]["queue"], "q");
	EXPECT_EQ(events[1]["payload"], dlq_payload(1, 2, {"b"}));

	// Draining one queue must not drop what the other still has to report.
	EXPECT_TRUE(cycles.next(120, {{"q", {"a", "b", "c"}}, {"other", {"w", "x", "y", "z"}}}).empty());
	EXPECT_TRUE(cycles.next(130, {{"q", {}}, {"other", {"w", "x", "y", "z"}}}).empty());
	events = cycles.next(210, {{"q", {}}, {"other", {"w", "x", "y", "z"}}});
	ASSERT_EQ(events.size(), 1u);
	EXPECT_EQ(events.front()["queue"], "other");
	EXPECT_EQ(events.front()["payload"], dlq_payload(3, 4, {"w"}));
}

// TC-AGT-22
TEST(AgentRulesTest, FailuresAreCountedPerQueue)
{
	RuleSettings rules;
	rules.cooldown_ms = 10;
	RuleState state;
	const std::string error = "ERR_INTERNAL_ERROR";
	const auto poll = [&](int64_t ts, const std::set<std::string>& failed, bool timeout = false) -> Json
	{
		auto now = sample();
		now.ts = ts;
		now.timeout = timeout;
		now.queues["broken"] = now.queues.at("q");
		for (const auto& name : failed)
		{
			now.queues.erase(name);
			now.failed[name] = error;
		}
		Json reported = Json::object();
		for (const auto& event : evaluate(std::nullopt, now, state, rules))
		{
			EXPECT_EQ(event.at("kind"), "queue.unreachable");
			reported[event.at("queue").get<std::string>()] = event.at("payload");
		}
		return reported;
	};
	const auto failures = [&](int count) -> Json { return {{"failures", count}, {"error", error}}; };

	EXPECT_EQ(poll(0, {"broken"}), Json::object());
	EXPECT_EQ(poll(1, {}), Json::object()) << "an answer starts the count again";
	EXPECT_EQ(poll(2, {"broken"}), Json::object());
	EXPECT_EQ(poll(3, {"broken"}, true), Json::object()) << "counts for daemon.unreachable";
	EXPECT_EQ(poll(4, {"broken"}), Json({{"broken", failures(2)}}));
	EXPECT_EQ(poll(5, {}, true), Json::object());
	EXPECT_EQ(poll(6, {"broken", "q"}), Json::object());
	EXPECT_EQ(poll(7, {"broken", "q"}), Json({{"q", failures(2)}})) << "the cooldown is per queue";
	EXPECT_EQ(poll(14, {"broken"}), Json({{"broken", failures(5)}})) << "cycle 5 must not start the count again";
}
