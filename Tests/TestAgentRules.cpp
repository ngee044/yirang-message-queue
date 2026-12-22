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
	EXPECT_TRUE(evaluate(before, now, state, rules).empty());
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
