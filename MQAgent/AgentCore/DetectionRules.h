#pragma once
#include "MqClient.h"
#include <optional>
#include <set>
#include <vector>

namespace Agent
{
constexpr int dlq_sample_limit = 50;
using AgentEvent = Json;

struct QueueSample
{
	Json metrics;
	Json policy;
	std::optional<std::set<std::string>> keys;
};

struct Snapshot
{
	int64_t ts = 0;
	bool reachable = false, timeout = false;
	std::map<std::string, QueueSample> queues;
	// The error code for each queue whose status had no usable answer
	std::map<std::string, std::string> failed;
	Json daemon;
	Counters self;
};

struct RuleSettings
{
	// Keys are every watched queue; 0 only disables backlog.threshold for that queue.
	std::map<std::string, int64_t> thresholds;
	std::vector<std::string> collisions;
	int64_t cooldown_ms = 600000, unreachable = 2, minimum = 20, stalled = 6, retry = 3, surge = 20, inflight = 12;
	double ratio = 0.2;
};

struct Streak
{
	int64_t stalled = 0, retry = 0, inflight = 0;
};

struct RuleState
{
	int64_t timeouts = 0;
	std::map<std::string, int64_t> failures;
	std::map<std::string, Streak> streaks;
	std::map<std::pair<std::string, std::string>, int64_t> cooldown;
	// What each queue held before a DLQ increase hidden by the cooldown. Not in Streak, which a missed reply resets.
	std::map<std::string, QueueSample> suppressed_dlq;
};

auto find_meta_dir_collisions(const Json& daemon_config, const std::vector<std::string>& queue_names)
	-> std::vector<std::string>;
auto evaluate(const std::optional<Snapshot>& previous, const Snapshot& current, RuleState& state,
			  const RuleSettings& settings) -> std::vector<AgentEvent>;
} // namespace Agent
