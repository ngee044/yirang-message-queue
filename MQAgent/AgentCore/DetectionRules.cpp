#include "DetectionRules.h"
#include <algorithm>
#include <iterator>

namespace Agent
{
auto find_meta_dir_collisions(const Json& daemon_config, const std::vector<std::string>& queue_names)
	-> std::vector<std::string>
{
	const auto backend = daemon_config.value("backend", "");
	if (backend != "fs" && backend != "filesystem")
	{
		return {};
	}
	const auto meta = daemon_config.value("filesystem", Json::object()).value("metaDir", "meta");
	if (std::ranges::find(queue_names, meta) != queue_names.end())
	{
		return {meta};
	}
	return {};
}

namespace
{
auto totals(const Counters& counters) -> Counts
{
	Counts result;
	for (const auto& [name, count] : counters)
	{
		result.sent += count.sent;
		result.errors += count.errors;
		result.timeouts += count.timeouts;
	}
	return result;
}

auto started_at(const Json& daemon) -> int64_t
{
	return daemon.at("timestamp").get<int64_t>() - daemon.at("uptimeMs").get<int64_t>();
}

auto reset_detected(const Json& before, const Json& now) -> bool
{
	if (started_at(before) != started_at(now))
	{
		return true;
	}
	for (auto group : {"requests", "commands"})
	{
		for (const auto& [name, count] : before.at(group).items())
		{
			if (now.at(group).at(name) < count)
			{
				return true;
			}
		}
	}
	return false;
}
} // namespace

auto evaluate(const std::optional<Snapshot>& previous, const Snapshot& current, RuleState& state,
			  const RuleSettings& settings) -> std::vector<AgentEvent>
{
	std::vector<AgentEvent> events;
	auto emit = [&](std::string kind, std::string queue, std::string severity, Json payload,
					Json issues = Json::array()) -> void
	{
		auto& expiry = state.cooldown[{kind, queue}];
		if (current.ts < expiry)
		{
			return;
		}
		expiry = current.ts + settings.cooldown_ms;
		events.push_back({{"ts", current.ts},
						  {"kind", kind},
						  {"scope", queue.empty() ? "daemon" : "queue"},
						  {"queue", queue.empty() ? Json(nullptr) : Json(queue)},
						  {"severity", severity},
						  {"payload", payload},
						  {"relatedIssues", issues}});
	};
	state.timeouts = current.timeout ? state.timeouts + 1 : 0;
	if (state.timeouts >= settings.unreachable)
	{
		emit("daemon.unreachable", "", "alert", {{"timeouts", state.timeouts}});
	}
	Json consume;
	if (previous && !current.daemon.is_null() && !previous->daemon.is_null() &&
		!reset_detected(previous->daemon, current.daemon))
	{
		auto delta = [&](const char* group, const char* name) -> int64_t
		{
			return current.daemon.at(group).at(name).get<int64_t>() -
				   previous->daemon.at(group).at(name).get<int64_t>();
		};
		consume = delta("commands", "consume");
		const auto nack = delta("commands", "nack");
		if (nack >= settings.surge)
		{
			emit("retry.storm", "", "suspect", {{"nackDelta", nack}}, {"INC-16"});
		}
		auto now = totals(current.self), old = totals(previous->self);
		auto requests = std::max<int64_t>(0, delta("requests", "total") - (now.sent - old.sent));
		auto errors = std::max<int64_t>(0, delta("requests", "error") - (now.errors - old.errors));
		if (now.timeouts == old.timeouts && requests >= settings.minimum && requests > 0)
		{
			double ratio = static_cast<double>(errors) / requests;
			if (ratio >= settings.ratio)
			{
				emit("error.rate", "", "alert", {{"ratio", ratio}, {"total", requests}, {"errors", errors}});
			}
		}
	}
	for (auto& [name, streak] : state.streaks)
	{
		if (!current.queues.contains(name))
		{
			streak = {};
		}
	}
	for (const auto& [name, sample] : current.queues)
	{
		const auto& m = sample.metrics;
		const auto ready = m.at("ready").get<int64_t>();
		auto threshold = settings.thresholds.find(name);
		if (threshold != settings.thresholds.end() && threshold->second > 0 && ready >= threshold->second)
		{
			emit("backlog.threshold", name, "alert", {{"ready", ready}, {"threshold", threshold->second}});
		}
		auto& streak = state.streaks[name];
		if (!previous || !previous->queues.contains(name))
		{
			streak = {};
			continue;
		}
		const auto& prior = previous->queues.at(name);
		const auto& old = prior.metrics;
		Json enabled = sample.policy.is_null() ? Json(nullptr) : sample.policy.at("dlq").at("enabled");
		if (m.at("dlq") > old.at("dlq"))
		{
			std::vector<std::string> keys;
			bool complete_prior = prior.keys && prior.keys->size() == old.at("dlq").get<size_t>();
			bool partial = !complete_prior || !sample.keys || sample.keys->size() != m.at("dlq").get<size_t>();
			if (sample.keys && complete_prior)
			{
				std::ranges::set_difference(*sample.keys, *prior.keys, std::back_inserter(keys));
			}
			emit("dlq.increased", name, "alert",
				 {{"previous", old.at("dlq")},
				  {"current", m.at("dlq")},
				  {"newKeys", keys},
				  {"partialKeys", partial},
				  {"dlqEnabled", enabled}},
				 enabled == false ? Json::array({"INC-24"}) : Json::array());
		}
		streak.stalled = ready > 0 && m.at("ready") >= old.at("ready") ? streak.stalled + 1 : 0;
		streak.retry = m.at("delayed") > old.at("delayed") ? streak.retry + 1 : 0;
		streak.inflight = enabled == false && m.at("inflight") > 0 && m.at("inflight") >= old.at("inflight")
							  ? streak.inflight + 1
							  : 0;
		if (streak.stalled >= settings.stalled)
		{
			emit("backlog.stalled", name, "suspect",
				 {{"ready", ready}, {"consumeDelta", consume}, {"cycles", streak.stalled}});
		}
		if (streak.retry >= settings.retry && std::ranges::find(settings.collisions, name) == settings.collisions.end())
		{
			emit("retry.storm", name, "suspect", {{"delayed", m.at("delayed")}, {"cycles", streak.retry}});
		}
		if (streak.inflight >= settings.inflight)
		{
			emit("inflight.suspect", name, "suspect", {{"inflight", m.at("inflight")}, {"cycles", streak.inflight}},
				 {"INC-24"});
		}
	}
	return events;
}
} // namespace Agent
