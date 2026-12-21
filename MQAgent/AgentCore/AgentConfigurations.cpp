#include "AgentConfigurations.h"
#include "ArgumentParser.h"
#include <algorithm>
#include <charconv>
#include <filesystem>
#include <format>
#include <fstream>
#include <stdexcept>
using namespace Utilities;

namespace Agent
{
namespace
{
auto number(const Json& values, const char* key, int fallback, int minimum = 1, int maximum = INT32_MAX) -> int
{
	if (!values.contains(key))
	{
		return fallback;
	}
	const auto& value = values.at(key);
	if (!value.is_number_integer() || value < minimum || value > maximum)
	{
		throw std::invalid_argument(key);
	}
	return value.get<int>();
}

auto valid_name(const std::string& name, size_t limit) -> bool
{
	return !name.empty() && name.size() <= limit && name != "." && name != ".." &&
		   name.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-") ==
			   std::string::npos;
}

auto add_queues(RuleSettings& rules, const Json& config, bool registered) -> void
{
	const auto queues = config.value("queues", Json::array());
	if (!queues.is_array())
	{
		throw std::invalid_argument("queues");
	}
	for (const auto& queue : queues)
	{
		auto name = queue.at("name").get<std::string>();
		if (!valid_name(name, 256))
		{
			throw std::invalid_argument("queue name");
		}
		rules.thresholds.try_emplace(name, registered ? 0 : number(queue, "backlogThreshold", 0, 0));
	}
}
} // namespace
auto load_config(int argc, char* argv[]) -> std::expected<AgentConfigurations, std::string>
try
{
	ArgumentParser args(argc, argv);
	std::ifstream input(std::filesystem::path(args.program_folder()) / "agent_configuration.json");
	auto config = Json::parse(input);
	auto& ipc = config.at("ipc");
	auto& output = config.at("output");
	AgentConfigurations result;
	bool rules_only = config.at("provider").at("type") == "none";
	for (int i = 2; i < argc; ++i)
	{
		std::string key = argv[i];
		if (key == "--no-llm")
		{
			rules_only = true;
			continue;
		}
		if (++i >= argc || std::string_view(argv[i]).starts_with("--") || !*argv[i])
		{
			return std::unexpected("missing option value");
		}
		std::string value = argv[i];
		if (key == "--ipc-root")
		{
			ipc["root"] = value;
		}
		else if (key == "--report-dir")
		{
			output["reportDir"] = value;
		}
		else if (key == "--client-id")
		{
			config["clientId"] = value;
		}
		else if (key == "--timeout" || key == "--max-cycles")
		{
			int n = 0;
			const auto end = value.data() + value.size();
			auto parsed = std::from_chars(value.data(), end, n);
			if (parsed.ec != std::errc{} || parsed.ptr != end || n <= 0)
			{
				return std::unexpected("expected positive integer");
			}
			if (key == "--timeout")
			{
				ipc["timeoutMs"] = n;
			}
			else
			{
				result.max_cycles = n;
			}
		}
		else
		{
			return std::unexpected("unknown option");
		}
	}
	if (!rules_only)
	{
		return std::unexpected("LLM mode is not implemented (WP-2), use --no-llm");
	}
	result.id = config.at("clientId");
	result.ipc = {ipc.at("root"), ipc.at("requestsDir"), ipc.at("responsesDir"), number(ipc, "timeoutMs", 3000)};
	result.report_dir = output.at("reportDir");
	if (!valid_name(result.id, 128) || result.report_dir.empty() || result.ipc.root.empty() ||
		result.ipc.requests_dir.empty() || result.ipc.responses_dir.empty())
	{
		return std::unexpected("invalid client id or path");
	}
	result.allow_mutation = config.at("agent").at("allowMutation").get<bool>();
	const auto& log = config.at("logging");
	result.log_root = log.at("logRoot");
	result.console = static_cast<LogTypes>(number(log, "writeConsole", 3, 0, 7));
	result.file = static_cast<LogTypes>(number(log, "writeFile", 0, 0, 7));
	const auto& watch = config.at("watch");
	if (!watch.is_object())
	{
		return std::unexpected("invalid watch configuration");
	}
	result.interval = std::chrono::milliseconds(std::max(1000, number(watch, "pollIntervalMs", 5000, INT32_MIN)));
	result.batch_size = number(watch, "maxBatchEvents", 20);
	auto& rules = result.rules;
	rules.cooldown_ms = 1000LL * number(watch, "cooldownSec", 600, 0);
	rules.unreachable = number(watch, "unreachableCount", 2);
	rules.minimum = number(watch, "errorRateMinRequests", 20);
	rules.ratio = watch.value("errorRateRatio", 0.2);
	if (rules.ratio < 0 || rules.ratio > 1)
	{
		return std::unexpected("invalid error rate");
	}
	rules.stalled = number(watch, "stalledCycles", 6);
	rules.retry = number(watch, "retryStormCycles", 3);
	rules.surge = number(watch, "nackSurgePerCycle", 20);
	rules.inflight = number(watch, "inflightSuspectCycles", 12);
	add_queues(rules, config, false);
	auto path = config.value("daemonConfigPath", "");
	if (path.empty())
	{
		result.notes.emplace_back("daemonConfigPath is empty: registered-queue load and INC-26 check skipped");
	}
	else
	{
		std::ifstream daemon_file(path);
		auto daemon = Json::parse(daemon_file);
		add_queues(rules, daemon, true);
		std::vector<std::string> names;
		for (const auto& [name, threshold] : rules.thresholds)
		{
			names.push_back(name);
		}
		rules.collisions = find_meta_dir_collisions(daemon, names);
		for (const auto& name : rules.collisions)
		{
			result.notes.push_back(std::format("WARNING INC-26: {} collides with metaDir", name));
		}
	}
	return result;
}
catch (const std::exception&)
{
	return std::unexpected("cannot read or validate agent or daemon configuration");
}
} // namespace Agent
