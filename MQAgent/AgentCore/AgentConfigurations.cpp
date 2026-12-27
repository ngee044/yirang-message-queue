#include "AgentConfigurations.h"
#include "ArgumentParser.h"
#include <algorithm>
#include <charconv>
#include <filesystem>
#include <format>
#include <fstream>
#include <iterator>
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

auto parse_file(const std::filesystem::path& path) -> Json
{
	std::ifstream input(path);
	try
	{
		return Json::parse(input);
	}
	catch (const Json::parse_error& error)
	{
		// what() quotes the input, which may hold a key pasted there by mistake.
		throw std::invalid_argument(std::format("{} at byte {}", path.string(), error.byte));
	}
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
		const auto name = queue.is_object() ? queue.value("name", Json()) : Json();
		// The daemon registers no name with a '.', although requests may carry one.
		if (!name.is_string() || !valid_name(name.get<std::string>(), 256) ||
			(registered && name.get<std::string>().contains('.')))
		{
			if (registered)
			{
				// The daemon drops only this entry and serves the rest.
				continue;
			}
			throw std::invalid_argument("queue name");
		}
		rules.thresholds.try_emplace(name.get<std::string>(), registered ? 0 : number(queue, "backlogThreshold", 0, 0));
	}
}

auto load_llm_settings(AgentConfigurations& result, const Json& config, const std::string& program_folder)
	-> std::expected<void, std::string>
{
	const auto& provider = config.at("provider");
	auto& settings = result.provider;
	settings.type = provider.at("type").get<std::string>();
	if (settings.type != "anthropic" && settings.type != "scripted")
	{
		return std::unexpected("provider.type must be anthropic, scripted or none");
	}
	settings.model = provider.value("model", "claude-opus-5-5");
	settings.effort = provider.value("effort", "medium");
	settings.max_tokens = number(provider, "maxTokens", 16000, 1, 128000);
	settings.api_key_env = provider.value("apiKeyEnv", "ANTHROPIC_API_KEY");
	settings.fallbacks = provider.value("fallbacks", true);
	settings.script_path = provider.value("scriptPath", "");
	if (settings.model.empty() || settings.api_key_env.empty() ||
		(settings.type == "scripted" && settings.script_path.empty()))
	{
		return std::unexpected("invalid provider configuration");
	}
	const auto& agent = config.at("agent");
	result.max_turns = number(agent, "maxTurns", 8, 1, 64);
	result.approval_mode = agent.value("approvalMode", "interactive");
	if (result.approval_mode != "interactive" && result.approval_mode != "deny")
	{
		return std::unexpected("agent.approvalMode must be interactive or deny");
	}
	result.max_llm_calls_per_hour = number(config.at("watch"), "maxLlmCallsPerHour", 6);
	result.transcript_dir = config.at("output").value("transcriptDir", "");
	if (result.transcript_dir.empty())
	{
		return std::unexpected("output.transcriptDir is required in LLM mode");
	}
	std::ifstream prompt(std::filesystem::path(program_folder) / "agent_system_prompt.md");
	result.system_prompt.assign(std::istreambuf_iterator<char>(prompt), std::istreambuf_iterator<char>());
	if (result.system_prompt.empty())
	{
		return std::unexpected("agent_system_prompt.md is missing or empty");
	}
	return {};
}
} // namespace
auto load_config(int argc, char* argv[]) -> std::expected<AgentConfigurations, std::string>
try
{
	ArgumentParser args(argc, argv);
	auto config = parse_file(std::filesystem::path(args.program_folder()) / "agent_configuration.json");
	auto& ipc = config.at("ipc");
	auto& output = config.at("output");
	AgentConfigurations result;
	const std::string command = argc > 1 ? argv[1] : "";
	if (command != "watch" && command != "ask")
	{
		return std::unexpected("expected watch, ask or help");
	}
	int first = 2;
	if (command == "ask")
	{
		if (argc < 3 || !*argv[2] || std::string_view(argv[2]).starts_with("--"))
		{
			return std::unexpected("ask requires a question");
		}
		result.command = Command::Ask;
		result.question = argv[2];
		first = 3;
	}
	bool rules_only = config.at("provider").at("type") == "none";
	for (int i = first; i < argc; ++i)
	{
		std::string key = argv[i];
		if (result.command == Command::Ask && (key == "--no-llm" || key == "--max-cycles"))
		{
			return std::unexpected("--no-llm and --max-cycles apply to watch only");
		}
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
	if (rules_only && result.command == Command::Ask)
	{
		return std::unexpected("ask requires an LLM provider (provider.type is none)");
	}
	result.rules_only = rules_only;
	if (!rules_only)
	{
		if (auto loaded = load_llm_settings(result, config, args.program_folder()); !loaded)
		{
			return std::unexpected(loaded.error());
		}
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
	rules.unreachable = number(watch, "unreachableCount", rules.unreachable);
	rules.minimum = number(watch, "errorRateMinRequests", rules.minimum);
	rules.ratio = watch.value("errorRateRatio", rules.ratio);
	if (rules.ratio < 0 || rules.ratio > 1)
	{
		return std::unexpected("invalid error rate");
	}
	rules.stalled = number(watch, "stalledCycles", rules.stalled);
	rules.retry = number(watch, "retryStormCycles", rules.retry);
	rules.surge = number(watch, "nackSurgePerCycle", rules.surge);
	rules.inflight = number(watch, "inflightSuspectCycles", rules.inflight);
	add_queues(rules, config, false);
	auto path = config.value("daemonConfigPath", "");
	if (path.empty())
	{
		result.notes.emplace_back("daemonConfigPath is empty: registered-queue load and INC-26 check skipped");
	}
	else
	{
		auto daemon = parse_file(path);
		add_queues(rules, daemon, true);
		std::vector<std::string> names;
		for (const auto& [name, threshold] : rules.thresholds)
		{
			names.push_back(name);
		}
		rules.collisions = find_meta_dir_collisions(daemon, names);
		for (const auto& name : rules.collisions)
		{
			result.notes.push_back(std::format("WARNING INC-26: older daemons may miscount delayed messages in {} because it shares metaDir", name));
		}
	}
	return result;
}
catch (const std::exception& error)
{
	return std::unexpected(std::format("cannot read or validate agent or daemon configuration: {}", error.what()));
}
} // namespace Agent
