#pragma once
#include "DetectionRules.h"
#include "LogTypes.h"
#include <chrono>

namespace Agent
{
enum class Command
{
	Watch,
	Ask
};

struct ProviderSettings
{
	std::string type, model, effort, api_key_env, script_path;
	int max_tokens = 16000;
	bool fallbacks = true;
};

struct AgentConfigurations
{
	MailboxIPC::ClientConfig ipc;
	std::string id, report_dir, log_root;
	Utilities::LogTypes console, file;
	RuleSettings rules;
	std::chrono::milliseconds interval{};
	std::size_t batch_size = 20;
	int64_t max_cycles = 0;
	bool allow_mutation = false;
	std::vector<std::string> notes;

	Command command = Command::Watch;
	std::string question;
	bool rules_only = false;
	ProviderSettings provider;
	std::string transcript_dir, approval_mode, system_prompt;
	int max_turns = 8;
	int64_t max_llm_calls_per_hour = 6;
};

auto load_config(int argc, char* argv[]) -> std::expected<AgentConfigurations, std::string>;
} // namespace Agent
