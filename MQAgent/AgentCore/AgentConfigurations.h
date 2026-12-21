#pragma once
#include "DetectionRules.h"
#include "LogTypes.h"
#include <chrono>

namespace Agent
{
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
};

auto load_config(int argc, char* argv[]) -> std::expected<AgentConfigurations, std::string>;
} // namespace Agent
