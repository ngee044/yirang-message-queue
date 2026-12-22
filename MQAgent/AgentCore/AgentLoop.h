#pragma once
#include "CircuitBreaker.h"
#include "LlmProvider.h"
#include "ToolRegistry.h"
#include "Transcript.h"
#include <atomic>
#include <stop_token>

namespace Agent
{
enum class AgentState
{
	Idle,
	Generating,
	WaitingForTools,
	Finalizing
};

struct LoopSettings
{
	std::string system_prompt;
	int max_turns = 8;
	bool unattended = false;
};

struct LoopOutcome
{
	// completed | refusal | cancelled | max_turns | circuit_breaker | max_tokens | invalid_response
	// | unexpected_stop_reason | internal_error | provider error code (auth, retry_exhausted, ...)
	std::string status;
	std::string detail;
	std::string request_id;
	std::string stop_reason;
	std::string assistant_text;
	int turns = 0;

	auto succeeded(void) const -> bool;
};

class AgentLoop
{
public:
	AgentLoop(ILlmProvider& provider, const ToolRegistry& tools, IApprover& approver, Transcript& transcript,
			  LoopSettings settings);
	auto run(const Json& user_content, const std::string& trigger, std::stop_token stop)
		-> std::expected<LoopOutcome, std::string>;
	auto state(void) const -> AgentState;

private:
	auto run_turns(LoopOutcome& outcome, const Json& user_content, std::stop_token stop) -> Result;
	auto run_tools(LoopOutcome& outcome, const Json& calls, bool kill, std::stop_token stop, CircuitBreaker& breaker)
		-> Json;

	ILlmProvider& provider_;
	const ToolRegistry& tools_;
	IApprover& approver_;
	Transcript& transcript_;
	LoopSettings settings_;
	std::atomic<AgentState> state_ = AgentState::Idle;
};
} // namespace Agent
