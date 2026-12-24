#include "AgentLoop.h"
#include "Logger.h"
#include <format>
#include <optional>
using namespace Utilities;

namespace Agent
{
namespace
{
auto type_of(const Json& block) -> std::string
{
	if (block.is_object() && block.contains("type") && block.at("type").is_string())
	{
		return block.at("type").get<std::string>();
	}
	return {};
}

auto text_of(const Json& content) -> std::string
{
	std::string text;
	for (const auto& block : content)
	{
		if (type_of(block) == "text" && block.contains("text") && block.at("text").is_string())
		{
			text += (text.empty() ? "" : "\n") + block.at("text").get<std::string>();
		}
	}
	return text;
}

auto tool_calls(const Json& content) -> std::optional<Json>
{
	Json calls = Json::array();
	for (const auto& block : content)
	{
		if (type_of(block) != "tool_use")
		{
			continue;
		}
		if (!block.contains("id") || !block.at("id").is_string() || !block.contains("name") ||
			!block.at("name").is_string() || !block.contains("input") || !block.at("input").is_object())
		{
			return std::nullopt;
		}
		calls.push_back(block);
	}
	if (calls.empty())
	{
		return std::nullopt;
	}
	return calls;
}

const std::string unregistered = "<unregistered>";

auto message_entry(const std::string& role, const Json& content) -> Json
{
	return {{"type", "message"}, {"role", role}, {"content", content}};
}
} // namespace

auto LoopOutcome::succeeded(void) const -> bool
{
	return status == "completed" || status == "refusal";
}

AgentLoop::AgentLoop(ILlmProvider& provider, const ToolRegistry& tools, IApprover& approver, Transcript& transcript,
					 LoopSettings settings)
	: provider_(provider), tools_(tools), approver_(approver), transcript_(transcript), settings_(std::move(settings))
{
}

auto AgentLoop::state(void) const -> AgentState
{
	return state_;
}

auto AgentLoop::run(const Json& user_content, const std::string& trigger, std::stop_token stop)
	-> std::expected<LoopOutcome, std::string>
{
	LoopOutcome outcome;
	outcome.request_id = transcript_.begin_request();
	Logger::handle().write(LogTypes::Information,
						   std::format("agent.request.start request_id={} trigger={}", outcome.request_id, trigger));
	Result result;
	try
	{
		result = run_turns(outcome, user_content, stop);
	}
	catch (const std::exception&)
	{
		// nlohmann throws on malformed blocks or non-UTF-8 text; what() may quote the body, so it is not logged.
		outcome.status = "internal_error";
		outcome.detail = "exception while running the request";
	}
	state_ = AgentState::Finalizing;
	if (result)
	{
		result = transcript_.append(outcome.request_id, {{"type", "outcome"},
														 {"status", outcome.status},
														 {"detail", outcome.detail},
														 {"stop_reason", outcome.stop_reason},
														 {"turns", outcome.turns}});
	}
	Logger::handle().write(LogTypes::Information,
						   std::format("agent.request.end request_id={} status={} turns={} transcript={}",
									   outcome.request_id, outcome.status, outcome.turns, result ? "ok" : "failed"));
	state_ = AgentState::Idle;
	if (!result)
	{
		return std::unexpected(result.error());
	}
	return outcome;
}

auto AgentLoop::run_turns(LoopOutcome& outcome, const Json& user_content, std::stop_token stop) -> Result
{
	const auto& request_id = outcome.request_id;
	if (auto written = transcript_.append(request_id, message_entry("user", user_content)); !written)
	{
		return written;
	}
	Json messages = Json::array({{{"role", "user"}, {"content", user_content}}});
	const auto definitions = tools_.definitions();
	CircuitBreaker breaker;
	while (outcome.turns < settings_.max_turns)
	{
		if (stop.stop_requested())
		{
			outcome.status = "cancelled";
			return {};
		}
		state_ = AgentState::Generating;
		++outcome.turns;
		const bool kill = breaker.tripped();
		auto response =
			provider_.complete({settings_.system_prompt, messages, definitions, kill ? "none" : "auto", stop});
		if (!response)
		{
			outcome.status = response.error().code;
			outcome.detail = response.error().message;
			return {};
		}
		outcome.stop_reason = response->stop_reason;
		auto entry = message_entry("assistant", response->content);
		entry["stop_reason"] = response->stop_reason;
		entry["model"] = response->model;
		if (!response->stop_details.is_null())
		{
			entry["stop_details"] = response->stop_details;
		}
		if (auto written = transcript_.append(request_id, std::move(entry)); !written)
		{
			return written;
		}
		messages.push_back({{"role", "assistant"}, {"content", response->content}});
		Logger::handle().write(LogTypes::Information,
							   std::format("agent.provider.response request_id={} turn={} stop_reason={}", request_id,
										   outcome.turns, response->stop_reason));
		const auto& reason = response->stop_reason;
		if (reason == "end_turn" || reason == "refusal")
		{
			outcome.status = reason == "refusal" ? "refusal" : "completed";
			outcome.assistant_text = text_of(response->content);
			return {};
		}
		if (reason == "max_tokens")
		{
			outcome.status = "max_tokens";
			return {};
		}
		if (reason != "tool_use")
		{
			outcome.status = "unexpected_stop_reason";
			outcome.detail = reason;
			return {};
		}
		auto calls = tool_calls(response->content);
		if (!calls)
		{
			outcome.status = "invalid_response";
			outcome.detail = "tool_use response without valid tool_use blocks";
			return {};
		}
		state_ = AgentState::WaitingForTools;
		auto results = run_tools(outcome, *calls, kill, stop, breaker);
		if (auto written = transcript_.append(request_id, message_entry("user", results)); !written)
		{
			return written;
		}
		messages.push_back({{"role", "user"}, {"content", std::move(results)}});
		if (!outcome.status.empty())
		{
			return {};
		}
	}
	if (stop.stop_requested())
	{
		outcome.status = "cancelled";
		return {};
	}
	outcome.status = "max_turns";
	outcome.detail = std::format("stopped after {} turns", settings_.max_turns);
	return {};
}

auto AgentLoop::run_tools(LoopOutcome& outcome, const Json& calls, bool kill, std::stop_token stop,
						  CircuitBreaker& breaker) -> Json
{
	Json results = Json::array();
	for (const auto& call : calls)
	{
		const auto name = call.at("name").get<std::string>();
		// The name is model output; only registered names reach the operations log.
		const auto& label = tools_.find(name) != nullptr ? name : unregistered;
		Json result;
		if (breaker.tripped())
		{
			// An open breaker runs no further tool. Only a request made after tool_choice none ends the run.
			result = tool_error("CIRCUIT_BREAKER", "not executed: circuit breaker open");
			if (kill)
			{
				outcome.status = "circuit_breaker";
			}
		}
		else if (stop.stop_requested())
		{
			result = tool_error("CANCELLED", "request cancelled before the tool ran");
			outcome.status = "cancelled";
		}
		else
		{
			result = tools_.invoke(name, call.at("input"), approver_, settings_.unattended, stop);
			const bool success = !result.at("is_error").get<bool>();
			if (!success && stop.stop_requested() && result.at("content").value("code", "") == "CANCELLED")
			{
				// Cancelled while the operator was being asked: a cancellation, not a tool failure.
				outcome.status = "cancelled";
			}
			else
			{
				breaker.record(name, success);
				Logger::handle().write(LogTypes::Information,
									   std::format("agent.tool.call request_id={} tool={} success={}",
												   outcome.request_id, label, success));
				if (breaker.tripped())
				{
					Logger::handle().write(LogTypes::Error, std::format("agent.breaker.stop request_id={} tool={}",
																		outcome.request_id, label));
				}
			}
		}
		results.push_back({{"type", "tool_result"},
						   {"tool_use_id", call.at("id")},
						   {"content", result.at("content").dump()},
						   {"is_error", result.at("is_error")}});
	}
	return results;
}
} // namespace Agent
