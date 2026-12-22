#include "ToolRegistry.h"
#include <format>
#include <string>

namespace Agent
{
auto tool_error(const std::string& code, const std::string& message, bool retryable) -> Json
{
	return {{"is_error", true}, {"content", {{"code", code}, {"message", message}, {"retryable", retryable}}}};
}

auto DenyApprover::approve(const std::string&, const Json&) -> bool
{
	return false;
}

StreamApprover::StreamApprover(std::istream& input, std::ostream& output) : input_(input), output_(output)
{
}

auto StreamApprover::approve(const std::string& tool, const Json& input) -> bool
{
	// ensure_ascii keeps model-chosen control or bidi characters from reaching the terminal raw.
	output_ << std::format("Allow {} {}? [y/N]: ", tool, input.dump(-1, ' ', true)) << std::flush;
	std::string answer;
	if (!std::getline(input_, answer))
	{
		return false;
	}
	return answer == "y" || answer == "Y" || answer == "yes";
}

auto ToolRegistry::add(ITool tool) -> std::expected<void, std::string>
{
	if (!tools_.try_emplace(tool.name, std::move(tool)).second)
	{
		return std::unexpected("duplicate tool name");
	}
	return {};
}

auto ToolRegistry::find(const std::string& name) const -> const ITool*
{
	auto it = tools_.find(name);
	return it == tools_.end() ? nullptr : &it->second;
}

auto ToolRegistry::definitions(void) const -> Json
{
	Json definitions = Json::array();
	for (const auto& [name, tool] : tools_)
	{
		definitions.push_back({{"name", name}, {"description", tool.description}, {"input_schema", tool.input_schema}});
	}
	return definitions;
}

auto ToolRegistry::policy(Effect effect, bool unattended) -> Policy
{
	if (effect == Effect::Read)
	{
		return Policy::Bypass;
	}
	return unattended ? Policy::Deny : Policy::Ask;
}

auto ToolRegistry::invoke(const std::string& name, const Json& input, IApprover& approver, bool unattended,
						  std::stop_token stop) const -> Json
{
	const auto* tool = find(name);
	if (tool == nullptr)
	{
		return tool_error("UNKNOWN_TOOL", "tool is not registered");
	}
	switch (policy(tool->effect, unattended))
	{
	case Policy::Deny:
		return tool_error("DENIED", "denied by policy in unattended mode");
	case Policy::Ask:
		if (!approver.approve(name, input))
		{
			return tool_error("DENIED", "rejected by operator");
		}
		// The prompt can outlive a cancel; an approval given after it must not run the tool.
		if (stop.stop_requested())
		{
			return tool_error("CANCELLED", "request cancelled before the tool ran");
		}
		break;
	case Policy::Bypass:
		break;
	}
	return tool->execute(input);
}
} // namespace Agent
