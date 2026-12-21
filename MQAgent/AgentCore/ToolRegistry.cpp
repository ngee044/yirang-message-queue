#include "ToolRegistry.h"

namespace Agent
{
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
} // namespace Agent
