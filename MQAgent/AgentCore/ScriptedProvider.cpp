#include "ScriptedProvider.h"
#include <format>
#include <fstream>

namespace Agent
{
ScriptedProvider::ScriptedProvider(std::vector<Json> responses) : responses_(std::move(responses))
{
}

auto ScriptedProvider::complete(const LlmRequest& request) -> std::expected<LlmResponse, ProviderError>
{
	std::lock_guard lock(mutex_);
	if (request.stop.stop_requested())
	{
		return std::unexpected(ProviderError{"cancelled", "request cancelled"});
	}
	requests_.push_back({{"system", request.system},
						 {"messages", request.messages},
						 {"tools", request.tools},
						 {"tool_choice", request.tool_choice}});
	if (next_ >= responses_.size())
	{
		return std::unexpected(ProviderError{"script_exhausted", "no scripted response left"});
	}
	return parse_message(responses_[next_++]);
}

auto ScriptedProvider::requests(void) const -> std::vector<Json>
{
	std::lock_guard lock(mutex_);
	return requests_;
}

auto load_script(const std::string& path) -> std::expected<std::vector<Json>, std::string>
{
	std::ifstream input(path);
	if (!input)
	{
		return std::unexpected("cannot open provider script");
	}
	Json script;
	try
	{
		script = Json::parse(input, nullptr, false);
	}
	catch (const std::ios_base::failure& e)
	{
		// libstdc++ throws when a read fails, for example with EIO.
		return std::unexpected(std::format("cannot read provider script: {}", e.what()));
	}
	if (!script.is_array())
	{
		return std::unexpected("provider script must be a JSON array of Messages API responses");
	}
	return script.get<std::vector<Json>>();
}
} // namespace Agent
