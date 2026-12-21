#pragma once
#include "ToolRegistry.h"

namespace Agent
{
auto register_mq_tools(ToolRegistry& registry, IMqClient& client, bool allow_mutation)
	-> std::expected<void, std::string>;
}
