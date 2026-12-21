#pragma once
#include "MqClient.h"
#include <functional>

namespace Agent
{
enum class Effect
{
	Read,
	Mutate
};

struct ITool
{
	std::string name, description;
	Json input_schema;
	Effect effect;
	std::function<Json(const Json&)> execute;
};

class ToolRegistry
{
public:
	auto add(ITool tool) -> std::expected<void, std::string>;
	auto find(const std::string& name) const -> const ITool*;

private:
	std::map<std::string, ITool> tools_;
};
} // namespace Agent
