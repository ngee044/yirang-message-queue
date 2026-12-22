#pragma once
#include "MqClient.h"
#include <functional>
#include <istream>
#include <ostream>
#include <stop_token>

namespace Agent
{
enum class Effect
{
	Read,
	Mutate
};

enum class Policy
{
	Bypass,
	Ask,
	Deny
};

struct ITool
{
	std::string name, description;
	Json input_schema;
	Effect effect;
	std::function<Json(const Json&)> execute;
};

// Failed tool result envelope shared by every tool path: {is_error, content{code, message, retryable}}.
auto tool_error(const std::string& code, const std::string& message, bool retryable = false) -> Json;

class IApprover
{
public:
	virtual ~IApprover(void) = default;
	virtual auto approve(const std::string& tool, const Json& input) -> bool = 0;
};

class DenyApprover final : public IApprover
{
public:
	auto approve(const std::string& tool, const Json& input) -> bool override;
};

class StreamApprover final : public IApprover
{
public:
	StreamApprover(std::istream& input, std::ostream& output);
	auto approve(const std::string& tool, const Json& input) -> bool override;

private:
	std::istream& input_;
	std::ostream& output_;
};

class ToolRegistry
{
public:
	auto add(ITool tool) -> std::expected<void, std::string>;
	auto find(const std::string& name) const -> const ITool*;
	auto definitions(void) const -> Json;
	auto invoke(const std::string& name, const Json& input, IApprover& approver, bool unattended,
				std::stop_token stop = {}) const -> Json;

	static auto policy(Effect effect, bool unattended) -> Policy;

private:
	std::map<std::string, ITool> tools_;
};
} // namespace Agent
