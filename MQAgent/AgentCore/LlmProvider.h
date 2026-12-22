#pragma once
#include "MqClient.h"
#include <expected>
#include <stop_token>
#include <string>

namespace Agent
{
struct LlmRequest
{
	std::string system;
	Json messages = Json::array();
	Json tools = Json::array();
	std::string tool_choice = "auto";
	std::stop_token stop;
};

struct LlmResponse
{
	Json content = Json::array();
	std::string stop_reason;
	Json stop_details;
	std::string model;
};

struct ProviderError
{
	std::string code;
	std::string message;
};

class ILlmProvider
{
public:
	virtual ~ILlmProvider(void) = default;
	virtual auto complete(const LlmRequest& request) -> std::expected<LlmResponse, ProviderError> = 0;
};

// Content blocks stay raw JSON so thinking and fallback blocks are replayed unchanged.
inline auto parse_message(const Json& message) -> std::expected<LlmResponse, ProviderError>
{
	if (!message.is_object() || !message.contains("content") || !message.at("content").is_array() ||
		!message.contains("stop_reason") || !message.at("stop_reason").is_string())
	{
		return std::unexpected(ProviderError{"invalid_response", "response has no content array or stop_reason"});
	}
	LlmResponse response;
	response.content = message.at("content");
	response.stop_reason = message.at("stop_reason").get<std::string>();
	response.stop_details = message.value("stop_details", Json(nullptr));
	if (message.contains("model") && message.at("model").is_string())
	{
		response.model = message.at("model").get<std::string>();
	}
	return response;
}
} // namespace Agent
