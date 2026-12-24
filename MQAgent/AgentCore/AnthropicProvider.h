#pragma once
#include "HttpTransport.h"
#include "LlmProvider.h"
#include <chrono>
#include <functional>
#include <optional>
#include <random>

namespace Agent
{
struct Credentials
{
	std::string header;
	std::string value;
};

auto resolve_credentials(const std::string& api_key_env) -> std::optional<Credentials>;

struct AnthropicSettings
{
	std::string url = "https://api.anthropic.com/v1/messages";
	std::string model = "claude-opus-5-5";
	std::string effort = "medium";
	int max_tokens = 16000;
	bool fallbacks = true;
	int max_retries = 3;
};

// Returns false when the stop token ends the wait early.
using RetryWait = std::function<bool(std::chrono::milliseconds, std::stop_token)>;

class AnthropicProvider final : public ILlmProvider
{
public:
	AnthropicProvider(IHttpTransport& transport, AnthropicSettings settings, Credentials credentials,
					  RetryWait wait = {});
	auto complete(const LlmRequest& request) -> std::expected<LlmResponse, ProviderError> override;

private:
	auto body(const LlmRequest& request) const -> Json;
	auto headers(void) const -> HttpHeaders;
	// Empty when the server asks for a longer wait than the agent allows.
	auto backoff(int attempt, const HttpResponse& response) -> std::optional<std::chrono::milliseconds>;

	IHttpTransport& transport_;
	AnthropicSettings settings_;
	Credentials credentials_;
	RetryWait wait_;
	std::minstd_rand random_;
};
} // namespace Agent
