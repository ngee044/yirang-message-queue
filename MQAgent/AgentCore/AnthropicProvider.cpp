#include "AnthropicProvider.h"
#include "Logger.h"
#include <algorithm>
#include <charconv>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <format>
#include <mutex>
using namespace Utilities;

namespace Agent
{
namespace
{
constexpr auto api_version = "2026-10-21";
constexpr auto fallback_beta = "server-side-fallback-2026-07-01";
constexpr auto max_retry_after = std::chrono::milliseconds(60000);

auto interruptible_wait(std::chrono::milliseconds delay, std::stop_token stop) -> bool
{
	std::mutex mutex;
	std::condition_variable_any cv;
	std::unique_lock lock(mutex);
	cv.wait_for(lock, stop, delay, [] { return false; });
	return !stop.stop_requested();
}

auto cancelled(void) -> std::unexpected<ProviderError>
{
	return std::unexpected(ProviderError{"cancelled", "request cancelled"});
}

auto error_type(const std::string& body) -> std::string
{
	auto parsed = Json::parse(body, nullptr, false);
	if (parsed.is_object() && parsed.contains("error") && parsed.at("error").is_object())
	{
		const auto& error = parsed.at("error");
		if (error.contains("type") && error.at("type").is_string())
		{
			return error.at("type").get<std::string>();
		}
	}
	return "unknown_error";
}
} // namespace

auto resolve_credentials(const std::string& api_key_env) -> std::optional<Credentials>
{
	if (const char* key = std::getenv(api_key_env.c_str()); key && *key)
	{
		return Credentials{"x-api-key", key};
	}
	if (const char* token = std::getenv("ANTHROPIC_AUTH_TOKEN"); token && *token)
	{
		return Credentials{"authorization", std::format("Bearer {}", token)};
	}
	return std::nullopt;
}

AnthropicProvider::AnthropicProvider(IHttpTransport& transport, AnthropicSettings settings, Credentials credentials,
									 RetryWait wait)
	: transport_(transport), settings_(std::move(settings)), credentials_(std::move(credentials)),
	  wait_(wait ? std::move(wait) : RetryWait(interruptible_wait)), random_(std::random_device{}())
{
}

auto AnthropicProvider::body(const LlmRequest& request) const -> Json
{
	Json body = {{"model", settings_.model},
				 {"max_tokens", settings_.max_tokens},
				 {"messages", request.messages},
				 {"output_config", {{"effort", settings_.effort}}}};
	if (!request.system.empty())
	{
		body["system"] = request.system;
	}
	if (!request.tools.empty())
	{
		body["tools"] = request.tools;
		body["tool_choice"] = {{"type", request.tool_choice}};
	}
	if (settings_.fallbacks)
	{
		body["fallbacks"] = "default";
	}
	return body;
}

auto AnthropicProvider::headers(void) const -> HttpHeaders
{
	HttpHeaders headers = {{"content-type", "application/json"},
						   {"anthropic-version", api_version},
						   {credentials_.header, credentials_.value}};
	if (settings_.fallbacks)
	{
		headers.emplace_back("anthropic-beta", fallback_beta);
	}
	return headers;
}

auto AnthropicProvider::backoff(int attempt, const HttpResponse& response) -> std::chrono::milliseconds
{
	if (auto found = response.headers.find("retry-after"); found != response.headers.end())
	{
		const auto& text = found->second;
		double seconds = 0;
		auto parsed = std::from_chars(text.data(), text.data() + text.size(), seconds);
		if (parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size() && std::isfinite(seconds) &&
			seconds >= 0)
		{
			const double capped = std::min(seconds * 1000, static_cast<double>(max_retry_after.count()));
			return std::chrono::milliseconds(static_cast<int64_t>(capped));
		}
	}
	const int64_t base = 1000LL << attempt;
	std::uniform_int_distribution<int64_t> jitter(0, base / 2);
	return std::chrono::milliseconds(base + jitter(random_));
}

auto AnthropicProvider::complete(const LlmRequest& request) -> std::expected<LlmResponse, ProviderError>
{
	const auto payload = body(request).dump();
	const auto header_list = headers();
	for (int attempt = 0;; ++attempt)
	{
		if (request.stop.stop_requested())
		{
			return cancelled();
		}
		auto response = transport_.post(settings_.url, header_list, payload, request.stop);
		if (!response)
		{
			if (request.stop.stop_requested())
			{
				return cancelled();
			}
			Logger::handle().write(LogTypes::Error, std::format("agent.provider.transport_error attempt={}", attempt));
			return std::unexpected(ProviderError{"transport", response.error()});
		}
		const auto status = response->status;
		if (status >= 200 && status < 300)
		{
			auto parsed = Json::parse(response->body, nullptr, false);
			if (parsed.is_discarded())
			{
				return std::unexpected(ProviderError{"invalid_response", "response body is not JSON"});
			}
			return parse_message(parsed);
		}
		if (status == 401 || status == 403)
		{
			Logger::handle().write(LogTypes::Error, std::format("agent.provider.auth_failed status={}", status));
			return std::unexpected(ProviderError{"auth", std::format("HTTP {}", status)});
		}
		const bool retryable = status == 429 || status == 529 || (status >= 500 && status < 600);
		if (!retryable)
		{
			return std::unexpected(
				ProviderError{"request_rejected", std::format("HTTP {} {}", status, error_type(response->body))});
		}
		if (attempt >= settings_.max_retries)
		{
			return std::unexpected(
				ProviderError{"retry_exhausted", std::format("HTTP {} after {} retries", status, attempt)});
		}
		const auto delay = backoff(attempt, *response);
		Logger::handle().write(LogTypes::Information,
							   std::format("agent.provider.retry status={} attempt={} delay_ms={}", status, attempt + 1,
										   delay.count()));
		if (!wait_(delay, request.stop))
		{
			return cancelled();
		}
	}
}
} // namespace Agent
