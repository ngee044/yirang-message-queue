#include "AgentLoop.h"
#include "AnthropicProvider.h"
#include "Logger.h"
#include "MqTools.h"
#include "TempDir.h"
#include <gtest/gtest.h>
#include <cstdlib>
#include <deque>
#include <fstream>
#include <mutex>
#include <sstream>

using namespace Agent;
using namespace Utilities;

namespace
{
class FakeTransport final : public IHttpTransport
{
public:
	struct Call
	{
		std::string url;
		HttpHeaders headers;
		std::string body;
	};

	std::deque<std::expected<HttpResponse, std::string>> responses;
	std::vector<Call> calls;
	std::function<void(void)> on_post;

	auto post(const std::string& url, const HttpHeaders& headers, const std::string& body, std::stop_token)
		-> std::expected<HttpResponse, std::string> override
	{
		calls.push_back({url, headers, body});
		if (on_post)
		{
			on_post();
		}
		if (responses.empty())
		{
			return std::unexpected("connection refused");
		}
		auto next = responses.front();
		responses.pop_front();
		return next;
	}
};

class FakeClient final : public IMqClient
{
public:
	Json data = {{"status", "ok"}};

	auto call(const std::string&, const Json&) -> Reply override
	{
		return {true, false, data, {}, {}};
	}

	auto counters(void) -> Counters override
	{
		return {};
	}
};

auto text(const std::string& value) -> Json
{
	return {{"type", "text"}, {"text", value}};
}

auto message(Json content, const std::string& stop_reason, Json stop_details = nullptr) -> Json
{
	return {{"id", "msg"},
			{"type", "message"},
			{"role", "assistant"},
			{"model", "claude-opus-5-5"},
			{"content", std::move(content)},
			{"stop_reason", stop_reason},
			{"stop_details", std::move(stop_details)}};
}

auto ok(const Json& body) -> HttpResponse
{
	return {200, {}, body.dump()};
}

auto status(long code, std::map<std::string, std::string> headers = {}) -> HttpResponse
{
	return {code, std::move(headers), R"({"type":"error","error":{"type":"overloaded_error","message":"busy"}})"};
}

auto header(const HttpHeaders& headers, const std::string& name) -> std::optional<std::string>
{
	for (const auto& [key, value] : headers)
	{
		if (key == name)
		{
			return value;
		}
	}
	return std::nullopt;
}

struct Waits
{
	std::vector<std::chrono::milliseconds> delays;
	bool proceed = true;

	auto function(void) -> RetryWait
	{
		return [this](std::chrono::milliseconds delay, std::stop_token)
		{
			delays.push_back(delay);
			return proceed;
		};
	}
};

auto request(void) -> LlmRequest
{
	LlmRequest request;
	request.system = "system prompt";
	request.messages = Json::array({{{"role", "user"}, {"content", Json::array({text("hi")})}}});
	request.tools = Json::array({{{"name", "mq_health"},
								  {"description", "Check daemon health"},
								  {"input_schema", {{"type", "object"}, {"properties", Json::object()}}}}});
	return request;
}
} // namespace

// TC-AGT-12: headers and body serialization
TEST(AgentProviderTest, SerializesHeadersAndBody)
{
	FakeTransport transport;
	Waits waits;
	transport.responses.push_back(ok(message({text("hello")}, "end_turn")));
	AnthropicProvider provider(transport, {}, {"x-api-key", "sk-test-sentinel"}, waits.function());
	auto response = provider.complete(request());
	ASSERT_TRUE(response);
	EXPECT_EQ(response->stop_reason, "end_turn");
	EXPECT_EQ(response->model, "claude-opus-5-5");
	ASSERT_EQ(transport.calls.size(), 1u);
	const auto& call = transport.calls[0];
	EXPECT_EQ(call.url, "https://api.anthropic.com/v1/messages");
	EXPECT_EQ(header(call.headers, "content-type"), "application/json");
	EXPECT_EQ(header(call.headers, "anthropic-version"), "2026-10-21");
	EXPECT_EQ(header(call.headers, "x-api-key"), "sk-test-sentinel");
	EXPECT_EQ(header(call.headers, "anthropic-beta"), "server-side-fallback-2026-07-01");
	EXPECT_FALSE(header(call.headers, "authorization"));
	auto body = Json::parse(call.body);
	EXPECT_EQ(body["model"], "claude-opus-5-5");
	EXPECT_EQ(body["max_tokens"], 16000);
	EXPECT_EQ(body["system"], "system prompt");
	EXPECT_EQ(body["messages"], request().messages);
	EXPECT_EQ(body["tools"], request().tools);
	EXPECT_EQ(body["tool_choice"], Json({{"type", "auto"}}));
	EXPECT_EQ(body["output_config"], Json({{"effort", "medium"}}));
	EXPECT_EQ(body["fallbacks"], "default");
	for (const auto* forbidden : {"thinking", "temperature", "top_p", "top_k"})
	{
		EXPECT_FALSE(body.contains(forbidden)) << forbidden;
	}

	AnthropicSettings settings;
	settings.fallbacks = false;
	transport.responses.push_back(ok(message({text("hello")}, "end_turn")));
	AnthropicProvider bearer(transport, settings, {"authorization", "Bearer token-sentinel"}, waits.function());
	auto plain = request();
	plain.tools = Json::array();
	ASSERT_TRUE(bearer.complete(plain));
	const auto& second = transport.calls[1];
	EXPECT_EQ(header(second.headers, "authorization"), "Bearer token-sentinel");
	EXPECT_FALSE(header(second.headers, "x-api-key"));
	EXPECT_FALSE(header(second.headers, "anthropic-beta"));
	body = Json::parse(second.body);
	EXPECT_FALSE(body.contains("fallbacks"));
	EXPECT_FALSE(body.contains("tools"));
	EXPECT_FALSE(body.contains("tool_choice"));
	EXPECT_TRUE(waits.delays.empty());
}

#ifndef _WIN32
TEST(AgentProviderTest, ResolvesCredentialsFromEnvironment)
{
	const char* name = "YIRANG_AGENT_TEST_API_KEY";
	ASSERT_EQ(setenv(name, "sk-env-sentinel", 1), 0);
	auto key = resolve_credentials(name);
	ASSERT_TRUE(key);
	EXPECT_EQ(key->header, "x-api-key");
	EXPECT_EQ(key->value, "sk-env-sentinel");
	unsetenv(name);
	ASSERT_EQ(setenv("ANTHROPIC_AUTH_TOKEN", "token-env-sentinel", 1), 0);
	auto token = resolve_credentials(name);
	ASSERT_TRUE(token);
	EXPECT_EQ(token->header, "authorization");
	EXPECT_EQ(token->value, "Bearer token-env-sentinel");
	unsetenv("ANTHROPIC_AUTH_TOKEN");
	EXPECT_FALSE(resolve_credentials(name));
}
#endif

// TC-AGT-12: retry decisions (429/529/5xx only, retry-after first, at most 3 retries)
TEST(AgentProviderTest, RetriesOnlyTransientStatus)
{
	FakeTransport transport;
	Waits waits;
	AnthropicProvider provider(transport, {}, {"x-api-key", "sk-test-sentinel"}, waits.function());

	transport.responses = {status(429, {{"retry-after", "2"}}), ok(message({text("ok")}, "end_turn"))};
	ASSERT_TRUE(provider.complete(request()));
	EXPECT_EQ(transport.calls.size(), 2u);
	EXPECT_EQ(waits.delays, (std::vector<std::chrono::milliseconds>{std::chrono::milliseconds(2000)}));

	transport.calls.clear();
	waits.delays.clear();
	transport.responses = {status(529), status(500), status(503), status(502)};
	auto exhausted = provider.complete(request());
	ASSERT_FALSE(exhausted);
	EXPECT_EQ(exhausted.error().code, "retry_exhausted");
	EXPECT_EQ(transport.calls.size(), 4u);
	ASSERT_EQ(waits.delays.size(), 3u);
	for (std::size_t i = 0; i < waits.delays.size(); ++i)
	{
		const auto base = 1000LL << i;
		EXPECT_GE(waits.delays[i].count(), base);
		EXPECT_LE(waits.delays[i].count(), base + base / 2);
	}

	for (long code : {401L, 403L})
	{
		transport.calls.clear();
		waits.delays.clear();
		transport.responses = {status(code)};
		auto denied = provider.complete(request());
		ASSERT_FALSE(denied);
		EXPECT_EQ(denied.error().code, "auth");
		EXPECT_EQ(transport.calls.size(), 1u);
		EXPECT_TRUE(waits.delays.empty());
	}

	transport.calls.clear();
	transport.responses = {
		HttpResponse{400, {}, R"({"type":"error","error":{"type":"invalid_request_error","message":"bad"}})"}};
	auto rejected = provider.complete(request());
	ASSERT_FALSE(rejected);
	EXPECT_EQ(rejected.error().code, "request_rejected");
	EXPECT_EQ(rejected.error().message, "HTTP 400 invalid_request_error");
	EXPECT_EQ(transport.calls.size(), 1u);

	waits.delays.clear();
	transport.responses = {status(429, {{"retry-after", "inf"}}), status(429, {{"retry-after", "60"}}),
						   ok(message({text("ok")}, "end_turn"))};
	ASSERT_TRUE(provider.complete(request()));
	ASSERT_EQ(waits.delays.size(), 2u);
	EXPECT_GE(waits.delays[0].count(), 1000);
	EXPECT_LE(waits.delays[0].count(), 1500);
	EXPECT_EQ(waits.delays[1], std::chrono::milliseconds(60000));

	// Retrying before the server allows it is pointless, and waiting longer would block the consumer.
	transport.calls.clear();
	waits.delays.clear();
	transport.responses = {status(429, {{"retry-after", "61"}})};
	auto too_long = provider.complete(request());
	ASSERT_FALSE(too_long);
	EXPECT_EQ(too_long.error().code, "retry_exhausted");
	EXPECT_EQ(transport.calls.size(), 1u);
	EXPECT_TRUE(waits.delays.empty());

	transport.responses = {status(429, {{"retry-after", "30"}})};
	waits.proceed = false;
	auto cancelled = provider.complete(request());
	ASSERT_FALSE(cancelled);
	EXPECT_EQ(cancelled.error().code, "cancelled");
	EXPECT_EQ(waits.delays, (std::vector<std::chrono::milliseconds>{std::chrono::milliseconds(30000)}));
}

// TC-AGT-10: cancel during a request, before a request and during the default retry wait
TEST(AgentProviderTest, CancelEndsRequestAndRetryWait)
{
	for (const bool replied : {false, true})
	{
		FakeTransport transport;
		std::stop_source stop;
		transport.on_post = [&stop] { stop.request_stop(); };
		if (replied)
		{
			transport.responses = {status(429, {{"retry-after", "30"}})};
		}
		AnthropicProvider provider(transport, {}, {"x-api-key", "sk-test-sentinel"});
		auto cancelled = request();
		cancelled.stop = stop.get_token();
		const auto begin = std::chrono::steady_clock::now();
		for (int attempt = 0; attempt < 2; ++attempt)
		{
			auto result = provider.complete(cancelled);
			ASSERT_FALSE(result);
			EXPECT_EQ(result.error().code, "cancelled");
		}
		EXPECT_EQ(transport.calls.size(), 1u);
		EXPECT_LT(std::chrono::steady_clock::now() - begin, std::chrono::seconds(5));
	}
}

// TC-AGT-12: stop_reason handling and verbatim replay of unknown content blocks
TEST(AgentProviderTest, StopReasonsAndRawBlockReplay)
{
	TempDir temp;
	FakeClient client;
	ToolRegistry tools;
	ASSERT_TRUE(register_mq_tools(tools, client, false));
	Transcript transcript;
	ASSERT_TRUE(transcript.open(temp.path(), "provider"));
	DenyApprover approver;
	FakeTransport transport;
	Waits waits;
	AnthropicProvider provider(transport, {}, {"x-api-key", "sk-test-sentinel"}, waits.function());
	AgentLoop loop(provider, tools, approver, transcript, {"system", 8, true});

	const Json first = Json::array({{{"type", "thinking"}, {"thinking", ""}, {"signature", "c2ln"}},
									{{"type", "fallback"}, {"detail", {{"opaque", true}}}},
									{{"type", "tool_use"}, {"id", "toolu_1"}, {"name", "mq_health"}, {"input", Json::object()}}});
	const Json details = {{"category", "cyber"}};
	transport.responses = {ok(message(first, "tool_use")), ok(message({text("declined")}, "refusal", details))};
	auto refusal = loop.run(Json::array({text("diagnose")}), "ask", {});
	ASSERT_TRUE(refusal);
	EXPECT_EQ(refusal->status, "refusal");
	EXPECT_EQ(refusal->stop_reason, "refusal");
	ASSERT_EQ(transport.calls.size(), 2u);
	auto replay = Json::parse(transport.calls[1].body)["messages"];
	ASSERT_EQ(replay.size(), 3u);
	EXPECT_EQ(replay[1]["content"].dump(), first.dump());
	EXPECT_EQ(replay[2]["content"][0]["tool_use_id"], "toolu_1");
	bool recorded = false;
	std::ifstream input(temp.path_obj() / "transcript-provider.jsonl");
	for (std::string line; std::getline(input, line);)
	{
		auto entry = Json::parse(line);
		recorded = recorded || entry.value("stop_details", Json()) == details;
	}
	EXPECT_TRUE(recorded);

	transport.responses = {ok(message({text("cut")}, "max_tokens"))};
	auto truncated = loop.run(Json::array({text("long")}), "ask", {});
	ASSERT_TRUE(truncated);
	EXPECT_EQ(truncated->status, "max_tokens");
	EXPECT_FALSE(truncated->succeeded());

	transport.responses = {ok(message({text("later")}, "pause_turn"))};
	auto paused = loop.run(Json::array({text("pause")}), "ask", {});
	ASSERT_TRUE(paused);
	EXPECT_EQ(paused->status, "unexpected_stop_reason");

	transport.responses = {HttpResponse{200, {}, "not json"}};
	auto invalid = loop.run(Json::array({text("bad")}), "ask", {});
	ASSERT_TRUE(invalid);
	EXPECT_EQ(invalid->status, "invalid_response");
}

// TC-AGT-13
TEST(AgentProviderTest, SecretsAndBodiesStayOutOfLogs)
{
	const std::string key = "sk-ant-SENTINEL-KEY-0001";
	const std::string token = "SENTINEL-TOKEN-0002";
	const std::string body_marker = "BODY-SENTINEL-0003";
	const std::string tool_marker = "TOOL-SENTINEL-0004";
	const std::string name_marker = "NAME-SENTINEL-0005";
	std::mutex mutex;
	std::string logs;
	auto& log = Logger::handle();
	log.console_mode(LogTypes::None);
	log.file_mode(LogTypes::None);
	log.database_mode(true);
	log.set_notification_for_database(
		[&](const std::string&, const std::vector<std::string>& messages) -> bool
		{
			std::lock_guard lock(mutex);
			for (const auto& message : messages)
			{
				logs += message + "\n";
			}
			return true;
		});
	log.start("secrets");

	TempDir temp;
	FakeClient client;
	client.data = {{"note", tool_marker}};
	ToolRegistry tools;
	ASSERT_TRUE(register_mq_tools(tools, client, false));
	Transcript transcript;
	ASSERT_TRUE(transcript.open(temp.path(), "secrets"));
	DenyApprover approver;
	FakeTransport transport;
	Waits waits;
	std::vector<std::string> errors;

	AnthropicProvider keyed(transport, {}, {"x-api-key", key}, waits.function());
	AgentLoop loop(keyed, tools, approver, transcript, {"system", 8, true});
	transport.responses = {status(429, {{"retry-after", "0"}}),
						   ok(message({{{"type", "tool_use"}, {"id", "t1"}, {"name", "mq_health"}, {"input", Json::object()}},
									   {{"type", "tool_use"},
										{"id", "t2"},
										{"name", name_marker + "\nforged line"},
										{"input", Json::object()}}},
									  "tool_use")),
						   ok(message({text("answer " + body_marker)}, "end_turn"))};
	auto completed = loop.run(Json::array({text("question " + body_marker)}), "ask", {});
	ASSERT_TRUE(completed);
	EXPECT_EQ(completed->status, "completed");

	AnthropicProvider bearer(transport, {}, {"authorization", "Bearer " + token}, waits.function());
	AgentLoop denied_loop(bearer, tools, approver, transcript, {"system", 8, true});
	transport.responses = {status(401)};
	auto denied = denied_loop.run(Json::array({text(body_marker)}), "ask", {});
	ASSERT_TRUE(denied);
	EXPECT_EQ(denied->status, "auth");
	errors.push_back(denied->detail);
	transport.responses.clear();
	auto refused = keyed.complete(request());
	ASSERT_FALSE(refused);
	errors.push_back(refused.error().message);
	transport.responses = {status(500), status(500), status(500), status(500)};
	auto exhausted = bearer.complete(request());
	ASSERT_FALSE(exhausted);
	errors.push_back(exhausted.error().message);

	log.stop();
	log.set_notification_for_database(nullptr);
	log.database_mode(false);

	EXPECT_NE(logs.find("agent.request.end"), std::string::npos);
	EXPECT_NE(logs.find("agent.provider.retry"), std::string::npos);
	EXPECT_NE(logs.find("tool=<unregistered>"), std::string::npos);
	for (const auto& secret : {key, token, body_marker, tool_marker, name_marker})
	{
		EXPECT_EQ(logs.find(secret), std::string::npos) << "log leaked a sentinel";
	}
	for (const auto& error : errors)
	{
		EXPECT_EQ(error.find(key), std::string::npos);
		EXPECT_EQ(error.find(token), std::string::npos);
	}
	std::ifstream input(temp.path_obj() / "transcript-secrets.jsonl");
	std::stringstream all;
	all << input.rdbuf();
	const auto text_all = all.str();
	EXPECT_EQ(text_all.find(key), std::string::npos);
	EXPECT_EQ(text_all.find(token), std::string::npos);
	EXPECT_NE(text_all.find(body_marker), std::string::npos);
	std::istringstream lines(text_all);
	for (std::string line; std::getline(lines, line);)
	{
		auto entry = Json::parse(line);
		entry.erase("content");
		EXPECT_EQ(entry.dump().find(body_marker), std::string::npos);
		EXPECT_EQ(entry.dump().find(tool_marker), std::string::npos);
	}
}
