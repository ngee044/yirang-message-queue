#include "MqTools.h"
#include <algorithm>

namespace Agent
{
namespace
{
auto limited(Json result) -> Json
{
	constexpr size_t limit = 16 * 1024;
	auto text = result.dump();
	if (text.size() <= limit)
	{
		return result;
	}
	bool error = result.at("is_error");
	Json& content = result.at("content");
	if (error)
	{
		text = content.at("message");
	}
	else
	{
		content = Json::object();
	}
	content["truncated"] = true;
	auto& preview = content[error ? "message" : "preview"];
	preview = "";
	auto overhead = result.dump().size();
	if (overhead >= limit)
	{
		return {{"is_error", true},
				{"content",
				 {{"code", "INVALID_RESPONSE"},
				  {"message", "Oversized error code"},
				  {"retryable", false},
				  {"truncated", true}}}};
	}
	const auto room = limit - overhead;
	auto length = std::min(text.size(), room);
	while (true)
	{
		while (length && length < text.size() && (static_cast<unsigned char>(text[length]) & 0xc0) == 0x80)
		{
			--length;
		}
		preview = text.substr(0, length);
		const auto size = result.dump().size();
		if (size <= limit)
		{
			return result;
		}
		// JSON escaping made the preview longer than the text; shrink by the same ratio.
		length = length * room / (size - overhead);
	}
}

auto failure(const std::string& code, const std::string& message, bool retryable = false) -> Json
{
	// A parse error quotes the rejected bytes, and every later dump() of the result would throw on invalid UTF-8.
	const auto text = Json(message).dump(-1, ' ', false, Json::error_handler_t::replace);
	return limited(tool_error(code, Json::parse(text).get<std::string>(), retryable));
}

constexpr int max_limit = 50;

struct Definition
{
	std::string name, command, description, key;
};

auto execute(IMqClient& client, const Definition& def, const Json& input) -> Json
{
	Json payload = Json::object();
	const auto& command = def.command;
	if (!def.key.empty())
	{
		bool mutate = command == "reprocess_dlq";
		const auto& key = def.key;
		if (!input.contains(key) || !input.at(key).is_string() || input.at(key) == "")
		{
			return failure("INVALID_INPUT", "missing string argument");
		}
		payload[mutate ? "messageKey" : "queue"] = input.at(key);
	}
	if (command == "list_dlq")
	{
		auto limit = input.value("limit", Json(max_limit));
		if (!limit.is_number_integer() || limit < 1 || limit > max_limit)
		{
			return failure("INVALID_INPUT", "expected limit 1..50");
		}
		payload["limit"] = limit;
	}
	if (!input.is_object() || input.size() > payload.size() ||
		(command == "list_dlq" && input.size() == 2 && !input.contains("limit")))
	{
		return failure("INVALID_INPUT", "unexpected arguments");
	}
	auto reply = client.call(command, payload);
	if (!reply.ok)
	{
		return failure(reply.error_code, reply.error_message, reply.timeout);
	}
	if (command == "status")
	{
		reply.data["registered"] = reply.data.contains("policy");
		if (!reply.data.contains("policy"))
		{
			reply.data["policy"] = nullptr;
		}
	}
	if (command == "metrics")
	{
		reply.data["scope"] = "daemon-wide, includes agent requests";
	}
	return limited({{"is_error", false}, {"content", reply.data}});
}
} // namespace

auto register_mq_tools(ToolRegistry& registry, IMqClient& client, bool allow_mutation)
	-> std::expected<void, std::string>
{

	for (const auto& def : std::vector<Definition>{
			 {"mq_health", "health", "Check daemon health", ""},
			 {"mq_queue_status", "status", "Inspect a queue and registration policy", "queue"},
			 {"mq_metrics", "metrics", "Daemon-wide metrics including agent requests", ""},
			 {"mq_list_dlq", "list_dlq", "List dead letters by original queue, not policy.dlq.queue", "queue"},
			 {"mq_reprocess_dlq", "reprocess_dlq", "Reprocess one dead letter", "message_key"}})
	{
		bool mutate = def.command == "reprocess_dlq";
		if (mutate && !allow_mutation)
		{
			continue;
		}
		Json schema = {{"type", "object"}, {"properties", Json::object()}, {"additionalProperties", false}};
		if (!def.key.empty())
		{
			const auto& key = def.key;
			schema["required"] = {key};
			schema["properties"][key] = {{"type", "string"}, {"minLength", 1}};
		}
		if (def.command == "list_dlq")
		{
			schema["properties"]["limit"] = {{"type", "integer"}, {"minimum", 1}, {"maximum", max_limit}};
		}
		auto result = registry.add({def.name, def.description, schema, mutate ? Effect::Mutate : Effect::Read,
									[&client, def](const Json& input) { return execute(client, def, input); }});
		if (!result)
		{
			return result;
		}
	}
	return {};
}
} // namespace Agent
