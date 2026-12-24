#include "MqTools.h"
#include <gtest/gtest.h>
using namespace Agent;

namespace
{
class FakeClient final : public IMqClient
{
public:
	Reply response{true, false, Json::object(), {}, {}};
	Json last;

	auto call(const std::string&, const Json& payload) -> Reply override
	{
		last = payload;
		return response;
	}

	auto counters(void) -> Counters override
	{
		return {};
	}
};

class FixedApprover final : public IApprover
{
public:
	bool answer = false;
	int asked = 0;

	auto approve(const std::string&, const Json&) -> bool override
	{
		++asked;
		return answer;
	}
};
} // namespace

TEST(AgentToolsTest, RegistrationAndEffects)
{
	FakeClient client;
	ToolRegistry registry;
	ASSERT_TRUE(register_mq_tools(registry, client, false));
	EXPECT_FALSE(register_mq_tools(registry, client, false));
	EXPECT_EQ(registry.find("mq_reprocess_dlq"), nullptr);
	ToolRegistry enabled;
	ASSERT_TRUE(register_mq_tools(enabled, client, true));
	auto tool = enabled.find("mq_reprocess_dlq");
	ASSERT_NE(tool, nullptr);
	EXPECT_EQ(tool->effect, Effect::Mutate);
	tool->execute({{"message_key", "key"}});
	EXPECT_EQ(client.last["messageKey"], "key");
	EXPECT_EQ(registry.find("mq_queue_status")->execute({{"queue", "q"}})["content"]["registered"], false);
}

TEST(AgentToolsTest, LimitsAndFailures)
{
	FakeClient client;
	ToolRegistry registry;
	ASSERT_TRUE(register_mq_tools(registry, client, false));
	auto tool = registry.find("mq_list_dlq");
	ASSERT_NE(tool, nullptr);
	EXPECT_TRUE(tool->execute({{"queue", "q"}, {"limit", 51}})["is_error"].get<bool>());
	std::string large;
	for (int i = 0; i < 10000; ++i)
	{
		large += "센서";
	}
	client.response.data["text"] = large;
	auto result = tool->execute({{"queue", "q"}});
	EXPECT_LE(result.dump().size(), 16384u);
	EXPECT_EQ(result["content"]["truncated"], true);
	EXPECT_GT(result["content"]["preview"].get<std::string>().size(), 12000u);
	client.response.data["text"] = std::string(20000, '"');
	result = tool->execute({{"queue", "q"}});
	EXPECT_LE(result.dump().size(), 16384u);
	EXPECT_GT(result["content"]["preview"].get<std::string>().size(), 4096u);
	client.response = {false, false, nullptr, "ERR_DLQ_NOT_FOUND", "backend failure"};
	result = tool->execute({{"queue", "q"}});
	EXPECT_EQ(result["content"]["message"], "backend failure");
	EXPECT_EQ(result["content"]["retryable"], false);
	client.response = {false, true, nullptr, "TIMEOUT", "timeout"};
	EXPECT_EQ(tool->execute({{"queue", "q"}})["content"]["retryable"], true);
}

// A parse error quotes the rejected bytes, so its message can hold part of a character.
// TC-AGT-19
TEST(AgentToolsTest, InvalidUtf8InErrorMessageIsReplaced)
{
	FakeClient client;
	ToolRegistry registry;
	ASSERT_TRUE(register_mq_tools(registry, client, false));
	client.response = {false, false, nullptr, "INVALID_RESPONSE", "response parse error: \xed"};
	Json result;
	ASSERT_NO_THROW(result = registry.find("mq_health")->execute(Json::object()));
	EXPECT_EQ(result["is_error"], true);
	EXPECT_EQ(result["content"]["code"], "INVALID_RESPONSE");
	EXPECT_EQ(result["content"]["message"], "response parse error: \ufffd");
	EXPECT_NO_THROW(result.dump());
}

// TC-AGT-06
TEST(AgentToolsTest, ApprovalPolicy)
{
	EXPECT_EQ(ToolRegistry::policy(Effect::Read, false), Policy::Bypass);
	EXPECT_EQ(ToolRegistry::policy(Effect::Read, true), Policy::Bypass);
	EXPECT_EQ(ToolRegistry::policy(Effect::Mutate, false), Policy::Ask);
	EXPECT_EQ(ToolRegistry::policy(Effect::Mutate, true), Policy::Deny);

	FakeClient client;
	ToolRegistry registry;
	ASSERT_TRUE(register_mq_tools(registry, client, true));
	FixedApprover fixed;
	const Json input = {{"message_key", "key"}};
	auto result = registry.invoke("mq_reprocess_dlq", input, fixed, true);
	EXPECT_EQ(fixed.asked, 0);
	EXPECT_EQ(result["is_error"], true);
	EXPECT_EQ(result["content"]["code"], "DENIED");
	EXPECT_TRUE(client.last.is_null());

	result = registry.invoke("mq_reprocess_dlq", input, fixed, false);
	EXPECT_EQ(fixed.asked, 1);
	EXPECT_EQ(result["is_error"], true);
	EXPECT_EQ(result["content"]["code"], "DENIED");
	fixed.answer = true;
	result = registry.invoke("mq_reprocess_dlq", input, fixed, false);
	EXPECT_EQ(result["is_error"], false);
	EXPECT_EQ(client.last["messageKey"], "key");

	result = registry.invoke("mq_health", Json::object(), fixed, true);
	EXPECT_EQ(result["is_error"], false);
	EXPECT_EQ(fixed.asked, 2);
	EXPECT_EQ(registry.invoke("missing", Json::object(), fixed, false)["content"]["code"], "UNKNOWN_TOOL");

	std::stop_source cancel;
	cancel.request_stop();
	client.last = nullptr;
	result = registry.invoke("mq_reprocess_dlq", input, fixed, false, cancel.get_token());
	EXPECT_EQ(fixed.asked, 3);
	EXPECT_EQ(result["content"]["code"], "CANCELLED");
	EXPECT_TRUE(client.last.is_null());
	// A cancelled prompt answers nothing; that is not a refusal by the operator.
	fixed.answer = false;
	result = registry.invoke("mq_reprocess_dlq", input, fixed, false, cancel.get_token());
	EXPECT_EQ(result["content"]["code"], "CANCELLED");

	std::string shown;
	std::optional<std::string> line;
	PromptApprover terminal(
		[&](const std::string& prompt)
		{
			shown = prompt;
			return line;
		});
	for (const auto& [answer, approved] : std::vector<std::pair<std::optional<std::string>, bool>>{
			 {"y", true}, {"Y", true}, {"yes", true}, {"n", false}, {"", false}, {"y ", false}, {std::nullopt, false}})
	{
		line = answer;
		EXPECT_EQ(terminal.approve("mq_reprocess_dlq", {{"message_key", "\u202e\x1b[2J"}}), approved);
	}
	EXPECT_EQ(shown, R"(Allow mq_reprocess_dlq {"message_key":"\u202e\u001b[2J"}? [y/N]: )");
	DenyApprover deny;
	EXPECT_FALSE(deny.approve("mq_reprocess_dlq", input));
}

TEST(AgentToolsTest, DefinitionsCarrySchemas)
{
	FakeClient client;
	ToolRegistry registry;
	ASSERT_TRUE(register_mq_tools(registry, client, false));
	auto definitions = registry.definitions();
	ASSERT_EQ(definitions.size(), 4u);
	for (const auto& definition : definitions)
	{
		EXPECT_TRUE(definition.contains("name"));
		EXPECT_TRUE(definition.contains("description"));
		EXPECT_EQ(definition["input_schema"]["type"], "object");
	}
	EXPECT_EQ(definitions[1]["name"], "mq_list_dlq");
	EXPECT_EQ(definitions[1]["input_schema"]["required"], Json::array({"queue"}));
}
