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
	client.response = {false, false, nullptr, "ERR_DLQ_NOT_FOUND", "backend failure"};
	result = tool->execute({{"queue", "q"}});
	EXPECT_EQ(result["content"]["message"], "backend failure");
	EXPECT_EQ(result["content"]["retryable"], false);
	client.response = {false, true, nullptr, "TIMEOUT", "timeout"};
	EXPECT_EQ(tool->execute({{"queue", "q"}})["content"]["retryable"], true);
}
