#pragma once
#include "MailboxClient.h"
#include <map>
#include <mutex>

namespace Agent
{
using Json = nlohmann::json;

struct Reply
{
	bool ok = false;
	bool timeout = false;
	Json data;
	std::string error_code;
	std::string error_message;
};

struct Counts
{
	int64_t sent = 0, errors = 0, timeouts = 0;
};

using Counters = std::map<std::string, Counts>;

class IMqClient
{
public:
	virtual ~IMqClient(void) = default;
	virtual auto call(const std::string& command, const Json& payload) -> Reply = 0;
	virtual auto counters(void) -> Counters = 0;
};

class MailboxMqClient final : public IMqClient
{
public:
	MailboxMqClient(MailboxIPC::ClientConfig config, std::string id);
	auto call(const std::string& command, const Json& payload) -> Reply override;
	auto counters(void) -> Counters override;

private:
	MailboxIPC::ClientConfig config_;
	std::string id_;
	std::mutex mutex_;
	Counters counts_;
};
} // namespace Agent
