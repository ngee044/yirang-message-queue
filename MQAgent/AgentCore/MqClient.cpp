#include "MqClient.h"

namespace Agent
{
MailboxMqClient::MailboxMqClient(MailboxIPC::ClientConfig config, std::string id)
	: config_(std::move(config)), id_(std::move(id))
{
}

auto MailboxMqClient::counters(void) -> Counters
{
	std::lock_guard lock(mutex_);
	return counts_;
}

auto MailboxMqClient::call(const std::string& command, const Json& payload) -> Reply
{
	std::lock_guard lock(mutex_);
	auto& count = counts_[command];
	auto response = MailboxIPC::send_request(config_, id_, command, payload, config_.timeout_ms);
	// MailboxClient exposes its failures only as strings.
	const bool unsent = !response && response.error().starts_with("failed to write request");
	// The daemon never counts a request that was not written, so the rules must not subtract it either.
	count.sent += !unsent;
	if (!response)
	{
		const bool timeout = response.error() == "timeout waiting for response";
		count.timeouts += timeout;
		return {false, timeout, nullptr, timeout ? "TIMEOUT" : unsent ? "TRANSPORT" : "INVALID_RESPONSE",
				response.error()};
	}
	if (response->is_object() && response->value("ok", false))
	{
		return {true, false, response->at("data"), {}, {}};
	}
	++count.errors;
	const auto& error = response->at("error");
	return {false, false, nullptr, error.at("code"), error.at("message")};
}
} // namespace Agent
