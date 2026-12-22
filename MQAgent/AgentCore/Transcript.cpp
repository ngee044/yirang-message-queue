#include "Transcript.h"
#include <format>

namespace Agent
{
auto Transcript::open(const std::string& directory, const std::string& session) -> Result
{
	std::error_code ec;
	std::filesystem::create_directories(directory, ec);
	if (ec)
	{
		return std::unexpected("cannot create transcript directory");
	}
	std::lock_guard lock(mutex_);
	session_ = session;
	return file_.open(std::filesystem::path(directory) / std::format("transcript-{}.jsonl", session));
}

auto Transcript::begin_request(void) -> std::string
{
	std::lock_guard lock(mutex_);
	return std::format("{}-r{}", session_, ++next_request_);
}

auto Transcript::append(const std::string& request_id, Json entry) -> Result
{
	std::lock_guard lock(mutex_);
	entry["entry_id"] = ++next_entry_;
	entry["request_id"] = request_id;
	entry["ts"] = MailboxIPC::current_time_ms();
	return file_.append(entry);
}
} // namespace Agent
