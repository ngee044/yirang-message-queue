#include "Transcript.h"
#include <chrono>
#include <filesystem>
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
	stream_.open(std::filesystem::path(directory) / std::format("transcript-{}.jsonl", session), std::ios::app);
	if (!stream_)
	{
		return std::unexpected("cannot open transcript");
	}
	return {};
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
	entry["ts"] = std::chrono::duration_cast<std::chrono::milliseconds>(
					  std::chrono::system_clock::now().time_since_epoch())
					  .count();
	stream_.clear();
	if (!(stream_ << entry.dump() << std::endl))
	{
		return std::unexpected("transcript write failed");
	}
	return {};
}
} // namespace Agent
