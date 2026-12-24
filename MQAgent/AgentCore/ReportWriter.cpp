#include "ReportWriter.h"
#include <chrono>
#include <format>
#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif
namespace Agent
{
auto JsonlFile::open(std::filesystem::path path) -> Result
{
	path_ = std::move(path);
	stream_.open(path_, std::ios::app);
	if (!stream_.is_open())
	{
		return std::unexpected(std::format("cannot open {}", path_.filename().string()));
	}
	return {};
}

auto JsonlFile::append(const Json& row) -> Result
{
	std::error_code ec;
	const auto size = std::filesystem::file_size(path_, ec);
	if (stream_ << row.dump() << std::endl)
	{
		return {};
	}
	// A failed write leaves part of the row in the file and the rest in the buffer; drop both before a retry.
	stream_.close();
	if (!ec)
	{
		std::filesystem::resize_file(path_, size, ec);
	}
	stream_.open(path_, std::ios::app);
	return std::unexpected(std::format("cannot write {}", path_.filename().string()));
}

auto ReportWriter::open(const std::string& directory) -> Result
{
	std::filesystem::path root(directory);
	std::error_code ec;
	std::filesystem::create_directories(root, ec);
	if (ec)
	{
		return std::unexpected("cannot create report directory");
	}
#ifdef _WIN32
	const auto pid = _getpid();
#else
	const auto pid = getpid();
#endif
	const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
	session_ = std::format("{:%Y%m%dT%H%M%SZ}-{}", now, pid);
	if (auto opened = events_.open(root / std::format("events-{}.jsonl", session_)); !opened)
	{
		return opened;
	}
	return reports_.open(root / std::format("report-{}.jsonl", session_));
}

auto ReportWriter::session(void) const -> const std::string&
{
	return session_;
}

auto ReportWriter::event(const Json& row) -> Result
{
	std::lock_guard lock(mutex_);
	return events_.append(row);
}

auto ReportWriter::report(Json row) -> Result
{
	std::lock_guard lock(mutex_);
	row["sessionId"] = session_;
	return reports_.append(row);
}
} // namespace Agent
