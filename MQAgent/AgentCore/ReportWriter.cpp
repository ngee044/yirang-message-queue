#include "ReportWriter.h"
#include <filesystem>
#include <format>
#include <ctime>
#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif
namespace Agent
{
auto ReportWriter::open(const std::string& directory) -> Result
{
	std::filesystem::path root(directory);
	std::error_code ec;
	std::filesystem::create_directories(root, ec);
	if (ec)
	{
		return std::unexpected("cannot create report directory");
	}
	auto now = std::time(nullptr);
	std::tm utc{};
#ifdef _WIN32
	gmtime_s(&utc, &now);
	auto pid = _getpid();
#else
	gmtime_r(&now, &utc);
	auto pid = getpid();
#endif
	char stamp[32];
	std::strftime(stamp, sizeof(stamp), "%Y%m%dT%H%M%SZ", &utc);
	session_ = std::format("{}-{}", stamp, pid);
	events_.open(root / std::format("events-{}.jsonl", session_), std::ios::app);
	reports_.open(root / std::format("report-{}.jsonl", session_), std::ios::app);
	if (!events_ || !reports_)
	{
		return std::unexpected("cannot open reports");
	}
	return {};
}

auto ReportWriter::session(void) const -> const std::string&
{
	return session_;
}

auto ReportWriter::write(std::ofstream& stream, const Json& row) -> Result
{
	std::lock_guard lock(mutex_);
	stream.clear();
	if (!(stream << row.dump() << std::endl))
	{
		return std::unexpected("report write failed");
	}
	return {};
}

auto ReportWriter::event(const Json& row) -> Result
{
	return write(events_, row);
}

auto ReportWriter::report(Json row) -> Result
{
	row["sessionId"] = session_;
	return write(reports_, row);
}
} // namespace Agent
