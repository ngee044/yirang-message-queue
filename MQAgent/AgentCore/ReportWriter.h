#pragma once
#include "MqClient.h"
#include <filesystem>
#include <fstream>

namespace Agent
{
using Result = std::expected<void, std::string>;

class JsonlFile
{
public:
	auto open(std::filesystem::path path) -> Result;
	auto append(const Json& row) -> Result;

private:
	std::filesystem::path path_;
	std::ofstream stream_;
};

class IReportSink
{
public:
	virtual ~IReportSink(void) = default;
	virtual auto event(const Json& row) -> Result = 0;
	virtual auto report(Json row) -> Result = 0;
};

class ReportWriter final : public IReportSink
{
public:
	auto open(const std::string& directory) -> Result;
	auto session(void) const -> const std::string&;
	auto event(const Json& row) -> Result override;
	auto report(Json row) -> Result override;

private:
	std::mutex mutex_;
	std::string session_;
	JsonlFile events_, reports_;
};
} // namespace Agent
