#pragma once
#include "MqClient.h"
#include <fstream>

namespace Agent
{
using Result = std::expected<void, std::string>;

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
	auto write(std::ofstream& stream, const Json& row) -> Result;
	std::mutex mutex_;
	std::string session_;
	std::ofstream events_, reports_;
};
} // namespace Agent
