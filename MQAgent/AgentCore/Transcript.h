#pragma once
#include "ReportWriter.h"
#include <cstdint>
#include <fstream>
#include <mutex>

namespace Agent
{
class Transcript
{
public:
	auto open(const std::string& directory, const std::string& session) -> Result;
	auto begin_request(void) -> std::string;
	auto append(const std::string& request_id, Json entry) -> Result;

private:
	std::mutex mutex_;
	std::ofstream stream_;
	std::string session_;
	int64_t next_entry_ = 0;
	int64_t next_request_ = 0;
};
} // namespace Agent
