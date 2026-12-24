#pragma once

#include <filesystem>
#include <format>
#include <random>
#include <string>

// RAII TempDir: creates a unique temporary directory, removes on destruction
class TempDir
{
public:
	TempDir(const std::string& prefix = "yirangmq_test_")
	{
		std::random_device rd;
		std::mt19937 gen(rd());
		std::uniform_int_distribution<uint64_t> dist(0, UINT64_MAX);

		path_ = std::filesystem::temp_directory_path()
			/ std::format("{}{}_{}", prefix, std::to_string(dist(gen)), std::to_string(dist(gen)));

		std::filesystem::create_directories(path_);
	}

	~TempDir()
	{
		std::error_code ec;
		std::filesystem::remove_all(path_, ec);
	}

	TempDir(const TempDir&) = delete;
	TempDir& operator=(const TempDir&) = delete;

	auto path() const -> std::string { return path_.string(); }
	auto path_obj() const -> std::filesystem::path { return path_; }

private:
	std::filesystem::path path_;
};
