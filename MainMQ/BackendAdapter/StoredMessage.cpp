#include "StoredMessage.h"

#include <filesystem>
#include <format>
#include <fstream>
#include <iterator>

auto is_message_file_missing(const std::string& path) -> bool
{
	std::error_code ec;
	return std::filesystem::symlink_status(path, ec).type() == std::filesystem::file_type::not_found
		&& std::filesystem::is_directory(std::filesystem::path(path).parent_path(), ec);
}

auto read_message_file(const std::string& path) -> std::tuple<std::optional<std::string>, std::optional<ReadError>>
{
	using std::filesystem::file_type;

	std::error_code ec;
	const auto type = std::filesystem::status(path, ec).type();
	if (type == file_type::none || type == file_type::unknown)
	{
		return { std::nullopt, ReadError{ std::format("cannot check message file: {}", ec.message()) } };
	}

	// A broken link is reported as not found as well, but it does exist.
	if (type == file_type::not_found && std::filesystem::symlink_status(path, ec).type() != file_type::symlink)
	{
		return { std::nullopt, ReadError{ "message file missing", is_message_file_missing(path) } };
	}

	if (type != file_type::regular)
	{
		return { std::nullopt, ReadError{ "message file is not a regular file", true } };
	}

	std::ifstream file(path);
	if (!file.is_open())
	{
		return { std::nullopt, ReadError{ "cannot open message file" } };
	}

	try
	{
		return { std::string(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()), std::nullopt };
	}
	catch (const std::ios_base::failure& e)
	{
		// libstdc++ throws when a read fails, for example with EIO.
		return { std::nullopt, ReadError{ std::format("cannot read message file: {}", e.what()), true } };
	}
}
