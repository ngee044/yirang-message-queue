#include "ArgumentParser.h"

#include <cerrno>
#include <cstdlib>
#include <format>
#include <regex>
#include <algorithm>
#include <filesystem>

#ifdef _WIN32
#include <windows.h>
#elif defined(__APPLE__)
#include <mach-o/dyld.h>
#elif defined(__linux__)
#include <unistd.h>
#include <limits.h>
#endif

#include "Converter.h"

namespace
{
	auto get_executable_path() -> std::filesystem::path
	{
#ifdef _WIN32
		wchar_t buffer[MAX_PATH];
		DWORD length = GetModuleFileNameW(nullptr, buffer, MAX_PATH);
		if (length == 0 || length == MAX_PATH)
		{
			return {};
		}
		return std::filesystem::path(buffer);
#elif defined(__APPLE__)
		char buffer[PATH_MAX];
		uint32_t size = sizeof(buffer);
		if (_NSGetExecutablePath(buffer, &size) != 0)
		{
			return {};
		}
		return std::filesystem::canonical(buffer);
#elif defined(__linux__)
		char buffer[PATH_MAX];
		ssize_t length = readlink("/proc/self/exe", buffer, sizeof(buffer) - 1);
		if (length == -1)
		{
			return {};
		}
		buffer[length] = '\0';
		return std::filesystem::path(buffer);
#else
		return {};
#endif
	}

	// Accepts leading spaces and "+" as atoi() does: "wc -l" of macOS writes spaces before the number.
	auto is_integer_between(const std::string& value, int64_t minimum, int64_t maximum) -> bool
	{
		char* end = nullptr;
		errno = 0;
		const int64_t number = std::strtoll(value.c_str(), &end, 10);

		return end != value.c_str() && *end == '\0' && errno != ERANGE && number >= minimum && number <= maximum;
	}
}

namespace Utilities
{
	ArgumentParser::ArgumentParser(int32_t argc, char* argv[]) { arguments_ = parse(argc, argv); }

	ArgumentParser::ArgumentParser(int32_t argc, wchar_t* argv[]) { arguments_ = parse(argc, argv); }

	auto ArgumentParser::program_folder(void) const -> std::string { return program_folder_; }

	auto ArgumentParser::program_name(void) const -> std::string { return program_name_; }

	auto ArgumentParser::given_arguments(void) const -> const std::vector<std::string>& { return given_arguments_; }

	auto ArgumentParser::to_string(const std::string& key) const -> std::optional<std::string>
	{
		auto target = arguments_.find(key);
		if (target == arguments_.end())
		{
			return std::nullopt;
		}

		return target->second;
	}

	auto ArgumentParser::to_array(const std::string& key) const -> std::optional<std::vector<std::string>>
	{
		auto target = arguments_.find(key);
		if (target == arguments_.end())
		{
			return std::nullopt;
		}

		std::vector<std::string> result;
		std::regex reg(R"(\s*([^,]+)\s*)");
		std::smatch match;

		for (auto it = std::sregex_iterator(target->second.begin(), target->second.end(), reg); it != std::sregex_iterator(); ++it)
		{
			match = *it;
			result.push_back(match[1].str());
		}

		return result;
	}

	auto ArgumentParser::to_bool(const std::string& key) const -> std::optional<bool>
	{
		auto target = to_string(key);
		if (target == std::nullopt)
		{
			return std::nullopt;
		}

		auto temp = *target;
		transform(temp.begin(), temp.end(), temp.begin(), ::tolower);

		return temp.compare("true") == 0;
	}

	auto ArgumentParser::to_short(const std::string& key) const -> std::optional<int16_t>
	{
		auto target = to_string(key);
		if (target == std::nullopt)
		{
			return std::nullopt;
		}

		return (int16_t)atoi((*target).c_str());
	}

	auto ArgumentParser::to_ushort(const std::string& key) const -> std::optional<uint16_t>
	{
		auto target = to_string(key);
		if (target == std::nullopt)
		{
			return std::nullopt;
		}

		return (uint16_t)atoi((*target).c_str());
	}

	auto ArgumentParser::to_int(const std::string& key) const -> std::optional<int32_t>
	{
		auto target = to_string(key);
		if (target == std::nullopt)
		{
			return std::nullopt;
		}

		return (int32_t)atoi((*target).c_str());
	}

	auto ArgumentParser::to_uint(const std::string& key) const -> std::optional<uint32_t>
	{
		auto target = to_string(key);
		if (target == std::nullopt)
		{
			return std::nullopt;
		}

		return (uint32_t)atoi((*target).c_str());
	}

	auto ArgumentParser::to_long(const std::string& key) const -> std::optional<int64_t>
	{
		auto target = to_string(key);
		if (target == std::nullopt)
		{
			return std::nullopt;
		}

#ifdef _WIN32
		return (int64_t)atoll((*target).c_str());
#else
		return (int64_t)atol((*target).c_str());
#endif
	}

	auto ArgumentParser::to_ulong(const std::string& key) const -> std::optional<uint64_t>
	{
		auto target = to_string(key);
		if (target == std::nullopt)
		{
			return std::nullopt;
		}

#ifdef _WIN32
		return (uint64_t)atoll((*target).c_str());
#else
		return (uint64_t)atol((*target).c_str());
#endif
	}

	auto ArgumentParser::validate(const std::vector<std::string>& arguments, const std::set<std::string>& texts,
								  const std::map<std::string, std::pair<int64_t, int64_t>>& numbers, const std::set<std::string>& flags)
		-> std::expected<void, std::string>
	{
		static const std::set<std::string> flag_values = { "true", "false", "1", "0", "yes", "no" };

		for (size_t index = 0; index < arguments.size(); ++index)
		{
			const auto& name = arguments[index];
			if (!name.starts_with("--"))
			{
				return std::unexpected(std::format("Unexpected argument: \"{}\"", name));
			}

			const auto range = numbers.find(name);
			const bool is_number = range != numbers.end();
			const bool is_flag = flags.contains(name);
			if (!is_number && !is_flag && !texts.contains(name))
			{
				return std::unexpected(std::format("Unknown option: {}", name));
			}

			// parse() takes the next argument as the value under the same condition.
			if (index + 1 >= arguments.size() || arguments[index + 1].starts_with("--"))
			{
				if (is_flag)
				{
					continue;
				}

				return std::unexpected(std::format("{} requires a value that does not start with \"--\"", name));
			}

			const auto& value = arguments[++index];
			if (is_flag && !flag_values.contains(value))
			{
				return std::unexpected(std::format("{} must be true, false, 1, 0, yes or no: \"{}\"", name, value));
			}

			if (is_number && !is_integer_between(value, range->second.first, range->second.second))
			{
				return std::unexpected(std::format("{} must be an integer from {} to {}: \"{}\"", name, range->second.first, range->second.second, value));
			}
		}

		return {};
	}

	auto ArgumentParser::parse(int32_t argc, char* argv[]) -> std::map<std::string, std::string>
	{
		auto executable_path = get_executable_path();
		program_name_ = executable_path.string();
		program_folder_ = std::format("{}/", executable_path.parent_path().string());

		std::vector<std::string> arguments;
		for (int32_t index = 1; index < argc; ++index)
		{
			arguments.push_back(argv[index]);
		}

		return parse(arguments);
	}

	auto ArgumentParser::parse(int32_t argc, wchar_t* argv[]) -> std::map<std::string, std::string>
	{
		auto executable_path = get_executable_path();
		program_name_ = executable_path.string();
		program_folder_ = std::format("{}/", executable_path.parent_path().string());

		std::vector<std::string> arguments;
		for (int32_t index = 1; index < argc; ++index)
		{
			arguments.push_back(Converter::to_string(argv[index]));
		}

		return parse(arguments);
	}

	auto ArgumentParser::parse(const std::vector<std::string>& arguments) -> std::map<std::string, std::string>
	{
		given_arguments_ = arguments;

		std::map<std::string, std::string> result;

		size_t argc = arguments.size();
		std::string argument_id;
		for (size_t index = 0; index < argc; ++index)
		{
			argument_id = arguments[index];
			size_t offset = argument_id.find("--", 0);
			if (offset != 0)
			{
				continue;
			}

			if (argument_id.compare("--help") == 0)
			{
				result.insert({ argument_id, "display help" });
				continue;
			}

			if (argument_id.compare("--version") == 0)
			{
				result.insert({ argument_id, "display version" });
				continue;
			}

			// 값이 없거나 다음 토큰이 또 다른 --옵션이면 불리언 플래그로 처리한다.
			if (index + 1 >= argc || arguments[index + 1].rfind("--", 0) == 0)
			{
				result[argument_id] = "true";
				continue;
			}

			auto target = result.find(argument_id);
			if (target == result.end())
			{
				result.insert({ argument_id, arguments[index + 1] });
				++index;

				continue;
			}

			target->second = arguments[index + 1];
			++index;
		}

		return result;
	}
}
