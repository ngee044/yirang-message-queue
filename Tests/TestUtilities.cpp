#include "ArgumentParser.h"
#include "Generator.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <expected>
#include <regex>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

using namespace Utilities;

namespace
{
	auto validate(const std::vector<std::string>& arguments) -> std::expected<void, std::string>
	{
		return ArgumentParser::validate(arguments, { "--text", "--other" }, { { "--number", { 1, INT32_MAX } }, { "--long", { INT64_MIN, INT64_MAX } } },
										{ "--flag" });
	}
}

TEST(GeneratorTest, GuidKeepsItsFormat)
{
	const std::regex format("[0-9A-F]{4}(-[0-9A-F]{4}){4}");
	for (int count = 0; count < 1000; ++count)
	{
		const auto id = Generator::guid();
		EXPECT_TRUE(std::regex_match(id, format)) << id;
	}
}

// With a 32-bit seed, some of this many IDs are the same in 99.997% of the runs.
TEST(GeneratorTest, GuidsDoNotRepeat)
{
	std::unordered_set<std::string> ids;
	for (int count = 0; count < 300000; ++count)
	{
		const auto id = Generator::guid();
		ASSERT_TRUE(ids.insert(id).second) << id << " after " << count;
	}
}

TEST(ArgumentParserTest, ValidateAcceptsWhatIsReadCorrectly)
{
	const std::vector<std::vector<std::string>> accepted = {
		{},
		{ "--text", "value", "--other", "" },
		{ "--text", "-h" },
		{ "--text", "first", "--text", "second" },
		{ "--number", "1" },
		{ "--number", "2147483647" },
		{ "--number", "      42" },
		{ "--number", "+007" },
		{ "--long", "-9223372036854775808" },
		{ "--long", "9223372036854775807" },
		{ "--flag" },
		{ "--flag", "--text", "value" },
		{ "--flag", "true" },
		{ "--flag", "false" },
		{ "--flag", "1" },
		{ "--flag", "0" },
		{ "--flag", "yes" },
		{ "--flag", "no" },
	};
	for (const auto& arguments : accepted)
	{
		const auto result = validate(arguments);
		EXPECT_TRUE(result.has_value()) << ::testing::PrintToString(arguments) << ": " << result.error();
	}
}

TEST(ArgumentParserTest, ValidateRefusesWhatWouldBeMisread)
{
	const std::string no_value = " requires a value that does not start with \"--\"";
	const std::string no_number = "--number must be an integer from 1 to 2147483647: ";
	const std::string no_long = "--long must be an integer from -9223372036854775808 to 9223372036854775807: ";
	const std::string no_flag = "--flag must be true, false, 1, 0, yes or no: ";
	const std::vector<std::pair<std::vector<std::string>, std::string>> refused = {
		{ { "--txet", "value" }, "Unknown option: --txet" },
		{ { "--text=value" }, "Unknown option: --text=value" },
		{ { "--version" }, "Unknown option: --version" },
		{ { "--text" }, "--text" + no_value },
		{ { "--text", "--number", "1" }, "--text" + no_value },
		{ { "--number" }, "--number" + no_value },
		{ { "--number", "abc" }, no_number + "\"abc\"" },
		{ { "--number", "5s" }, no_number + "\"5s\"" },
		{ { "--number", "1.5" }, no_number + "\"1.5\"" },
		{ { "--number", "0" }, no_number + "\"0\"" },
		{ { "--number", "2147483648" }, no_number + "\"2147483648\"" },
		{ { "--number", "x", "--number", "1" }, no_number + "\"x\"" },
		{ { "--long", "" }, no_long + "\"\"" },
		{ { "--long", " " }, no_long + "\" \"" },
		{ { "--long", "-9223372036854775809" }, no_long + "\"-9223372036854775809\"" },
		{ { "--long", "9223372036854775808" }, no_long + "\"9223372036854775808\"" },
		{ { "--flag", "False" }, no_flag + "\"False\"" },
		{ { "--flag", "" }, no_flag + "\"\"" },
		{ { "extra" }, "Unexpected argument: \"extra\"" },
		{ { "--text", "{a:", "1}" }, "Unexpected argument: \"1}\"" },
		{ { "--flag", "true", "" }, "Unexpected argument: \"\"" },
	};
	for (const auto& [arguments, message] : refused)
	{
		const auto result = validate(arguments);
		EXPECT_EQ(result.has_value() ? "accepted" : result.error(), message) << ::testing::PrintToString(arguments);
	}
}
