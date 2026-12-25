#include "Generator.h"

#include <gtest/gtest.h>

#include <regex>
#include <string>
#include <unordered_set>

using namespace Utilities;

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
