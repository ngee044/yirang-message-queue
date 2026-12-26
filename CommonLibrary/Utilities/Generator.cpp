#include "Generator.h"

#include <format>
#include <random>

namespace Utilities
{
	auto Generator::guid(void) -> std::string
	{
		// An engine such as std::mt19937 would limit the number of different IDs to that of its seeds.
		std::random_device random;
		std::uniform_int_distribution<uint16_t> distribution(0, 65535);

		return std::format("{:04X}-{:04X}-{:04X}-{:04X}-{:04X}", distribution(random), distribution(random), distribution(random), distribution(random),
						   distribution(random));
	}
}
