#include "CircuitBreaker.h"

namespace Agent
{
namespace
{
constexpr int max_consecutive_failures = 5;
} // namespace

auto CircuitBreaker::record(const std::string& tool, bool success) -> void
{
	auto& failures = failures_[tool];
	failures = success ? 0 : failures + 1;
	if (failures >= max_consecutive_failures)
	{
		tripped_ = true;
	}
}

auto CircuitBreaker::tripped(void) const -> bool
{
	return tripped_;
}
} // namespace Agent
