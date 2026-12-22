#include "CircuitBreaker.h"

namespace Agent
{
CircuitBreaker::CircuitBreaker(int threshold) : threshold_(threshold)
{
}

auto CircuitBreaker::record(const std::string& tool, bool success) -> void
{
	auto& failures = failures_[tool];
	failures = success ? 0 : failures + 1;
	if (failures >= threshold_)
	{
		tripped_ = true;
	}
}

auto CircuitBreaker::tripped(void) const -> bool
{
	return tripped_;
}
} // namespace Agent
