#pragma once
#include <map>
#include <string>

namespace Agent
{
class CircuitBreaker
{
public:
	explicit CircuitBreaker(int threshold = 5);
	auto record(const std::string& tool, bool success) -> void;
	auto tripped(void) const -> bool;

private:
	int threshold_;
	std::map<std::string, int> failures_;
	bool tripped_ = false;
};
} // namespace Agent
