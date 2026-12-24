#pragma once
#include <map>
#include <string>

namespace Agent
{
class CircuitBreaker
{
public:
	auto record(const std::string& tool, bool success) -> void;
	auto tripped(void) const -> bool;

private:
	std::map<std::string, int> failures_;
	bool tripped_ = false;
};
} // namespace Agent
