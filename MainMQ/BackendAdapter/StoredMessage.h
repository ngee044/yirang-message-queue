#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <tuple>

// Why a stored message could not be read
struct ReadError
{
	std::string message;
	// The message can never be delivered as it is stored. Any other error may pass, so the message has to stay where it is.
	bool damaged = false;
};

// Messages that one lease_next() may move out of its way. All requests share one thread, so more would hold up even health.
constexpr int32_t max_moves_per_lease = 100;

// Whether the file certainly does not exist. A missing folder does not tell: someone may have moved it away for a while.
auto is_message_file_missing(const std::string& path) -> bool;

auto read_message_file(const std::string& path) -> std::tuple<std::optional<std::string>, std::optional<ReadError>>;
