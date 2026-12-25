#pragma once

#include "BackendAdapter.h"

#include <optional>
#include <string>
#include <tuple>

// Saves a message that is about to leave the store as <failed_root>/<queue>/<message id>.json. Success means that the file
// survives a power failure. Saving the same message again replaces its file.
auto save_failed_message(const std::string& failed_root, const MessageEnvelope& message, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>;
