#pragma once

#include "BackendAdapter.h"

#include "SQLite.h"

#include <cstdint>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

// Deletes messages from both tables of the SQLite and Hybrid stores. Damaged rows are passed over, any other error ends the purge.
// Returns the number of deleted messages and the first error.
auto purge_message_rows(DataBase::SQLite& db, const SQLiteConfig& config, const std::vector<std::string>& message_keys)
	-> std::tuple<int32_t, std::optional<std::string>>;
