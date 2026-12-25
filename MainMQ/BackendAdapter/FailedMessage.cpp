#include "FailedMessage.h"

#include "File.h"
#include "Logger.h"

#include <nlohmann/json.hpp>

#include <chrono>
#include <filesystem>
#include <format>
#include <ranges>
#include <vector>

using json = nlohmann::ordered_json;

using namespace Utilities;

namespace
{
	auto is_path_component(const std::string& value) -> bool
	{
		return !value.empty() && value != "." && value != ".." && value.find('/') == std::string::npos;
	}

	auto make_durable_folder(const std::filesystem::path& folder) -> std::tuple<bool, std::optional<std::string>>
	{
		std::error_code ec;
		std::vector<std::filesystem::path> missing;
		for (auto path = folder; !path.empty() && !std::filesystem::is_directory(path, ec); path = path.parent_path())
		{
			missing.push_back(path);
		}

		for (const auto& path : missing | std::views::reverse)
		{
			std::filesystem::create_directory(path, ec);
			if (ec)
			{
				return { false, std::format("failed to create directory {}: {}", path.string(), ec.message()) };
			}

			if (!fsync_parent_directory(path.string()))
			{
				// The next attempt would find the folder and not sync it.
				std::filesystem::remove(path, ec);
				return { false, std::format("failed to sync directory {}", path.parent_path().string()) };
			}
		}

		return { true, std::nullopt };
	}
}

auto save_failed_message(const std::string& failed_root, const MessageEnvelope& message, const std::string& reason)
	-> std::tuple<bool, std::optional<std::string>>
{
	if (failed_root.empty())
	{
		return { false, "no folder for failed messages" };
	}

	if (!is_path_component(message.queue) || !is_path_component(message.message_id))
	{
		return { false, std::format("message cannot be saved under its name: {}", message.key) };
	}

	const auto folder = std::filesystem::path(failed_root) / message.queue;
	auto [made, make_error] = make_durable_folder(folder);
	if (!made)
	{
		return { false, make_error };
	}

	json content;
	content["messageKey"] = message.key;
	content["messageId"] = message.message_id;
	content["queue"] = message.queue;
	content["payload"] = message.payload_json;
	content["attributes"] = message.attributes_json;
	content["priority"] = message.priority;
	content["attempt"] = message.attempt;
	content["createdAt"] = message.created_at_ms;
	content["targetConsumerId"] = message.target_consumer_id;
	content["reason"] = reason;
	content["savedAt"] = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

	const auto path = (folder / std::format("{}.json", message.message_id)).string();
	const auto temp_path = path + ".tmp";
	std::error_code ec;
	auto written = write_file_durable(temp_path, content.dump(2, ' ', false, json::error_handler_t::replace));
	if (!written)
	{
		std::filesystem::remove(temp_path, ec);
		return { false, written.error() };
	}

	std::filesystem::rename(temp_path, path, ec);
	if (ec)
	{
		const auto error = std::format("rename failed: {}", ec.message());
		std::filesystem::remove(temp_path, ec);
		return { false, error };
	}

	if (!fsync_parent_directory(path))
	{
		return { false, std::format("failed to sync directory {}", folder.string()) };
	}

	Logger::handle().write(LogTypes::Information, std::format("Saved message {} to {}", message.key, path));
	return { true, std::nullopt };
}
