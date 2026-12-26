#include "Configurations.h"
#include "Logger.h"
#include "MailboxClient.h"

#include <nlohmann/json.hpp>

#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <format>
#include <string>
#include <vector>

using json = nlohmann::json;
using namespace Utilities;


auto print_usage() -> void
{
	Logger::handle().write(LogTypes::Information, R"(
Yi-Rang MQ Publisher Client (yirangmq-cli-publisher)

Usage: yirangmq-cli-publisher [command] [options]

Commands:
  (default)    Publish a message (when no command specified)
  publish      Publish a message to a queue
  status       Get queue status
  health       Check server health
  metrics      Get server metrics
  help         Show this help message

Global Options:
  --ipc-root <path>     IPC root directory (default: ./ipc)
  --client-id <id>      Client ID (default: auto-generated)
  --timeout <ms>        Request timeout in milliseconds (default: 30000)

Publish Options:
  --queue <name>        Queue name (required, or set in config)
  --message <json>      Message payload as JSON string (required)
  --priority <n>        Message priority, higher value = higher priority (default: 0)
  --delay <ms>          Delay before message becomes available (default: 0)
  --target <id>         Target consumer ID (default: from config or any)

Status Options:
  --queue <name>        Queue name (required, or set in config)

Configuration File (publisher_configuration.json):
  {
    "ipc": {
      "root": "./ipc",
      "requestsDir": "requests",
      "responsesDir": "responses",
      "timeoutMs": 30000
    },
    "publisher": {
      "queue": "telemetry",
      "target": "",
      "priority": 0
    },
    "logging": {
      "writeConsole": 3,
      "writeFile": 0,
      "logRoot": "./logs"
    },
    "clientId": "publisher-01"
  }

Examples:
  yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000000,"temp":36.5}'
  yirangmq-cli-publisher --message '{"deviceId":"sensor-01","timestamp":1700000000,"temp":36.5}' --target worker-01
  yirangmq-cli-publisher status --queue telemetry
  yirangmq-cli-publisher health
  yirangmq-cli-publisher metrics
)");
}

auto cmd_publish(ArgumentParser& args, Configurations& config) -> int
{
	auto message = args.to_string("--message");
	auto delay = args.to_string("--delay");

	std::string queue = config.default_queue();
	std::string target = config.default_target();

	if (queue.empty())
	{
		Logger::handle().write(LogTypes::Error, "--queue is required (or set in config)");
		return 1;
	}

	if (!message.has_value())
	{
		Logger::handle().write(LogTypes::Error, "--message is required");
		return 1;
	}

	json payload;
	payload["queue"] = queue;
	payload["message"] = message.value();
	payload["priority"] = config.default_priority();
	// Not to_long(): it is too short for this value where long has 32 bits.
	payload["delayMs"] = delay.has_value() ? std::atoll(delay->c_str()) : 0;
	if (!target.empty())
	{
		payload["targetConsumerId"] = target;
	}

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.client_id(),
		"publish",
		payload,
		config.timeout_ms()
	);

	if (!result)
	{
		Logger::handle().write(LogTypes::Error, std::format("Request failed: {}", result.error()));
		return 1;
	}

	const auto& response = result.value();

	if (response.value("ok", false))
	{
		Logger::handle().write(LogTypes::Information, "Message published successfully");
		if (response.contains("data"))
		{
			Logger::handle().write(LogTypes::Information, response["data"].dump(2));
		}
		return 0;
	}
	else
	{
		std::string error_msg = "Publish failed";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto cmd_status(ArgumentParser& args, Configurations& config) -> int
{
	std::string queue = config.default_queue();

	if (queue.empty())
	{
		Logger::handle().write(LogTypes::Error, "--queue is required (or set in config)");
		return 1;
	}

	json payload;
	payload["queue"] = queue;

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.client_id(),
		"status",
		payload,
		config.timeout_ms()
	);

	if (!result)
	{
		Logger::handle().write(LogTypes::Error, std::format("Request failed: {}", result.error()));
		return 1;
	}

	const auto& response = result.value();

	if (response.value("ok", false))
	{
		Logger::handle().write(LogTypes::Information, "Queue Status:");
		if (response.contains("data"))
		{
			Logger::handle().write(LogTypes::Information, response["data"].dump(2));
		}
		return 0;
	}
	else
	{
		std::string error_msg = "Status failed";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto cmd_health(Configurations& config) -> int
{
	json payload;

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.client_id(),
		"health",
		payload,
		config.timeout_ms()
	);

	if (!result)
	{
		Logger::handle().write(LogTypes::Error, std::format("Request failed: {}", result.error()));
		return 1;
	}

	const auto& response = result.value();

	if (response.value("ok", false))
	{
		Logger::handle().write(LogTypes::Information, "Server is healthy");
		if (response.contains("data"))
		{
			Logger::handle().write(LogTypes::Information, response["data"].dump(2));
		}
		return 0;
	}
	else
	{
		std::string error_msg = "Health check failed";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto cmd_metrics(Configurations& config) -> int
{
	json payload;

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.client_id(),
		"metrics",
		payload,
		config.timeout_ms()
	);

	if (!result)
	{
		Logger::handle().write(LogTypes::Error, std::format("Request failed: {}", result.error()));
		return 1;
	}

	const auto& response = result.value();

	if (response.value("ok", false))
	{
		Logger::handle().write(LogTypes::Information, "Mailbox Metrics:");
		if (response.contains("data"))
		{
			auto data = response["data"];
			if (data.is_string())
			{
				data = json::parse(data.get<std::string>());
			}
			Logger::handle().write(LogTypes::Information, data.dump(2));
		}
		return 0;
	}
	else
	{
		std::string error_msg = "Failed to get metrics";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto main(int argc, char* argv[]) -> int
{
#ifndef _WIN32
	// The reader of the output may end first, as in "publish | grep -q". The request must be finished, and the exit code tell its result.
	signal(SIGPIPE, SIG_IGN);
#endif

	ArgumentParser args(argc, argv);

	// Load configuration first
	Configurations config(std::move(args));

	// Initialize logger
	Logger::handle().file_mode(config.write_file());
	Logger::handle().console_mode(config.write_console());
	Logger::handle().log_root(config.log_root());
	Logger::handle().start("yirangmq-publisher");

	// Re-parse args for command
	ArgumentParser cmd_args(argc, argv);

	// Get command (default to "publish" if the first argument is an option like --message)
	const bool has_command = argc >= 2 && !std::string(argv[1]).starts_with("--");
	const std::string command = has_command ? argv[1] : "publish";
	const std::vector<std::string> options(argv + (has_command ? 2 : 1), argv + argc);
	int result = 0;

	// Only after a command: in "--message -h" it is the message.
	const bool help_requested = cmd_args.to_string("--help").has_value() || (has_command && argc >= 3 && std::string(argv[2]) == "-h");
	if (help_requested || command == "help" || command == "-h")
	{
		print_usage();
	}
	else if (command != "publish" && command != "status" && command != "health" && command != "metrics")
	{
		Logger::handle().write(LogTypes::Error, std::format("Unknown command: {}", command));
		print_usage();
		result = 1;
	}
	else if (auto valid = ArgumentParser::validate(options, { "--ipc-root", "--client-id", "--queue", "--message", "--target" },
				 { { "--timeout", { 1, INT32_MAX } }, { "--priority", { INT32_MIN, INT32_MAX } }, { "--delay", { INT64_MIN, INT64_MAX } } }, {});
			 !valid)
	{
		Logger::handle().write(LogTypes::Error, valid.error());
		result = 1;
	}
	else if (command == "publish")
	{
		result = cmd_publish(cmd_args, config);
	}
	else if (command == "status")
	{
		result = cmd_status(cmd_args, config);
	}
	else if (command == "health")
	{
		result = cmd_health(config);
	}
	else if (command == "metrics")
	{
		result = cmd_metrics(config);
	}

	Logger::handle().stop();
	return result;
}
