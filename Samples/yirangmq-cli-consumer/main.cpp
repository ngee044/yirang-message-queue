#include "Configurations.h"
#include "Logger.h"
#include "MailboxClient.h"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <csignal>
#include <cstdint>
#include <format>
#include <map>
#include <string>
#include <vector>

using json = nlohmann::json;
using namespace Utilities;


auto print_usage() -> void
{
	Logger::handle().write(LogTypes::Information, R"(
Yi-Rang MQ Consumer Client (yirangmq-cli-consumer)

Usage: yirangmq-cli-consumer [command] [options]

Commands:
  (default)    Consume next message (when no command specified)
  consume      Consume next message from a queue
  ack          Acknowledge a message
  nack         Negative acknowledge a message
  extend-lease Extend visibility timeout for a leased message
  list-dlq     List messages in dead letter queue
  reprocess    Reprocess a DLQ message
  help         Show this help message

Global Options:
  --ipc-root <path>     IPC root directory (default: ./ipc)
  --consumer-id <id>    Consumer ID (default: from config or auto-generated)
  --timeout <ms>        Request timeout in milliseconds (default: 30000)

Consume Options:
  --queue <name>        Queue name (required, or set in config)
  --visibility <sec>    Visibility timeout in seconds (default: from config or 30)

Ack/Nack Options:
  --message-key <key>   Message key (required)
  --lease-id <id>       Lease ID (blocks a stale or re-leased token)
  --reason <text>       Reason for nack
  --requeue             Requeue message on nack (default: false)

  Only the consumer holding the lease may ack/nack/extend it. Pass the same --consumer-id
  used for consume; when omitted, consumerId from the configuration file is sent. With no
  configuration file the id is randomly generated per process, so an explicit --consumer-id
  is required for a settle to be accepted.

Extend Lease Options:
  --message-key <key>   Message key (required)
  --lease-id <id>       Lease ID
  --visibility <sec>    New visibility timeout in seconds (default: 30)

DLQ Options:
  --queue <name>        Queue name (required for list-dlq, or set in config)
  --limit <n>           Maximum messages to list (default: 100)
  --message-key <key>   Message key (required for reprocess)

Configuration File (consumer_configuration.json):
  {
    "ipc": {
      "root": "./ipc",
      "requestsDir": "requests",
      "responsesDir": "responses",
      "timeoutMs": 30000
    },
    "consumer": {
      "queue": "telemetry",
      "consumerId": "worker-01",
      "visibilityTimeoutSec": 30
    },
    "logging": {
      "writeConsole": 3,
      "writeFile": 0,
      "logRoot": "./logs"
    }
  }

Examples:
  yirangmq-cli-consumer                # consume using config defaults
  yirangmq-cli-consumer consume --queue telemetry
  yirangmq-cli-consumer ack --message-key msg:telemetry:abc123
  yirangmq-cli-consumer nack --message-key msg:telemetry:abc123 --reason "error" --requeue
  yirangmq-cli-consumer list-dlq --queue telemetry --limit 50
  yirangmq-cli-consumer extend-lease --message-key msg:telemetry:abc123 --lease-id <id> --visibility 60
  yirangmq-cli-consumer reprocess --message-key msg:telemetry:abc123
)");
}

auto cmd_consume(ArgumentParser& args, Configurations& config) -> int
{
	std::string queue = config.default_queue();

	if (queue.empty())
	{
		Logger::handle().write(LogTypes::Error, "--queue is required (or set in config)");
		return 1;
	}

	json payload;
	payload["queue"] = queue;
	payload["consumerId"] = config.consumer_id();
	payload["visibilityTimeoutSec"] = config.visibility_timeout_sec();

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.consumer_id(),
		"consume_next",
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
		if (response.contains("data"))
		{
			auto& data = response["data"];
			if (data.contains("message") && !data["message"].is_null())
			{
				Logger::handle().write(LogTypes::Information, "Message received:");
				Logger::handle().write(LogTypes::Information, data.dump(2));
			}
			else
			{
				Logger::handle().write(LogTypes::Information, "No messages available");
			}
		}
		return 0;
	}
	else
	{
		std::string error_msg = "Consume failed";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto cmd_ack(ArgumentParser& args, Configurations& config) -> int
{
	auto message_key = args.to_string("--message-key");
	auto lease_id = args.to_string("--lease-id");

	if (!message_key.has_value())
	{
		Logger::handle().write(LogTypes::Error, "--message-key is required");
		return 1;
	}

	json payload;
	payload["messageKey"] = message_key.value();
	if (lease_id.has_value())
	{
		payload["leaseId"] = lease_id.value();
	}
	payload["consumerId"] = config.consumer_id();

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.consumer_id(),
		"ack",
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
		Logger::handle().write(LogTypes::Information, "Message acknowledged");
		return 0;
	}
	else
	{
		std::string error_msg = "Ack failed";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto cmd_nack(ArgumentParser& args, Configurations& config) -> int
{
	auto message_key = args.to_string("--message-key");
	auto lease_id = args.to_string("--lease-id");
	auto reason = args.to_string("--reason");
	// --requeue is a presence flag (registers as "true"); also honor an explicit value so
	// "--requeue false" means false instead of being silently treated as true. (Defect D-32)
	auto requeue_arg = args.to_string("--requeue");
	auto requeue = requeue_arg.has_value()
		&& requeue_arg.value() != "false"
		&& requeue_arg.value() != "0"
		&& requeue_arg.value() != "no";

	if (!message_key.has_value())
	{
		Logger::handle().write(LogTypes::Error, "--message-key is required");
		return 1;
	}

	json payload;
	payload["messageKey"] = message_key.value();
	if (lease_id.has_value())
	{
		payload["leaseId"] = lease_id.value();
	}
	payload["consumerId"] = config.consumer_id();
	payload["reason"] = reason.value_or("");
	payload["requeue"] = requeue;

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.consumer_id(),
		"nack",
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
		Logger::handle().write(LogTypes::Information, "Message nacked");
		return 0;
	}
	else
	{
		std::string error_msg = "Nack failed";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto cmd_extend_lease(ArgumentParser& args, Configurations& config) -> int
{
	auto message_key = args.to_string("--message-key");
	auto lease_id = args.to_string("--lease-id");

	if (!message_key.has_value())
	{
		Logger::handle().write(LogTypes::Error, "--message-key is required");
		return 1;
	}

	json payload;
	payload["messageKey"] = message_key.value();
	if (lease_id.has_value())
	{
		payload["leaseId"] = lease_id.value();
	}
	payload["consumerId"] = config.consumer_id();
	payload["visibilityTimeoutSec"] = config.visibility_timeout_sec();

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.consumer_id(),
		"extend_lease",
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
		Logger::handle().write(LogTypes::Information, "Lease extended successfully");
		return 0;
	}
	else
	{
		std::string error_msg = "Extend lease failed";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto cmd_list_dlq(ArgumentParser& args, Configurations& config) -> int
{
	auto limit = args.to_int("--limit");

	std::string queue = config.default_queue();

	if (queue.empty())
	{
		Logger::handle().write(LogTypes::Error, "--queue is required (or set in config)");
		return 1;
	}

	json payload;
	payload["queue"] = queue;
	payload["limit"] = limit.value_or(100);

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.consumer_id(),
		"list_dlq",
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
		Logger::handle().write(LogTypes::Information, "DLQ Messages:");
		if (response.contains("data"))
		{
			Logger::handle().write(LogTypes::Information, response["data"].dump(2));
		}
		return 0;
	}
	else
	{
		std::string error_msg = "List DLQ failed";
		if (response.contains("error"))
		{
			error_msg += ": " + response["error"].dump();
		}
		Logger::handle().write(LogTypes::Error, error_msg);
		return 1;
	}
}

auto cmd_reprocess(ArgumentParser& args, Configurations& config) -> int
{
	auto message_key = args.to_string("--message-key");

	if (!message_key.has_value())
	{
		Logger::handle().write(LogTypes::Error, "--message-key is required");
		return 1;
	}

	json payload;
	payload["messageKey"] = message_key.value();

	auto result = MailboxIPC::send_request(
		config.mailbox_config(),
		config.consumer_id(),
		"reprocess_dlq",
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
		Logger::handle().write(LogTypes::Information, "Message reprocessed successfully");
		if (response.contains("data"))
		{
			Logger::handle().write(LogTypes::Information, response["data"].dump(2));
		}
		return 0;
	}
	else
	{
		std::string error_msg = "Reprocess failed";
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
	Logger::handle().start("yirangmq-consumer");

	// Re-parse args for command
	ArgumentParser cmd_args(argc, argv);

	// Get command (default to "consume" if not specified)
	std::string command = (argc >= 2) ? argv[1] : "consume";
	const std::vector<std::string> options(argv + std::min(argc, 2), argv + argc);
	const std::map<std::string, int (*)(ArgumentParser&, Configurations&)> commands = {
		{ "consume", cmd_consume },
		{ "ack", cmd_ack },
		{ "nack", cmd_nack },
		{ "extend-lease", cmd_extend_lease },
		{ "extend", cmd_extend_lease },
		{ "extendlease", cmd_extend_lease },
		{ "list-dlq", cmd_list_dlq },
		{ "listdlq", cmd_list_dlq },
		{ "dlq", cmd_list_dlq },
		{ "reprocess", cmd_reprocess },
		{ "reprocess-dlq", cmd_reprocess },
	};
	const auto handler = commands.find(command);
	int result = 0;

	const bool help_requested = cmd_args.to_string("--help").has_value() || (argc >= 3 && std::string(argv[2]) == "-h");
	if (help_requested || command == "help" || command == "-h")
	{
		print_usage();
	}
	else if (handler == commands.end())
	{
		Logger::handle().write(LogTypes::Error, std::format("Unknown command: {}", command));
		print_usage();
		result = 1;
	}
	else if (auto valid = ArgumentParser::validate(
				 options, { "--ipc-root", "--consumer-id", "--queue", "--message-key", "--lease-id", "--reason" },
				 { { "--timeout", { 1, INT32_MAX } }, { "--visibility", { 1, INT32_MAX } }, { "--limit", { INT32_MIN, INT32_MAX } } }, { "--requeue" });
			 !valid)
	{
		Logger::handle().write(LogTypes::Error, valid.error());
		result = 1;
	}
	else
	{
		result = handler->second(cmd_args, config);
	}

	Logger::handle().stop();
	return result;
}
