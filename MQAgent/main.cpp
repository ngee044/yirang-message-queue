#include "EventConsumer.h"
#include "Logger.h"
#include "MqTools.h"
#include "QueueWatcher.h"
#include "ThreadWorker.h"
#include <csignal>
#include <format>
#include <iostream>

using namespace Utilities;
using namespace Agent;

namespace
{
std::atomic_flag interrupted = ATOMIC_FLAG_INIT;

auto handle_signal(int) -> void
{
	interrupted.test_and_set();
}

auto watch(const AgentConfigurations& config) -> Result
{
	ReportWriter sink;
	if (auto opened = sink.open(config.report_dir); !opened)
	{
		return opened;
	}
	MailboxMqClient client(config.ipc, config.id);
	ToolRegistry tools;
	if (auto registered = register_mq_tools(tools, client, config.allow_mutation); !registered)
	{
		return registered;
	}
	AgentEventQueue queue;
	auto pool = std::make_shared<Thread::ThreadPool>("MQAgent");
	for (int index = 1; index <= 2; ++index)
	{
		pool->push(
			std::make_shared<Thread::ThreadWorker>(std::vector<Thread::JobPriorities>{Thread::JobPriorities::LongTerm},
												   std::format("agent_worker_{}", index)));
	}
	if (auto result = pool->start(); !result)
	{
		return result;
	}
	QueueWatcher watcher(pool, config, client, queue, sink, MailboxIPC::current_time_ms);
	EventConsumer consumer(pool, queue, sink, config.interval, config.batch_size);
	auto started = consumer.start();
	if (started)
	{
		started = watcher.start();
	}
	if (started)
	{
		while (!interrupted.test() && !watcher.wait_for_exit())
		{
		}
	}
	watcher.stop();
	watcher.wait_for_poll();
	bool drained = queue.wait_empty(config.interval + std::chrono::seconds(2));
	consumer.stop();
	auto stopped = pool->stop(true);
	if (!started)
	{
		return started;
	}
	if (watcher.failed())
	{
		return std::unexpected("watch failed");
	}
	if (!drained)
	{
		return std::unexpected("pending batch report could not be written");
	}
	return stopped;
}
} // namespace

auto main(int argc, char* argv[]) -> int
{
	if (argc == 2 && std::string_view(argv[1]) == "help")
	{
		std::cout << "yirangmq-agent watch --no-llm [--max-cycles N] [--ipc-root PATH] [--timeout MS] [--client-id ID] "
					 "[--report-dir PATH]\n";
		return 0;
	}
	if (argc < 2 || std::string_view(argv[1]) != "watch")
	{
		std::cerr << "Expected watch or help (LLM mode unavailable until WP-2)\n";
		return 1;
	}
	auto config = load_config(argc, argv);
	if (!config)
	{
		std::cerr << config.error() << '\n';
		return 1;
	}
	std::signal(SIGINT, handle_signal);
	std::signal(SIGTERM, handle_signal);
	Logger::handle().file_mode(config->file);
	Logger::handle().console_mode(config->console);
	Logger::handle().log_root(config->log_root);
	Logger::handle().start("yirangmq-agent");
	for (const auto& name : config->rules.collisions)
	{
		Logger::handle().write(LogTypes::Information, std::format("WARNING INC-26: {} collides with metaDir", name));
	}
	auto result = watch(*config);
	if (!result)
	{
		Logger::handle().write(LogTypes::Error, std::format("Agent failed: {}", result.error()));
	}
	Logger::handle().stop();
	return result ? 0 : 1;
}
