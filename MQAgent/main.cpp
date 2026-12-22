#include "EventConsumer.h"
#include "Logger.h"
#include "MqTools.h"
#include "QueueWatcher.h"
#include "ScriptedProvider.h"
#include "ThreadWorker.h"
#include <condition_variable>
#include <csignal>
#include <format>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <thread>
#ifdef _WIN32
#include <cstdio>
#include <io.h>
#else
#include <unistd.h>
#endif

using namespace Utilities;
using namespace Agent;

namespace
{
std::atomic_flag interrupted = ATOMIC_FLAG_INIT;

auto handle_signal(int) -> void
{
	interrupted.test_and_set();
}

auto stdin_is_terminal(void) -> bool
{
#ifdef _WIN32
	return _isatty(_fileno(stdin)) != 0;
#else
	return isatty(STDIN_FILENO) != 0;
#endif
}

// The signal handler only sets a flag; this thread turns it into a stop request.
auto relay_interrupt(std::stop_source source) -> std::jthread
{
	return std::jthread(
		[source](std::stop_token own) mutable
		{
			std::mutex mutex;
			std::condition_variable_any cv;
			std::unique_lock lock(mutex);
			while (!own.stop_requested())
			{
				if (cv.wait_for(lock, own, std::chrono::milliseconds(50), [] { return interrupted.test(); }))
				{
					source.request_stop();
					return;
				}
			}
		});
}

auto make_provider(const AgentConfigurations& config) -> std::expected<std::unique_ptr<ILlmProvider>, std::string>
{
	if (config.provider.type == "scripted")
	{
		auto script = load_script(config.provider.script_path);
		if (!script)
		{
			return std::unexpected(script.error());
		}
		return std::make_unique<ScriptedProvider>(std::move(*script));
	}
	return std::unexpected("anthropic provider needs the HTTP transport build (WP-3); use --no-llm or "
						   "provider.type=scripted");
}

auto watch(const AgentConfigurations& config) -> Result
{
	// Provider errors are configuration errors; check them before any report file is created.
	std::unique_ptr<ILlmProvider> provider;
	if (!config.rules_only)
	{
		auto made = make_provider(config);
		if (!made)
		{
			return std::unexpected(made.error());
		}
		provider = std::move(*made);
	}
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
	Transcript transcript;
	DenyApprover approver;
	std::optional<AgentLoop> loop;
	std::optional<CallBudget> budget;
	BatchProcessor processor = rules_processor();
	if (provider)
	{
		if (auto opened = transcript.open(config.transcript_dir, sink.session()); !opened)
		{
			return opened;
		}
		loop.emplace(*provider, tools, approver, transcript,
					 LoopSettings{config.system_prompt, config.max_turns, true});
		budget.emplace(config.max_llm_calls_per_hour, MailboxIPC::current_time_ms);
		processor = llm_processor(*loop, *budget);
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
	EventConsumer consumer(pool, queue, sink, config.interval, config.batch_size, std::move(processor));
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
	// Pending batches are still reported; an in-flight LLM request is cancelled and falls back to rules.
	// Only LLM batches call tools; a tool call already sent to the daemon may run up to the IPC timeout.
	consumer.cancel();
	const auto tool_call = std::chrono::milliseconds(provider ? config.ipc.timeout_ms : 0);
	bool drained = queue.wait_empty(config.interval + tool_call + std::chrono::seconds(2));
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

auto ask(const AgentConfigurations& config) -> std::expected<bool, std::string>
{
	auto provider = make_provider(config);
	if (!provider)
	{
		return std::unexpected(provider.error());
	}
	ReportWriter sink;
	if (auto opened = sink.open(config.report_dir); !opened)
	{
		return std::unexpected(opened.error());
	}
	MailboxMqClient client(config.ipc, config.id);
	ToolRegistry tools;
	if (auto registered = register_mq_tools(tools, client, config.allow_mutation); !registered)
	{
		return std::unexpected(registered.error());
	}
	Transcript transcript;
	if (auto opened = transcript.open(config.transcript_dir, sink.session()); !opened)
	{
		return std::unexpected(opened.error());
	}
	StreamApprover terminal(std::cin, std::cerr);
	DenyApprover deny;
	IApprover& approver =
		config.approval_mode == "interactive" && stdin_is_terminal() ? static_cast<IApprover&>(terminal) : deny;
	AgentLoop loop(**provider, tools, approver, transcript, LoopSettings{config.system_prompt, config.max_turns, false});
	std::stop_source stop;
	std::expected<LoopOutcome, std::string> outcome;
	{
		auto relay = relay_interrupt(stop);
		outcome = loop.run(Json::array({{{"type", "text"}, {"text", config.question}}}), "ask", stop.get_token());
	}
	if (!outcome)
	{
		return std::unexpected(outcome.error());
	}
	Json row = {{"type", "ask"},
				{"ts", MailboxIPC::current_time_ms()},
				{"mode", "llm"},
				{"requestId", outcome->request_id},
				{"status", outcome->status},
				{"turns", outcome->turns}};
	if (outcome->succeeded())
	{
		row["stopReason"] = outcome->stop_reason;
		row["assistantText"] = outcome->assistant_text;
	}
	else
	{
		row["llmError"] = outcome->status;
	}
	if (auto written = sink.report(std::move(row)); !written)
	{
		return std::unexpected(written.error());
	}
	if (outcome->succeeded())
	{
		std::cout << outcome->assistant_text << '\n';
	}
	else
	{
		std::cerr << std::format("ask ended without a diagnosis: {}\n", outcome->status);
	}
	return outcome->succeeded() || outcome->status == "cancelled";
}

auto print_usage(std::ostream& stream) -> void
{
	stream << "yirangmq-agent watch [--no-llm] [--max-cycles N] [OPTIONS]\n"
			  "yirangmq-agent ask \"<question>\" [OPTIONS]\n"
			  "OPTIONS: --ipc-root PATH --timeout MS --client-id ID --report-dir PATH\n";
}
} // namespace

auto main(int argc, char* argv[]) -> int
{
	if (argc == 2 && std::string_view(argv[1]) == "help")
	{
		print_usage(std::cout);
		return 0;
	}
	auto config = load_config(argc, argv);
	if (!config)
	{
		std::cerr << config.error() << '\n';
		print_usage(std::cerr);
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
	int code = 0;
	if (config->command == Command::Ask)
	{
		auto result = ask(*config);
		if (!result)
		{
			Logger::handle().write(LogTypes::Error, std::format("Agent failed: {}", result.error()));
		}
		code = result && *result ? 0 : 1;
	}
	else
	{
		auto result = watch(*config);
		if (!result)
		{
			Logger::handle().write(LogTypes::Error, std::format("Agent failed: {}", result.error()));
		}
		code = result ? 0 : 1;
	}
	Logger::handle().stop();
	return code;
}
