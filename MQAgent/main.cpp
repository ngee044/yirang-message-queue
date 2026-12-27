#include "EventConsumer.h"
#include "Logger.h"
#include "MqTools.h"
#include "QueueWatcher.h"
#include "ScriptedProvider.h"
#include "ThreadWorker.h"
#include <cerrno>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <format>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#ifdef _WIN32
#include <io.h>
#else
#include <fcntl.h>
#include <sys/select.h>
#include <sys/stat.h>
#include <termios.h>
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

// With restart off a signal ends a terminal call. From the background, Linux would restart that call and stop the
// process again before anyone looks at the flag.
auto handle_interrupts([[maybe_unused]] bool restart) -> void
{
#ifdef _WIN32
	std::signal(SIGINT, handle_signal);
	std::signal(SIGTERM, handle_signal);
#else
	struct sigaction action = {};
	action.sa_handler = handle_signal;
	action.sa_flags = restart ? SA_RESTART : 0;
	sigaction(SIGINT, &action, nullptr);
	sigaction(SIGTERM, &action, nullptr);
#endif
}

// Threads started while blocked leave the signals to the main thread, the one that makes the terminal calls.
auto block_interrupts([[maybe_unused]] bool block) -> void
{
#ifndef _WIN32
	sigset_t interrupts;
	sigemptyset(&interrupts);
	sigaddset(&interrupts, SIGINT);
	sigaddset(&interrupts, SIGTERM);
	pthread_sigmask(block ? SIG_BLOCK : SIG_UNBLOCK, &interrupts, nullptr);
#endif
}

auto is_terminal(std::FILE* stream) -> bool
{
#ifdef _WIN32
	return _isatty(_fileno(stream)) != 0;
#else
	return isatty(fileno(stream)) != 0;
#endif
}

auto is_input_terminal(std::FILE* output) -> bool
{
#ifdef _WIN32
	return is_terminal(output);
#else
	const int fd = fileno(output);
	if (!is_terminal(output))
	{
		return false;
	}
	struct stat input_info{}, output_info{};
	if (fstat(STDIN_FILENO, &input_info) == 0 && fstat(fd, &output_info) == 0 &&
		input_info.st_dev == output_info.st_dev && input_info.st_rdev == output_info.st_rdev)
	{
		return true;
	}
	// /dev/tty may refer to the same controlling terminal under a different device number.
	const auto session = tcgetsid(STDIN_FILENO);
	return session > 0 && session == tcgetsid(fd);
#endif
}

// The logger owns std::cout's formatting and error state while its thread runs.
auto write_output(std::FILE* stream, const std::string& text) -> bool
{
	return std::fwrite(text.data(), 1, text.size(), stream) == text.size() && std::fflush(stream) == 0 &&
		   std::ferror(stream) == 0;
}

// The signal handler only sets a flag; this thread turns it into a stop request.
auto relay_interrupt(std::stop_source source) -> std::jthread
{
	block_interrupts(true);
	std::jthread relay(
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
	block_interrupts(false);
	return relay;
}

#ifndef _WIN32
// Waits for one operator line; nullopt on end of input or a signal.
auto read_terminal_line(int terminal) -> std::optional<std::string>
{
	std::string line;
	char next = 0;
	while (next != '\n')
	{
		if (interrupted.test())
		{
			return std::nullopt;
		}
		// Read before waiting: only a read stops a background process, or refuses it when nobody can resume it.
		const auto size = read(terminal, &next, 1);
		if (size == 1)
		{
			line += next;
		}
		else if (size < 0 && errno == EAGAIN)
		{
			// A signal right before select would go unnoticed, so wait in steps and keep looking at the flag.
			fd_set input;
			FD_ZERO(&input);
			FD_SET(terminal, &input);
			timeval step{0, 50 * 1000};
			select(terminal + 1, &input, nullptr, nullptr, &step);
		}
		else if (size == 0 || errno != EINTR)
		{
			return std::nullopt;
		}
	}
	line.pop_back();
	return line;
}
#endif

auto ask_terminal(const std::string& prompt, std::stop_source& stop) -> std::optional<std::string>
{
	auto* output = is_input_terminal(stderr) ? stderr : stdout;
	if (output == stdout && !is_input_terminal(stdout))
	{
		stop.request_stop();
		return std::nullopt;
	}
	std::optional<std::string> line;
	handle_interrupts(false);
#ifndef _WIN32
	if (!interrupted.test())
	{
		// Input typed before the prompt was shown cannot be an answer to it.
		tcflush(STDIN_FILENO, TCIFLUSH);
	}
#endif
	// A failed prompt must never turn the next terminal input into an approval.
	if (!interrupted.test() && !write_output(output, prompt))
	{
		stop.request_stop();
	}
	if (!interrupted.test() && !stop.stop_requested())
	{
#ifdef _WIN32
		// Ctrl-C ends a blocked console read by itself.
		std::cin.tie(nullptr);
		if (std::string input; std::getline(std::cin, input))
		{
			line = std::move(input);
		}
#else
		// O_NONBLOCK needs a descriptor of its own because the shell shares the flags of stdin.
		const char* name = ttyname(STDIN_FILENO);
		const int own = name ? open(name, O_RDONLY | O_NONBLOCK | O_NOCTTY | O_CLOEXEC) : -1;
		line = read_terminal_line(own < 0 ? STDIN_FILENO : own);
		if (own >= 0)
		{
			close(own);
		}
#endif
	}
	handle_interrupts(true);
	if (interrupted.test())
	{
		// relay_interrupt may still be up to one step behind the flag.
		stop.request_stop();
	}
	return line;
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
	return std::unexpected(
		std::format("anthropic provider needs the HTTP transport build; use {}provider.type=scripted",
					config.command == Command::Watch ? "--no-llm or " : ""));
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
	// A run that used up --max-cycles still gets its diagnoses, unless reports cannot be written.
	while (!interrupted.test() && !watcher.failed() && !consumer.failing() &&
		   !queue.wait_empty(std::chrono::milliseconds(100)))
	{
	}
	// Pending batches are still reported; an in-flight LLM request is cancelled and falls back to rules.
	// Only LLM batches call tools; a tool call already sent to the daemon may run up to the IPC timeout.
	// Cancel before waiting for the last poll, or the loop would go on to its next turn meanwhile.
	consumer.cancel();
	watcher.wait_for_poll();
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

auto ask(const AgentConfigurations& config) -> Result
{
	auto provider = make_provider(config);
	if (!provider)
	{
		return std::unexpected(provider.error());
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
	if (auto opened = transcript.open(config.transcript_dir, sink.session()); !opened)
	{
		return opened;
	}
	std::stop_source stop;
	PromptApprover terminal([&stop](const std::string& prompt) { return ask_terminal(prompt, stop); });
	const bool attended = config.approval_mode == "interactive" && is_terminal(stdin);
	AgentLoop loop(**provider, tools, terminal, transcript,
				   LoopSettings{config.system_prompt, config.max_turns, !attended});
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
		return written;
	}
	if (outcome->succeeded())
	{
		write_output(stdout, std::format("{}\n", outcome->assistant_text));
	}
	if (outcome->status != "completed")
	{
		write_output(stderr, std::format("ask ended without a diagnosis: {}\n", outcome->status));
	}
	if (outcome->succeeded() || outcome->status == "cancelled")
	{
		return {};
	}
	return std::unexpected(outcome->status);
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
	handle_interrupts(true);
#ifndef _WIN32
	// Ctrl-C on "watch | tee" ends tee first; a late console line must not cut the shutdown short.
	std::signal(SIGPIPE, SIG_IGN);
#endif
	Logger::handle().file_mode(config->file);
	Logger::handle().console_mode(config->console);
	Logger::handle().log_root(config->log_root);
	block_interrupts(true);
	Logger::handle().start("yirangmq-agent");
	block_interrupts(false);
	if (!config->rules.collisions.empty())
	{
		for (const auto& note : config->notes)
		{
			Logger::handle().write(LogTypes::Information, note);
		}
	}
	const auto result = config->command == Command::Ask ? ask(*config) : watch(*config);
	if (!result)
	{
		Logger::handle().write(LogTypes::Error, std::format("Agent failed: {}", result.error()));
	}
	Logger::handle().stop();
	return result ? 0 : 1;
}
