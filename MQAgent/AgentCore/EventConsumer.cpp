#include "EventConsumer.h"
#include "Job.h"
#include "Logger.h"
#include <format>
using namespace Utilities;

namespace Agent
{
namespace
{
auto summarize(const std::vector<AgentEvent>& events) -> std::string
{
	std::string summary;
	for (const auto& event : events)
	{
		const auto& payload = event.at("payload");
		std::string values;
		for (const auto& [key, value] : payload.items())
		{
			if (key == "newKeys")
			{
				continue;
			}
			values += std::format("{}{}={}", values.empty() ? "" : ", ", key, value.dump());
		}
		auto queue = event.at("queue");
		summary += std::format("{}{} {}: {}", summary.empty() ? "" : "; ", event.at("kind").get<std::string>(),
							   queue.is_null() ? "daemon" : queue.get<std::string>(), values);
	}
	return summary;
}
} // namespace

EventConsumer::EventConsumer(std::shared_ptr<Thread::ThreadPool> pool, AgentEventQueue& queue, IReportSink& sink,
							 std::chrono::milliseconds interval, std::size_t batch_size)
	: pool_(std::move(pool)), queue_(queue), sink_(sink), interval_(interval), batch_size_(batch_size)
{
}

auto EventConsumer::start(void) -> Result
{
	running_ = true;
	return pool_->push(std::make_shared<Thread::Job>(
		Thread::JobPriorities::LongTerm, [this]() -> Result { return event_consumer_job(); }, "event_consumer_job"));
}

auto EventConsumer::stop(void) -> void
{
	std::lock_guard lock(mutex_);
	running_ = false;
	queue_.shutdown();
	cv_.notify_all();
}

auto EventConsumer::consume_batch(void) -> Result
{
	auto delivery = queue_.begin_dequeue(batch_size_);
	if (delivery.empty())
	{
		return {};
	}
	const auto& events = delivery.events();
	auto result = sink_.report({{"type", "batch"},
								{"ts", MailboxIPC::current_time_ms()},
								{"mode", "rules"},
								{"events", events},
								{"summary", summarize(events)}});
	if (result)
	{
		delivery.commit();
	}
	return result;
}

auto EventConsumer::event_consumer_job(void) -> Result
{
	while (running_)
	{
		if (!queue_.wait_for_events(interval_))
		{
			continue;
		}
		if (auto result = consume_batch(); !result)
		{
			Logger::handle().write(LogTypes::Error, std::format("Batch failed: {}", result.error()));
			std::unique_lock lock(mutex_);
			cv_.wait_for(lock, interval_, [this] { return !running_; });
		}
	}
	return {};
}
} // namespace Agent
