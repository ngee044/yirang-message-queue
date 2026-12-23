#include "EventConsumer.h"
#include "Job.h"
#include "Logger.h"
#include <format>
using namespace Utilities;

namespace Agent
{
namespace
{
constexpr int64_t hour_ms = 3600 * 1000;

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

// Rules row; the LLM path falls back to exactly this shape.
auto rules_fields(const std::vector<AgentEvent>& events) -> Json
{
	return {{"mode", "rules"}, {"summary", summarize(events)}};
}

auto materialize(const std::vector<AgentEvent>& events) -> Json
{
	auto text = std::format("<external-events>\n{}\n</external-events>\n"
							"Diagnose these monitoring events with the available tools. "
							"Report likely causes and next operator actions.",
							Json(events).dump());
	return Json::array({{{"type", "text"}, {"text", std::move(text)}}});
}
} // namespace

auto rules_processor(void) -> BatchProcessor
{
	return [](const std::vector<AgentEvent>& events, std::stop_token) -> std::expected<Json, std::string>
	{ return rules_fields(events); };
}

CallBudget::CallBudget(int64_t per_hour, std::function<int64_t()> clock) : per_hour_(per_hour), clock_(std::move(clock))
{
}

auto CallBudget::try_acquire(void) -> bool
{
	const auto now = clock_();
	while (!calls_.empty() && now - calls_.front() >= hour_ms)
	{
		calls_.pop_front();
	}
	if (static_cast<int64_t>(calls_.size()) >= per_hour_)
	{
		return false;
	}
	calls_.push_back(now);
	return true;
}

auto llm_processor(AgentLoop& loop, CallBudget& budget) -> BatchProcessor
{
	return [&loop, &budget](const std::vector<AgentEvent>& events,
							std::stop_token stop) -> std::expected<Json, std::string>
	{
		Json fallback = rules_fields(events);
		if (stop.stop_requested())
		{
			fallback["llmError"] = "cancelled";
			return fallback;
		}
		if (!budget.try_acquire())
		{
			fallback["llmError"] = "hourly_limit";
			return fallback;
		}
		auto outcome = loop.run(materialize(events), "batch", stop);
		if (!outcome)
		{
			return std::unexpected(outcome.error());
		}
		if (!outcome->succeeded())
		{
			fallback["llmError"] = outcome->status;
			fallback["requestId"] = outcome->request_id;
			return fallback;
		}
		return Json{{"mode", "llm"},
					{"requestId", outcome->request_id},
					{"stopReason", outcome->stop_reason},
					{"assistantText", outcome->assistant_text}};
	};
}

EventConsumer::EventConsumer(std::shared_ptr<Thread::ThreadPool> pool, AgentEventQueue& queue, IReportSink& sink,
							 std::chrono::milliseconds interval, std::size_t batch_size, BatchProcessor processor)
	: pool_(std::move(pool)), queue_(queue), sink_(sink), interval_(interval), batch_size_(batch_size),
	  processor_(std::move(processor))
{
}

auto EventConsumer::start(void) -> Result
{
	running_ = true;
	return pool_->push(std::make_shared<Thread::Job>(
		Thread::JobPriorities::LongTerm, [this]() -> Result { return event_consumer_job(); }, "event_consumer_job"));
}

auto EventConsumer::cancel(void) -> void
{
	cancel_.request_stop();
}

auto EventConsumer::stop(void) -> void
{
	std::lock_guard lock(mutex_);
	running_ = false;
	cancel_.request_stop();
	queue_.shutdown();
	cv_.notify_all();
}

auto EventConsumer::failing(void) const -> bool
{
	return failing_;
}

auto EventConsumer::consume_batch(void) -> Result
{
	auto delivery = queue_.begin_dequeue(batch_size_);
	if (delivery.empty())
	{
		return {};
	}
	const auto& events = delivery.events();
	auto fields = processor_(events, cancel_.get_token());
	if (!fields)
	{
		return std::unexpected(fields.error());
	}
	Json row = {{"type", "batch"}, {"ts", MailboxIPC::current_time_ms()}, {"events", events}};
	row.update(*fields);
	auto result = sink_.report(std::move(row));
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
		auto result = consume_batch();
		failing_ = !result;
		if (!result)
		{
			Logger::handle().write(LogTypes::Error, std::format("Batch failed: {}", result.error()));
			std::unique_lock lock(mutex_);
			cv_.wait_for(lock, interval_, [this] { return !running_; });
		}
	}
	return {};
}
} // namespace Agent
