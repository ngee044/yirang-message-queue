#pragma once
#include "AgentEventQueue.h"
#include "AgentLoop.h"
#include "ReportWriter.h"
#include "ThreadPool.h"
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <stop_token>

namespace Agent
{
// Returns the batch row fields (mode, summary or assistantText, ...) for one dequeued batch.
using BatchProcessor = std::function<std::expected<Json, std::string>(const std::vector<AgentEvent>&, std::stop_token)>;

auto rules_processor(void) -> BatchProcessor;

class CallBudget
{
public:
	CallBudget(int64_t per_hour, std::function<int64_t()> clock);
	auto try_acquire(void) -> bool;

private:
	int64_t per_hour_;
	std::function<int64_t()> clock_;
	std::deque<int64_t> calls_;
};

auto llm_processor(AgentLoop& loop, CallBudget& budget) -> BatchProcessor;

class EventConsumer
{
public:
	EventConsumer(std::shared_ptr<Thread::ThreadPool> pool, AgentEventQueue& queue, IReportSink& sink,
				  std::chrono::milliseconds interval, std::size_t batch_size,
				  BatchProcessor processor = rules_processor());
	auto start(void) -> Result;
	auto cancel(void) -> void;
	auto stop(void) -> void;
	auto failing(void) const -> bool;

protected:
	auto event_consumer_job(void) -> Result;
	auto consume_batch(void) -> Result;

private:
	std::shared_ptr<Thread::ThreadPool> pool_;
	AgentEventQueue& queue_;
	IReportSink& sink_;
	std::chrono::milliseconds interval_;
	std::size_t batch_size_;
	BatchProcessor processor_;
	std::stop_source cancel_;
	std::atomic<bool> running_ = false, failing_ = false;
	std::mutex mutex_;
	std::condition_variable cv_;
};
} // namespace Agent
