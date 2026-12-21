#pragma once
#include "AgentEventQueue.h"
#include "ReportWriter.h"
#include "ThreadPool.h"

namespace Agent
{
class EventConsumer
{
public:
	EventConsumer(std::shared_ptr<Thread::ThreadPool> pool, AgentEventQueue& queue, IReportSink& sink,
				  std::chrono::milliseconds interval, std::size_t batch_size);
	auto start(void) -> Result;
	auto stop(void) -> void;

protected:
	auto event_consumer_job(void) -> Result;
	auto consume_batch(void) -> Result;

private:
	std::shared_ptr<Thread::ThreadPool> pool_;
	AgentEventQueue& queue_;
	IReportSink& sink_;
	std::chrono::milliseconds interval_;
	std::size_t batch_size_;
	std::atomic<bool> running_ = false;
	std::mutex mutex_;
	std::condition_variable cv_;
};
} // namespace Agent
