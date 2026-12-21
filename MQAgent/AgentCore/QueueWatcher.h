#pragma once
#include "AgentConfigurations.h"
#include "AgentEventQueue.h"
#include "ReportWriter.h"
#include "ThreadPool.h"
#include <functional>

namespace Agent
{
class QueueWatcher
{
public:
	QueueWatcher(std::shared_ptr<Thread::ThreadPool> pool, const AgentConfigurations& config, IMqClient& client,
				 AgentEventQueue& queue, IReportSink& sink, std::function<int64_t()> clock);
	auto start(void) -> Result;
	auto stop(void) -> void;
	auto wait_for_poll(void) -> void;
	auto wait_for_exit(void) -> bool;
	auto failed(void) const -> bool;

protected:
	auto queue_watcher_poll_job(void) -> Result;

private:
	auto push_poll(void) -> Result;
	auto poll(void) -> Result;
	auto wait_next_poll(std::chrono::milliseconds interval) -> void;
	std::shared_ptr<Thread::ThreadPool> pool_;
	const AgentConfigurations& config_;
	IMqClient& client_;
	AgentEventQueue& queue_;
	IReportSink& sink_;
	std::function<int64_t()> clock_;
	std::mutex mutex_, poll_mutex_;
	std::condition_variable cv_;
	std::atomic<bool> running_ = false, failed_ = false;
	std::optional<Snapshot> previous_;
	RuleState state_;
	int64_t cycles_ = 0;
};
} // namespace Agent
