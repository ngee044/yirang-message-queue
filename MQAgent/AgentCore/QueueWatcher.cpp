#include "QueueWatcher.h"
#include "Job.h"
#include "Logger.h"
#include <format>
using namespace Utilities;

namespace Agent
{
QueueWatcher::QueueWatcher(std::shared_ptr<Thread::ThreadPool> pool, const AgentConfigurations& config,
						   IMqClient& client, AgentEventQueue& queue, IReportSink& sink, std::function<int64_t()> clock)
	: pool_(std::move(pool)), config_(config), client_(client), queue_(queue), sink_(sink), clock_(std::move(clock))
{
}

auto QueueWatcher::start(void) -> Result
{
	running_ = true;
	return push_poll();
}

auto QueueWatcher::push_poll(void) -> Result
{
	return pool_->push(std::make_shared<Thread::Job>(
		Thread::JobPriorities::LongTerm, [this]() -> Result { return queue_watcher_poll_job(); },
		"queue_watcher_poll_job"));
}

auto QueueWatcher::stop(void) -> void
{
	std::lock_guard lock(mutex_);
	running_ = false;
	cv_.notify_all();
}

auto QueueWatcher::wait_for_poll(void) -> void
{
	// After stop, no new poll can pass the running check under this lock.
	std::lock_guard lock(poll_mutex_);
}

auto QueueWatcher::failed(void) const -> bool
{
	return failed_;
}

auto QueueWatcher::wait_for_exit(void) -> bool
{
	wait_next_poll(std::chrono::milliseconds(100));
	return !running_;
}

auto QueueWatcher::wait_next_poll(std::chrono::milliseconds interval) -> void
{
	std::unique_lock lock(mutex_);
	cv_.wait_for(lock, interval, [this] { return !running_; });
}

auto QueueWatcher::queue_watcher_poll_job(void) -> Result
{
	if (!running_)
	{
		return {};
	}
	Result result;
	try
	{
		std::lock_guard lock(poll_mutex_);
		if (running_)
		{
			result = poll();
		}
	}
	catch (const std::exception&)
	{
		result = std::unexpected("invalid polling response");
	}
	if (result && ++cycles_ == config_.max_cycles)
	{
		stop();
		return {};
	}
	if (result)
	{
		wait_next_poll(config_.interval);
		if (running_)
		{
			result = push_poll();
		}
		if (!running_)
		{
			return {};
		}
	}
	if (!result)
	{
		Logger::handle().write(LogTypes::Error, std::format("Polling failed: {}", result.error()));
		failed_ = true;
		stop();
	}
	return result;
}

auto QueueWatcher::poll(void) -> Result
{
	Snapshot sample;
	auto health = client_.call("health", Json::object());
	const bool unsent = health.error_code == "TRANSPORT";
	if (unsent && !previous_)
	{
		return std::unexpected(std::format("{} under {}", health.error_message, config_.ipc.root));
	}
	sample.reachable = health.ok;
	// After a good start a failed write may be transient, so it counts toward daemon.unreachable instead.
	sample.timeout = health.timeout || unsent;
	Json queues = Json::array();
	for (const auto& [name, threshold] : config_.rules.thresholds)
	{
		if (!running_)
		{
			return {};
		}

		if (health.ok)
		{
			auto status = client_.call("status", {{"queue", name}});
			if (status.ok)
			{
				auto& q = sample.queues[name];
				q.metrics = status.data.at("metrics");
				q.policy = status.data.value("policy", Json(nullptr));

				if (q.metrics.at("dlq") == 0)
				{
					q.keys.emplace();
				}
				else
				{
					auto dlq = client_.call("list_dlq", {{"queue", name}, {"limit", dlq_sample_limit}});
					if (dlq.ok)
					{
						q.keys.emplace();
						for (const auto& message : dlq.data.at("messages"))
						{
							q.keys->insert(message.at("messageKey").get<std::string>());
						}
					}
				}
			}
		}
		if (!previous_)
		{
			auto found = sample.queues.find(name);
			if (found == sample.queues.end())
			{
				queues.push_back({{"name", name}, {"registered", nullptr}, {"metrics", nullptr}, {"policy", nullptr}});
			}
			else
			{
				const auto& q = found->second;
				queues.push_back({{"name", name},
								  {"registered", !q.policy.is_null()},
								  {"metrics", q.metrics},
								  {"policy", q.policy}});
			}
		}
	}
	if (health.ok && running_)
	{
		sample.self = client_.counters();
		auto metrics = client_.call("metrics", Json::object());
		if (metrics.ok)
		{
			sample.daemon = std::move(metrics.data);
		}
	}
	sample.ts = clock_();
	if (!previous_)
	{
		auto result = sink_.report({{"type", "baseline"},
									{"ts", sample.ts},
									{"daemonReachable", sample.reachable},
									{"queues", queues},
									{"notes", config_.notes}});
		if (!result)
		{
			return result;
		}
	}
	for (auto& event : evaluate(previous_, sample, state_, config_.rules))
	{
		auto result = sink_.event(event);
		if (!result)
		{
			return result;
		}
		queue_.enqueue(std::move(event));
	}
	if (previous_)
	{
		// Keep the last observation of a queue that did not answer, so its next DLQ change is still seen.
		sample.queues.merge(previous_->queues);
	}
	previous_ = std::move(sample);
	return {};
}
} // namespace Agent
