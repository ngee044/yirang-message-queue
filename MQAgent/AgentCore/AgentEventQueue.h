#pragma once
#include "DetectionRules.h"
#include <condition_variable>
#include <deque>

namespace Agent
{
class AgentEventQueue;

class EventDelivery
{
public:
	EventDelivery(void) = default;
	EventDelivery(EventDelivery&& other) noexcept;
	~EventDelivery(void);
	auto events(void) const -> const std::vector<AgentEvent>&;
	auto empty(void) const -> bool;
	auto commit(void) -> void;

private:
	friend class AgentEventQueue;
	AgentEventQueue* owner_ = nullptr;
	std::vector<AgentEvent> events_;
};

class AgentEventQueue
{
public:
	auto enqueue(AgentEvent event) -> void;
	auto wait_for_events(std::chrono::milliseconds interval) -> bool;
	auto begin_dequeue(std::size_t max) -> EventDelivery;
	auto shutdown(void) -> void;
	auto wait_empty(std::chrono::milliseconds interval) -> bool;

private:
	friend class EventDelivery;
	auto finish(std::size_t committed) -> void;
	std::mutex mutex_;
	std::condition_variable cv_;
	std::deque<AgentEvent> pending_;
	bool busy_ = false, stopped_ = false;
};
} // namespace Agent
