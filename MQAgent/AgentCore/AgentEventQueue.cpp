#include "AgentEventQueue.h"
#include <algorithm>
#include <utility>

namespace Agent
{
EventDelivery::EventDelivery(EventDelivery&& other) noexcept
	: owner_(std::exchange(other.owner_, nullptr)), events_(std::move(other.events_))
{
}

EventDelivery::~EventDelivery(void)
{
	if (owner_)
	{
		owner_->finish(0);
	}
}

auto EventDelivery::events(void) const -> const std::vector<AgentEvent>&
{
	return events_;
}

auto EventDelivery::empty(void) const -> bool
{
	return events_.empty();
}

auto EventDelivery::commit(void) -> void
{
	if (owner_)
	{
		std::exchange(owner_, nullptr)->finish(events_.size());
	}
}

auto AgentEventQueue::enqueue(AgentEvent event) -> void
{
	std::lock_guard lock(mutex_);
	pending_.push_back(std::move(event));
	cv_.notify_all();
}

auto AgentEventQueue::wait_for_events(std::chrono::milliseconds interval) -> bool
{
	std::unique_lock lock(mutex_);
	return cv_.wait_for(lock, interval, [this] { return stopped_ || (!busy_ && !pending_.empty()); }) && !stopped_;
}

auto AgentEventQueue::wait_empty(std::chrono::milliseconds interval) -> bool
{
	std::unique_lock lock(mutex_);
	return cv_.wait_for(lock, interval, [this] { return pending_.empty(); });
}

auto AgentEventQueue::begin_dequeue(std::size_t max) -> EventDelivery
{
	std::lock_guard lock(mutex_);
	EventDelivery delivery;
	if (!busy_ && !stopped_ && !pending_.empty() && max)
	{
		// Reserve the prefix until commit so rollback needs no allocation.
		delivery.events_.assign(pending_.begin(), pending_.begin() + std::min(max, pending_.size()));
		delivery.owner_ = this;
		busy_ = true;
	}
	return delivery;
}

auto AgentEventQueue::finish(std::size_t committed) -> void
{
	std::lock_guard lock(mutex_);
	while (committed > 0)
	{
		pending_.pop_front();
		--committed;
	}
	busy_ = false;
	cv_.notify_all();
}

auto AgentEventQueue::shutdown(void) -> void
{
	std::lock_guard lock(mutex_);
	stopped_ = true;
	cv_.notify_all();
}
} // namespace Agent
