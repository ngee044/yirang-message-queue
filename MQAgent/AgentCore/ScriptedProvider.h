#pragma once
#include "LlmProvider.h"
#include <mutex>
#include <vector>

namespace Agent
{
class ScriptedProvider final : public ILlmProvider
{
public:
	explicit ScriptedProvider(std::vector<Json> responses);
	auto complete(const LlmRequest& request) -> std::expected<LlmResponse, ProviderError> override;
	auto requests(void) const -> std::vector<Json>;

private:
	mutable std::mutex mutex_;
	std::vector<Json> responses_;
	std::size_t next_ = 0;
	std::vector<Json> requests_;
};

auto load_script(const std::string& path) -> std::expected<std::vector<Json>, std::string>;
} // namespace Agent
