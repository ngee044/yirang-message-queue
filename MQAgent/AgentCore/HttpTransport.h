#pragma once
#include <expected>
#include <map>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

namespace Agent
{
using HttpHeaders = std::vector<std::pair<std::string, std::string>>;

struct HttpResponse
{
	long status = 0;
	// Implementations store header names in lower case so lookups such as "retry-after" are exact.
	std::map<std::string, std::string> headers;
	std::string body;
};

class IHttpTransport
{
public:
	virtual ~IHttpTransport(void) = default;
	virtual auto post(const std::string& url, const HttpHeaders& headers, const std::string& body, std::stop_token stop)
		-> std::expected<HttpResponse, std::string> = 0;
};
} // namespace Agent
