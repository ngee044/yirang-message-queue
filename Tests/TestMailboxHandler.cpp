#include "TestHelpers.h"
#include "MailboxHandler.h"
#include "QueueManager.h"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <chrono>
#include <csignal>
#include <ctime>
#include <deque>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <thread>

#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

using json = nlohmann::json;
namespace fs = std::filesystem;

// ---------------------------------------------------------------------------
// MockBackendAdapter for MailboxHandler tests
// ---------------------------------------------------------------------------
class MailboxMockBackend : public BackendAdapter
{
public:
	MailboxMockBackend(void) = default;
	~MailboxMockBackend(void) override = default;

	// -- Configurable behavior ------------------------------------------------

	struct EnqueueRecord
	{
		MessageEnvelope envelope;
	};

	struct AckRecord
	{
		LeaseToken lease;
	};

	struct NackRecord
	{
		LeaseToken lease;
		std::string reason;
		bool requeue = false;
		int32_t retry_limit = 0;
		bool dlq_enabled = false;
	};

	struct ExtendLeaseRecord
	{
		LeaseToken lease;
		int32_t visibility_timeout_sec = 0;
	};

	struct ReprocessRecord
	{
		std::string message_key;
		int32_t restart_ttl_sec = 0;
	};

	// Configurable return for lease_next
	LeaseResult next_lease_result = { false, std::nullopt, std::nullopt, std::nullopt };
	std::deque<LeaseResult> lease_results;

	// Configurable return for enqueue
	bool enqueue_should_succeed = true;
	std::string enqueue_error = "mock enqueue failure";

	// Configurable return for ack
	bool ack_should_succeed = true;

	// Configurable return for nack
	bool nack_should_succeed = true;

	// Configurable return for extend_lease
	bool extend_should_succeed = true;

	// Returned by ack, nack and extend_lease if it is set
	std::optional<std::string> settle_error;

	// Configurable return for reprocess_dlq
	bool reprocess_should_succeed = true;

	// Configurable metrics
	QueueMetrics configured_metrics;

	// Configurable DLQ messages
	std::vector<DlqMessageInfo> configured_dlq_messages;

	// -- Recorded calls -------------------------------------------------------

	auto get_enqueue_calls(void) -> std::vector<EnqueueRecord>
	{
		std::lock_guard<std::mutex> lock(mutex_);
		return enqueue_calls_;
	}

	auto get_ack_calls(void) -> std::vector<AckRecord>
	{
		std::lock_guard<std::mutex> lock(mutex_);
		return ack_calls_;
	}

	auto get_nack_calls(void) -> std::vector<NackRecord>
	{
		std::lock_guard<std::mutex> lock(mutex_);
		return nack_calls_;
	}

	auto get_extend_calls(void) -> std::vector<ExtendLeaseRecord>
	{
		std::lock_guard<std::mutex> lock(mutex_);
		return extend_calls_;
	}

	auto get_lease_visibilities(void) -> std::vector<int32_t>
	{
		std::lock_guard<std::mutex> lock(mutex_);
		return lease_visibilities_;
	}

	// The limit of each list_dlq_messages() and batch_lease_next()
	auto get_limits(void) -> std::vector<int32_t>
	{
		std::lock_guard<std::mutex> lock(mutex_);
		return limits_;
	}

	auto get_reprocess_calls(void) -> std::vector<ReprocessRecord>
	{
		std::lock_guard<std::mutex> lock(mutex_);
		return reprocess_calls_;
	}

	// -- BackendAdapter interface ---------------------------------------------

	auto open(const BackendConfig& /*config*/) -> std::tuple<bool, std::optional<std::string>> override
	{
		return { true, std::nullopt };
	}

	auto close(void) -> void override {}

	auto enqueue(const MessageEnvelope& message) -> std::tuple<bool, std::optional<std::string>> override
	{
		std::lock_guard<std::mutex> lock(mutex_);
		enqueue_calls_.push_back({ message });
		if (enqueue_should_succeed)
		{
			return { true, std::nullopt };
		}
		return { false, enqueue_error };
	}

	auto lease_next(const std::string& /*queue*/, const std::string& /*consumer_id*/, const int32_t& visibility_timeout_sec)
		-> LeaseResult override
	{
		std::lock_guard<std::mutex> lock(mutex_);
		lease_visibilities_.push_back(visibility_timeout_sec);
		if (!lease_results.empty())
		{
			auto result = lease_results.front();
			lease_results.pop_front();
			return result;
		}
		return next_lease_result;
	}

	auto ack(const LeaseToken& lease) -> std::tuple<bool, std::optional<std::string>> override
	{
		std::lock_guard<std::mutex> lock(mutex_);
		ack_calls_.push_back({ lease });
		if (settle_error.has_value())
		{
			return { false, settle_error };
		}
		if (ack_should_succeed)
		{
			return { true, std::nullopt };
		}
		return { false, "mock ack failure" };
	}

	auto nack(const LeaseToken& lease, const std::string& reason, const bool& requeue, int32_t retry_limit = -1, bool dlq_enabled = true)
		-> std::tuple<bool, std::optional<std::string>> override
	{
		std::lock_guard<std::mutex> lock(mutex_);
		nack_calls_.push_back({ lease, reason, requeue, retry_limit, dlq_enabled });
		if (settle_error.has_value())
		{
			return { false, settle_error };
		}
		if (nack_should_succeed)
		{
			return { true, std::nullopt };
		}
		return { false, "mock nack failure" };
	}

	auto extend_lease(const LeaseToken& lease, const int32_t& visibility_timeout_sec)
		-> std::tuple<bool, std::optional<std::string>> override
	{
		std::lock_guard<std::mutex> lock(mutex_);
		extend_calls_.push_back({ lease, visibility_timeout_sec });
		if (settle_error.has_value())
		{
			return { false, settle_error };
		}
		if (extend_should_succeed)
		{
			return { true, std::nullopt };
		}
		return { false, "mock extend failure" };
	}

	auto load_policy(const std::string& /*queue*/)
		-> std::tuple<std::optional<QueuePolicy>, std::optional<std::string>> override
	{
		return { std::nullopt, std::nullopt };
	}

	auto save_policy(const std::string& /*queue*/, const QueuePolicy& /*policy*/)
		-> std::tuple<bool, std::optional<std::string>> override
	{
		return { true, std::nullopt };
	}

	auto metrics(const std::string& /*queue*/)
		-> std::tuple<QueueMetrics, std::optional<std::string>> override
	{
		return { configured_metrics, std::nullopt };
	}

	auto recover_expired_leases(void)
		-> std::tuple<int32_t, std::optional<std::string>> override
	{
		return { 0, std::nullopt };
	}

	auto process_delayed_messages(void)
		-> std::tuple<int32_t, std::optional<std::string>> override
	{
		return { 0, std::nullopt };
	}

	auto get_expired_inflight_messages(void)
		-> std::tuple<std::vector<ExpiredLeaseInfo>, std::optional<std::string>> override
	{
		return { std::vector<ExpiredLeaseInfo>{}, std::nullopt };
	}

	auto delay_message(const std::string& /*message_key*/, int64_t /*delay_ms*/)
		-> std::tuple<bool, std::optional<std::string>> override
	{
		return { true, std::nullopt };
	}

	auto move_to_dlq(const std::string& /*message_key*/, const std::string& /*reason*/)
		-> std::tuple<bool, std::optional<std::string>> override
	{
		return { true, std::nullopt };
	}

	auto batch_lease_next(const std::string& queue, const std::string& consumer_id, const int32_t& visibility_timeout_sec, int32_t max_messages)
		-> std::tuple<std::vector<LeaseResult>, std::optional<std::string>> override
	{
		{
			std::lock_guard<std::mutex> lock(mutex_);
			limits_.push_back(max_messages);
		}
		return BackendAdapter::batch_lease_next(queue, consumer_id, visibility_timeout_sec, max_messages);
	}

	auto list_dlq_messages(const std::string& /*queue*/, int32_t limit)
		-> std::tuple<std::vector<DlqMessageInfo>, std::optional<std::string>> override
	{
		std::lock_guard<std::mutex> lock(mutex_);
		limits_.push_back(limit);
		return { configured_dlq_messages, std::nullopt };
	}

	auto reprocess_dlq_message(const std::string& message_key, int32_t restart_ttl_sec = -1)
		-> std::tuple<bool, std::optional<std::string>> override
	{
		std::lock_guard<std::mutex> lock(mutex_);
		reprocess_calls_.push_back({ message_key, restart_ttl_sec });
		if (reprocess_should_succeed)
		{
			return { true, std::nullopt };
		}
		return { false, "mock reprocess failure" };
	}

	auto purge_expired_messages(void)
		-> std::tuple<int32_t, std::optional<std::string>> override
	{
		return { 0, std::nullopt };
	}

private:
	mutable std::mutex mutex_;
	std::vector<EnqueueRecord> enqueue_calls_;
	std::vector<AckRecord> ack_calls_;
	std::vector<NackRecord> nack_calls_;
	std::vector<ExtendLeaseRecord> extend_calls_;
	std::vector<int32_t> lease_visibilities_;
	std::vector<int32_t> limits_;
	std::vector<ReprocessRecord> reprocess_calls_;
};

// ---------------------------------------------------------------------------
// Test fixture
// ---------------------------------------------------------------------------
class MailboxHandlerTest : public ::testing::Test
{
protected:
	std::unique_ptr<TempDir> temp_dir_;
	std::shared_ptr<MailboxMockBackend> mock_backend_;
	std::shared_ptr<QueueManager> queue_manager_;
	std::unique_ptr<MailboxHandler> handler_;
	MailboxConfig config_;

	void SetUp(void) override
	{
		init_test_logger();

		temp_dir_ = std::make_unique<TempDir>("mailbox_handler_test_");

		config_.root = temp_dir_->path() + "/ipc";
		config_.requests_dir = "requests";
		config_.processing_dir = "processing";
		config_.responses_dir = "responses";
		config_.dead_dir = "dead";
		config_.stale_timeout_ms = 30000;
		config_.poll_interval_ms = 50;
		config_.use_folder_watcher = false;  // Use polling mode for reliable tests

		mock_backend_ = std::make_shared<MailboxMockBackend>();

		QueueManagerConfig qm_config;
		qm_config.lease_sweep_interval_ms = 50;
		qm_config.retry_sweep_interval_ms = 50;
		queue_manager_ = std::make_shared<QueueManager>(mock_backend_, qm_config);

		handler_ = std::make_unique<MailboxHandler>(mock_backend_, queue_manager_, config_);
	}

	void TearDown(void) override
	{
		if (handler_)
		{
			handler_->stop();
			handler_.reset();
		}
		queue_manager_.reset();
		mock_backend_.reset();

		// Brief delay to let FolderWatcher fully stop
		std::this_thread::sleep_for(std::chrono::milliseconds(100));

		temp_dir_.reset();
	}

	// Write a request JSON file to the requests directory
	auto write_request(const json& request_json) -> std::string
	{
		auto request_id = request_json.value("requestId", "unknown");
		auto filename = std::format("{}.json", request_id);
		auto request_dir = config_.root + "/" + config_.requests_dir;

		fs::create_directories(request_dir);

		auto file_path = request_dir + "/" + filename;
		auto temp_path = file_path + ".tmp";

		std::ofstream file(temp_path);
		file << request_json.dump(2);
		file.flush();
		file.close();

		// Atomic rename to trigger FolderWatcher
		fs::rename(temp_path, file_path);

		return file_path;
	}

	// Wait for a response file to appear and return its contents
	auto wait_for_response(const std::string& client_id, const std::string& request_id, int timeout_ms = 5000) -> std::optional<json>
	{
		auto response_path = std::format("{}/{}/{}/{}.json",
			config_.root, config_.responses_dir, client_id, request_id);

		auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);

		while (std::chrono::steady_clock::now() < deadline)
		{
			std::error_code ec;
			if (fs::exists(response_path, ec) && fs::file_size(response_path, ec) > 0)
			{
				// Brief delay to ensure file is fully written
				std::this_thread::sleep_for(std::chrono::milliseconds(20));

				std::ifstream file(response_path);
				if (file.is_open())
				{
					std::string content((std::istreambuf_iterator<char>(file)),
						std::istreambuf_iterator<char>());
					file.close();

					try
					{
						return json::parse(content);
					}
					catch (...)
					{
						// File may not be fully written yet
					}
				}
			}

			std::this_thread::sleep_for(std::chrono::milliseconds(50));
		}

		return std::nullopt;
	}

	// Helper: build a standard request JSON
	auto make_request_json(
		const std::string& request_id,
		const std::string& client_id,
		const std::string& command,
		const json& payload = json::object()
	) -> json
	{
		json request;
		request["requestId"] = request_id;
		request["clientId"] = client_id;
		request["command"] = command;
		request["timestampMs"] = std::chrono::duration_cast<std::chrono::milliseconds>(
			std::chrono::system_clock::now().time_since_epoch()
		).count();
		request["payload"] = payload;
		return request;
	}

	auto now_ms(void) -> int64_t
	{
		return std::chrono::duration_cast<std::chrono::milliseconds>(
			std::chrono::system_clock::now().time_since_epoch()
		).count();
	}
};

// ---------------------------------------------------------------------------
// Lifecycle tests
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, StartCreatesDirectories)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok) << "start failed: " << err.value_or("unknown");

	EXPECT_TRUE(fs::exists(config_.root + "/requests"));
	EXPECT_TRUE(fs::exists(config_.root + "/processing"));
	EXPECT_TRUE(fs::exists(config_.root + "/responses"));
	EXPECT_TRUE(fs::exists(config_.root + "/dead"));
}

// TC-MBX-36: create_directories() returns false without an error if another program makes the folder first. On macOS a
// slash at the end of the path does the same. On Linux it does not, so there this test also passed before the fix.
TEST_F(MailboxHandlerTest, StartAcceptsFolderNameWithSlash)
{
	config_.requests_dir = "requests/";
	handler_ = std::make_unique<MailboxHandler>(mock_backend_, queue_manager_, config_);

	auto [ok, err] = handler_->start();
	EXPECT_TRUE(ok) << err.value_or("");
	EXPECT_TRUE(fs::is_directory(config_.root + "/requests"));
}

TEST_F(MailboxHandlerTest, StartSetsRunning)
{
	EXPECT_FALSE(handler_->is_running());

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);
	EXPECT_TRUE(handler_->is_running());

	handler_->stop();
	EXPECT_FALSE(handler_->is_running());
}

TEST_F(MailboxHandlerTest, DoubleStartFails)
{
	auto [ok1, err1] = handler_->start();
	ASSERT_TRUE(ok1);

	auto [ok2, err2] = handler_->start();
	EXPECT_FALSE(ok2);
	EXPECT_TRUE(err2.has_value());
	EXPECT_EQ(err2.value(), "already running");
}

TEST_F(MailboxHandlerTest, StopWithoutStartIsSafe)
{
	EXPECT_NO_THROW(handler_->stop());
}

// ---------------------------------------------------------------------------
// Health command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, HealthCommand)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	auto req = make_request_json("req-health-1", "client-1", "health");
	write_request(req);

	auto response = wait_for_response("client-1", "req-health-1");
	ASSERT_TRUE(response.has_value()) << "No response received for health command";

	EXPECT_EQ((*response)["requestId"], "req-health-1");
	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["data"]["status"], "ok");
	EXPECT_TRUE((*response)["data"].contains("timestamp"));
}

// ---------------------------------------------------------------------------
// Publish command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, PublishCommand)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "telemetry";
	payload["message"] = R"({"temp":36.5})";
	payload["priority"] = 5;

	auto req = make_request_json("req-pub-1", "client-1", "publish", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-pub-1");
	ASSERT_TRUE(response.has_value()) << "No response received for publish command";

	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_TRUE((*response)["data"].contains("messageId"));
	EXPECT_TRUE((*response)["data"].contains("messageKey"));

	// Verify backend received the enqueue call
	auto calls = mock_backend_->get_enqueue_calls();
	ASSERT_GE(calls.size(), 1u);
	EXPECT_EQ(calls[0].envelope.queue, "telemetry");
	EXPECT_EQ(calls[0].envelope.priority, 5);
}

TEST_F(MailboxHandlerTest, PublishMissingQueueReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["message"] = R"({"temp":36.5})";
	// No "queue" field

	auto req = make_request_json("req-pub-2", "client-1", "publish", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-pub-2");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
}

TEST_F(MailboxHandlerTest, PublishWithTargetConsumerId)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "direct-queue";
	payload["message"] = R"({"data":"targeted"})";
	payload["targetConsumerId"] = "worker-42";

	auto req = make_request_json("req-pub-3", "client-1", "publish", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-pub-3");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());

	auto calls = mock_backend_->get_enqueue_calls();
	ASSERT_GE(calls.size(), 1u);
	EXPECT_EQ(calls[0].envelope.target_consumer_id, "worker-42");
}

TEST_F(MailboxHandlerTest, PublishEnqueueFailureReturnsError)
{
	mock_backend_->enqueue_should_succeed = false;

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "fail-queue";
	payload["message"] = R"({"data":"test"})";

	auto req = make_request_json("req-pub-4", "client-1", "publish", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-pub-4");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INTERNAL_ERROR");
}

// TC-MBX-42
TEST_F(MailboxHandlerTest, FullQueueHasItsOwnErrorCode)
{
	mock_backend_->enqueue_should_succeed = false;
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	const json payload = { { "queue", "full" }, { "messages", json::array({ { { "message", 1 } }, { { "message", 2 } } }) } };
	for (const auto& [name, error, code] : {
		std::tuple{ "full", std::format("{}: no room", queue_full), "ERR_QUEUE_FULL" },
		std::tuple{ "failed", std::string("write failed: No space left on device"), "ERR_INTERNAL_ERROR" } })
	{
		mock_backend_->enqueue_error = error;
		for (const auto& [command, prefix] : { std::pair{ "publish", "" }, std::pair{ "batch_publish", "batch enqueue persisted 0 of 2 messages: " } })
		{
			const auto request_id = std::format("{}-{}", command, name);
			write_request(make_request_json(request_id, "client-1", command, payload));
			const auto response = wait_for_response("client-1", request_id);
			ASSERT_TRUE(response.has_value()) << request_id;
			EXPECT_EQ((*response)["error"], json({ { "code", code }, { "message", prefix + error } })) << request_id;
		}
	}
}

// ---------------------------------------------------------------------------
// Publish with schema validation
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, PublishSchemaValidationSuccess)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	// Register schema requiring "temp" field
	MessageSchema schema;
	schema.name = "telemetry-schema";
	schema.description = "Requires temp field";
	schema.rules = { MessageValidator::required("temp"), MessageValidator::type_number("temp") };
	handler_->register_schema("validated-queue", schema);

	json payload;
	payload["queue"] = "validated-queue";
	payload["message"] = R"({"temp":36.5})";

	auto req = make_request_json("req-valid-1", "client-1", "publish", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-valid-1");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());
}

TEST_F(MailboxHandlerTest, PublishSchemaValidationFailure)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	MessageSchema schema;
	schema.name = "strict-schema";
	schema.description = "Requires temp field";
	schema.rules = { MessageValidator::required("temp") };
	handler_->register_schema("strict-queue", schema);

	json payload;
	payload["queue"] = "strict-queue";
	payload["message"] = R"({"humidity":50})";

	auto req = make_request_json("req-valid-2", "client-1", "publish", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-valid-2");
	ASSERT_TRUE(response.has_value());
	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_VALIDATION_FAILED");
}

TEST_F(MailboxHandlerTest, PublishNonJsonKoreanTextReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	MessageSchema schema;
	schema.name = "strict-schema";
	schema.rules = { MessageValidator::required("temp") };
	handler_->register_schema("strict-queue", schema);

	json payload;
	payload["queue"] = "strict-queue";
	payload["message"] = "한글";

	write_request(make_request_json("req-valid-3", "client-1", "publish", payload));

	// The validation error quotes part of the first character, which is not valid UTF-8.
	auto response = wait_for_response("client-1", "req-valid-3");
	ASSERT_TRUE(response.has_value());
	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_VALIDATION_FAILED");
}

TEST_F(MailboxHandlerTest, UnregisterSchemaAllowsAnyMessage)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	MessageSchema schema;
	schema.name = "temp-schema";
	schema.description = "Temporary";
	schema.rules = { MessageValidator::required("temp") };
	handler_->register_schema("temp-queue", schema);
	handler_->unregister_schema("temp-queue");

	json payload;
	payload["queue"] = "temp-queue";
	payload["message"] = R"({"humidity":50})";

	auto req = make_request_json("req-unreg-1", "client-1", "publish", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-unreg-1");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());
}

// ---------------------------------------------------------------------------
// ConsumeNext command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, ConsumeNextWithMessage)
{
	// Configure mock to return a leased message
	MessageEnvelope msg;
	msg.message_id = "msg-001";
	msg.key = "msg:test-q:msg-001";
	msg.queue = "test-q";
	msg.payload_json = R"({"sensor":"temp"})";
	msg.attributes_json = "{}";
	msg.priority = 3;
	msg.attempt = 0;
	msg.created_at_ms = now_ms();

	LeaseToken lease;
	lease.lease_id = "lease-001";
	lease.message_key = "msg:test-q:msg-001";
	lease.consumer_id = "worker-01";
	lease.lease_until_ms = now_ms() + 30000;

	mock_backend_->next_lease_result = { true, msg, lease, std::nullopt };

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "test-q";
	payload["consumerId"] = "worker-01";
	payload["visibilityTimeoutSec"] = 30;

	auto req = make_request_json("req-consume-1", "client-1", "consume_next", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-consume-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["data"]["message"]["messageId"], "msg-001");
	EXPECT_EQ((*response)["data"]["message"]["queue"], "test-q");
	EXPECT_EQ((*response)["data"]["lease"]["leaseId"], "lease-001");
	EXPECT_EQ((*response)["data"]["lease"]["consumerId"], "worker-01");
}

TEST_F(MailboxHandlerTest, ConsumeNextEmptyQueue)
{
	// Default mock returns no lease
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "empty-q";
	payload["consumerId"] = "worker-01";

	auto req = make_request_json("req-consume-2", "client-1", "consume_next", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-consume-2");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_TRUE((*response)["data"]["message"].is_null());
}

TEST_F(MailboxHandlerTest, ConsumeNextMissingQueueReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["consumerId"] = "worker-01";
	// No "queue" field

	auto req = make_request_json("req-consume-3", "client-1", "consume", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-consume-3");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
}

// ---------------------------------------------------------------------------
// Ack command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, AckCommand)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["leaseId"] = "lease-001";
	payload["messageKey"] = "msg:test-q:msg-001";
	payload["consumerId"] = "worker-01";

	auto req = make_request_json("req-ack-1", "client-1", "ack", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-ack-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());

	auto calls = mock_backend_->get_ack_calls();
	ASSERT_GE(calls.size(), 1u);
	EXPECT_EQ(calls[0].lease.lease_id, "lease-001");
	EXPECT_EQ(calls[0].lease.message_key, "msg:test-q:msg-001");
	EXPECT_EQ(calls[0].lease.consumer_id, "worker-01");
}

TEST_F(MailboxHandlerTest, AckMissingMessageKeyReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["leaseId"] = "lease-001";
	// No "messageKey"

	auto req = make_request_json("req-ack-2", "client-1", "ack", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-ack-2");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
}

TEST_F(MailboxHandlerTest, AckBackendFailureReturnsError)
{
	mock_backend_->ack_should_succeed = false;

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["leaseId"] = "lease-001";
	payload["messageKey"] = "msg:test-q:msg-001";

	auto req = make_request_json("req-ack-3", "client-1", "ack", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-ack-3");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INTERNAL_ERROR");
}

// ---------------------------------------------------------------------------
// Nack command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, NackWithRequeue)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["leaseId"] = "lease-002";
	payload["messageKey"] = "msg:test-q:msg-002";
	payload["consumerId"] = "worker-01";
	payload["reason"] = "transient error";
	payload["requeue"] = true;

	auto req = make_request_json("req-nack-1", "client-1", "nack", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-nack-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());

	auto calls = mock_backend_->get_nack_calls();
	ASSERT_GE(calls.size(), 1u);
	EXPECT_EQ(calls[0].lease.message_key, "msg:test-q:msg-002");
	EXPECT_EQ(calls[0].reason, "transient error");
	EXPECT_TRUE(calls[0].requeue);
	// Ownership fencing depends on this reaching the backend. (D-55)
	EXPECT_EQ(calls[0].lease.consumer_id, "worker-01");
}

TEST_F(MailboxHandlerTest, NackWithoutRequeue)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["leaseId"] = "lease-003";
	payload["messageKey"] = "msg:test-q:msg-003";
	payload["reason"] = "permanent failure";
	payload["requeue"] = false;

	auto req = make_request_json("req-nack-2", "client-1", "nack", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-nack-2");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());

	auto calls = mock_backend_->get_nack_calls();
	ASSERT_GE(calls.size(), 1u);
	EXPECT_FALSE(calls[0].requeue);
}

// TC-MBX-38
TEST_F(MailboxHandlerTest, NackFollowsThePolicyOfTheQueue)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	QueuePolicy policy;
	policy.retry.limit = 3;
	policy.dlq.enabled = true;
	queue_manager_->register_queue("dlq", policy);
	policy.dlq.enabled = false;
	queue_manager_->register_queue("no-dlq", policy);

	for (const auto& [queue, retry_limit, dlq_enabled] : { std::tuple{ "dlq", 3, true }, std::tuple{ "no-dlq", 3, false }, std::tuple{ "other", 5, true } })
	{
		write_request(make_request_json(queue, "client-1", "nack", { { "messageKey", std::format("msg:{}:id", queue) }, { "requeue", true } }));
		ASSERT_TRUE(wait_for_response("client-1", queue).has_value()) << queue;
		const auto call = mock_backend_->get_nack_calls().back();
		EXPECT_EQ(call.retry_limit, retry_limit) << queue;
		EXPECT_EQ(call.dlq_enabled, dlq_enabled) << queue;
	}
}

TEST_F(MailboxHandlerTest, NackMissingMessageKeyReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["reason"] = "some error";
	// No "messageKey"

	auto req = make_request_json("req-nack-3", "client-1", "nack", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-nack-3");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
}

// ---------------------------------------------------------------------------
// ExtendLease command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, ExtendLeaseCommand)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["leaseId"] = "lease-004";
	payload["messageKey"] = "msg:test-q:msg-004";
	payload["consumerId"] = "worker-01";
	payload["visibilityTimeoutSec"] = 120;

	auto req = make_request_json("req-extend-1", "client-1", "extend_lease", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-extend-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());

	auto calls = mock_backend_->get_extend_calls();
	ASSERT_GE(calls.size(), 1u);
	EXPECT_EQ(calls[0].lease.lease_id, "lease-004");
	EXPECT_EQ(calls[0].lease.message_key, "msg:test-q:msg-004");
	EXPECT_EQ(calls[0].visibility_timeout_sec, 120);
	// Ownership fencing depends on this reaching the backend. (D-55)
	EXPECT_EQ(calls[0].lease.consumer_id, "worker-01");
}

// TC-MBX-39
TEST_F(MailboxHandlerTest, VisibilityTimeoutLeftOutComesFromTheConfiguration)
{
	config_.visibility_timeout_sec = 75;
	handler_ = std::make_unique<MailboxHandler>(mock_backend_, queue_manager_, config_);
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	QueuePolicy policy;
	policy.visibility_timeout_sec = 45;
	queue_manager_->register_queue("registered", policy);

	for (const std::string command : { "consume_next", "extend_lease", "batchConsume" })
	{
		for (const auto& [queue, requested, expected] : {
			std::tuple{ "registered", 0, 45 },
			std::tuple{ "registered", 600, 600 },
			std::tuple{ "other", 0, 75 },
			std::tuple{ "other", 600, 600 } })
		{
			const auto name = std::format("{}-{}-{}", command, queue, requested);
			json payload = { { "queue", queue }, { "messageKey", std::format("msg:{}:id", queue) } };
			if (requested > 0)
			{
				payload["visibilityTimeoutSec"] = requested;
			}
			write_request(make_request_json(name, "client-1", command, payload));
			const auto response = wait_for_response("client-1", name);
			ASSERT_TRUE(response.has_value()) << name;
			ASSERT_TRUE((*response)["ok"].get<bool>()) << name;
			const auto used = command == "extend_lease" ? mock_backend_->get_extend_calls().back().visibility_timeout_sec
														: mock_backend_->get_lease_visibilities().back();
			EXPECT_EQ(used, expected) << name;
		}
	}
}

// TC-MBX-41
TEST_F(MailboxHandlerTest, RefusedLeaseHasItsOwnErrorCode)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	const json payload = { { "messageKey", "msg:test-q:id" }, { "leaseId", "lease" } };
	for (const std::string command : { "ack", "nack", "extend_lease" })
	{
		mock_backend_->settle_error = lease_not_held;
		write_request(make_request_json(command + "-refused", "client-1", command, payload));
		auto response = wait_for_response("client-1", command + "-refused");
		ASSERT_TRUE(response.has_value()) << command;
		EXPECT_EQ((*response)["error"]["code"], "ERR_LEASE_MISMATCH") << command;
		EXPECT_EQ((*response)["error"]["message"], command + " rejected: lease not held, already expired, or held by another consumer");

		mock_backend_->settle_error = "database is locked";
		write_request(make_request_json(command + "-failed", "client-1", command, payload));
		response = wait_for_response("client-1", command + "-failed");
		ASSERT_TRUE(response.has_value()) << command;
		EXPECT_EQ((*response)["error"]["code"], "ERR_INTERNAL_ERROR") << command;
		EXPECT_EQ((*response)["error"]["message"], "database is locked") << command;
	}
}

TEST_F(MailboxHandlerTest, ExtendLeaseMissingMessageKeyReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["leaseId"] = "lease-004";
	// No "messageKey"

	auto req = make_request_json("req-extend-2", "client-1", "extendLease", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-extend-2");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
}

// ---------------------------------------------------------------------------
// Status command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, StatusCommand)
{
	// Configure mock metrics
	mock_backend_->configured_metrics.ready = 10;
	mock_backend_->configured_metrics.inflight = 3;
	mock_backend_->configured_metrics.delayed = 2;
	mock_backend_->configured_metrics.dlq = 1;

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "status-q";

	auto req = make_request_json("req-status-1", "client-1", "status", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-status-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["data"]["queue"], "status-q");
	EXPECT_EQ((*response)["data"]["metrics"]["ready"], 10);
	EXPECT_EQ((*response)["data"]["metrics"]["inflight"], 3);
	EXPECT_EQ((*response)["data"]["metrics"]["delayed"], 2);
	EXPECT_EQ((*response)["data"]["metrics"]["dlq"], 1);
}

TEST_F(MailboxHandlerTest, StatusMissingQueueReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	// No "queue"

	auto req = make_request_json("req-status-2", "client-1", "status", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-status-2");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
}

// ---------------------------------------------------------------------------
// Metrics command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, MetricsCommand)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	auto req = make_request_json("req-metrics-1", "client-1", "metrics");
	write_request(req);

	auto response = wait_for_response("client-1", "req-metrics-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_TRUE((*response)["data"].contains("timestamp"));
	EXPECT_TRUE((*response)["data"].contains("uptimeMs"));
	EXPECT_TRUE((*response)["data"].contains("requests"));
	EXPECT_TRUE((*response)["data"].contains("commands"));
	EXPECT_TRUE((*response)["data"].contains("errors"));
	EXPECT_TRUE((*response)["data"].contains("timing"));
}

// ---------------------------------------------------------------------------
// ListDlq command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, ListDlqCommand)
{
	DlqMessageInfo dlq_msg;
	dlq_msg.message_key = "msg:dlq-q:msg-dead-001";
	dlq_msg.queue = "dlq-q";
	dlq_msg.reason = "max retries exceeded";
	dlq_msg.dlq_at_ms = now_ms();
	dlq_msg.attempt = 5;

	mock_backend_->configured_dlq_messages = { dlq_msg };

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "dlq-q";
	payload["limit"] = 50;

	auto req = make_request_json("req-dlq-1", "client-1", "list_dlq", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-dlq-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["data"]["queue"], "dlq-q");
	EXPECT_EQ((*response)["data"]["count"], 1);
	ASSERT_EQ((*response)["data"]["messages"].size(), 1u);
	EXPECT_EQ((*response)["data"]["messages"][0]["messageKey"], "msg:dlq-q:msg-dead-001");
	EXPECT_EQ((*response)["data"]["messages"][0]["reason"], "max retries exceeded");
}

TEST_F(MailboxHandlerTest, ListDlqMissingQueueReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	// No "queue"

	auto req = make_request_json("req-dlq-2", "client-1", "dlq", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-dlq-2");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
}

// ---------------------------------------------------------------------------
// ReprocessDlq command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, ReprocessDlqCommand)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["messageKey"] = "msg:orders:msg-dead-001";

	auto req = make_request_json("req-reprocess-1", "client-1", "reprocess_dlq", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-reprocess-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["data"]["messageKey"], "msg:orders:msg-dead-001");
	EXPECT_TRUE((*response)["data"]["reprocessed"].get<bool>());

	auto calls = mock_backend_->get_reprocess_calls();
	ASSERT_GE(calls.size(), 1u);
	EXPECT_EQ(calls[0].message_key, "msg:orders:msg-dead-001");
}

// TC-MBX-37
TEST_F(MailboxHandlerTest, ReprocessDlqFollowsThePolicyForTheTtl)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	QueuePolicy policy;
	policy.ttl_sec = 60;
	queue_manager_->register_queue("restarted", policy);
	policy.dlq.restart_ttl_on_reprocess = false;
	queue_manager_->register_queue("kept", policy);
	policy.ttl_sec = 0;
	policy.dlq.restart_ttl_on_reprocess = true;
	queue_manager_->register_queue("unlimited", policy);

	// A queue that is not registered publishes without a TTL as well.
	for (const auto& [queue, restart_ttl_sec] : { std::pair{ "restarted", 60 }, std::pair{ "kept", -1 }, std::pair{ "unlimited", 0 }, std::pair{ "other", 0 } })
	{
		const auto message_key = std::format("msg:{}:id", queue);
		write_request(make_request_json(queue, "client-1", "reprocess_dlq", { { "messageKey", message_key } }));
		ASSERT_TRUE(wait_for_response("client-1", queue).has_value()) << queue;
		const auto call = mock_backend_->get_reprocess_calls().back();
		EXPECT_EQ(call.message_key, message_key);
		EXPECT_EQ(call.restart_ttl_sec, restart_ttl_sec) << queue;
	}
}

TEST_F(MailboxHandlerTest, ReprocessDlqMissingKeyReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	// No "messageKey"

	auto req = make_request_json("req-reprocess-2", "client-1", "reprocess", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-reprocess-2");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
}

TEST_F(MailboxHandlerTest, ReprocessDlqBackendFailure)
{
	mock_backend_->reprocess_should_succeed = false;

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["messageKey"] = "msg:orders:msg-not-found";

	auto req = make_request_json("req-reprocess-3", "client-1", "reprocess_dlq", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-reprocess-3");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_DLQ_NOT_FOUND");
}

// ---------------------------------------------------------------------------
// Unknown command
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, UnknownCommandReturnsError)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	auto req = make_request_json("req-unknown-1", "client-1", "invalid_command");
	write_request(req);

	auto response = wait_for_response("client-1", "req-unknown-1");
	ASSERT_TRUE(response.has_value());

	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_UNKNOWN_COMMAND");
}

// ---------------------------------------------------------------------------
// Invalid request (malformed JSON)
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, MalformedJsonGoesToDead)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	// Write malformed JSON directly to requests dir
	auto request_dir = config_.root + "/requests";
	auto file_path = request_dir + "/bad-request.json";
	auto temp_path = file_path + ".tmp";

	std::ofstream file(temp_path);
	file << "{ this is not valid json }}}";
	file.flush();
	file.close();
	fs::rename(temp_path, file_path);

	// Wait for it to be processed
	std::this_thread::sleep_for(std::chrono::milliseconds(500));

	// The file should be moved to dead directory
	auto dead_dir = config_.root + "/dead";
	bool found_in_dead = false;
	std::error_code ec;
	if (fs::exists(dead_dir, ec))
	{
		for (const auto& entry : fs::directory_iterator(dead_dir, ec))
		{
			if (entry.path().filename() == "bad-request.json")
			{
				found_in_dead = true;
				break;
			}
		}
	}
	EXPECT_TRUE(found_in_dead) << "Malformed request should be moved to dead directory";
}

TEST_F(MailboxHandlerTest, InvalidUtf8GoesToDeadWithReason)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	auto file_path = config_.root + "/requests/bad-utf8.json";
	std::ofstream file(file_path + ".tmp");
	file << "{\"requestId\": \"\xff\"}";
	file.close();
	fs::rename(file_path + ".tmp", file_path);

	// Files are taken in name order, so this answer means the worker outlived the bad request.
	write_request(make_request_json("req-after-bad-utf8", "client-1", "health"));
	ASSERT_TRUE(wait_for_response("client-1", "req-after-bad-utf8").has_value());

	std::ifstream reason_file(config_.root + "/dead/bad-utf8.json.reason");
	auto reason = json::parse(reason_file)["reason"].get<std::string>();
	EXPECT_TRUE(reason.starts_with("JSON parse error")) << reason;
}

// ---------------------------------------------------------------------------
// Deeply nested JSON. 60,000 levels overflowed the stack of a request worker.
// ---------------------------------------------------------------------------

static auto nested_arrays(int levels) -> std::string
{
	return std::string(levels, '[') + std::string(levels, ']');
}

TEST_F(MailboxHandlerTest, DeeplyNestedRequestGoesToDead)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	auto file_path = config_.root + "/requests/deep.json";
	std::ofstream file(file_path + ".tmp");
	file << R"({"requestId":"deep","clientId":"client-1","command":"health","payload":{"extra":)" << nested_arrays(60000) << "}}";
	file.close();
	fs::rename(file_path + ".tmp", file_path);

	// Files are taken in name order, so this answer means the worker outlived the deep request.
	write_request(make_request_json("req-after-deep", "client-1", "health"));
	ASSERT_TRUE(wait_for_response("client-1", "req-after-deep").has_value());

	std::ifstream reason_file(config_.root + "/dead/deep.json.reason");
	auto reason = json::parse(reason_file)["reason"].get<std::string>();
	EXPECT_TRUE(reason.starts_with("JSON parse error: nested more than")) << reason;
}

TEST_F(MailboxHandlerTest, PublishRefusesDeeplyNestedMessageAndAttributes)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	int number = 0;
	auto publish = [&](const std::string& message, const std::string& attributes) -> json
	{
		auto id = std::format("req-depth-{}", ++number);
		write_request(make_request_json(id, "client-1", "publish", { { "queue", "test" }, { "message", message }, { "attributes", attributes } }));
		return wait_for_response("client-1", id).value_or(json::object());
	};

	for (int levels : { 101, 60000 })
	{
		for (const auto& refused : { publish(nested_arrays(levels), "{}"), publish("{}", nested_arrays(levels)) })
		{
			ASSERT_FALSE(refused.value("ok", true)) << levels << " " << refused.dump();
			EXPECT_EQ(refused["error"]["code"], "ERR_INVALID_REQUEST");
		}
	}
	EXPECT_TRUE(mock_backend_->get_enqueue_calls().empty());

	// The limit itself, brackets inside a string and text that is not JSON are all accepted.
	auto brackets = json({ { "text", "\"" + std::string(500, '[') } }).dump();
	for (const auto& message : { nested_arrays(100), brackets, std::string(500, '[') })
	{
		const auto accepted = publish(message, nested_arrays(100));
		EXPECT_TRUE(accepted.value("ok", false)) << message.substr(0, 40) << " " << accepted.dump();
	}
	EXPECT_EQ(mock_backend_->get_enqueue_calls().size(), 3u);
}

TEST_F(MailboxHandlerTest, StoredMessageBeyondTheDepthLimitIsDeliveredAsText)
{
	LeaseResult result;
	result.leased = true;
	result.message = MessageEnvelope{};
	result.message->message_id = "deep-id";
	result.message->key = "msg:test:deep-id";
	result.message->queue = "test";
	result.lease = LeaseToken{ "lease-1", "msg:test:deep-id", "worker", now_ms() + 30000 };

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	int number = 0;
	for (int levels : { 100, 60000 })
	{
		const auto stored = nested_arrays(levels);
		result.message->payload_json = stored;
		result.message->attributes_json = stored;
		mock_backend_->lease_results = { result, result };
		for (const std::string command : { "consume_next", "batch_consume" })
		{
			auto id = std::format("req-stored-{}", ++number);
			write_request(make_request_json(id, "client-1", command, { { "queue", "test" }, { "maxMessages", 1 } }));
			auto response = wait_for_response("client-1", id);
			ASSERT_TRUE(response.has_value()) << command << " " << levels;
			const auto& data = (*response)["data"];
			const auto& item = command == "consume_next" ? data : data["messages"][0];
			EXPECT_EQ(item["lease"]["leaseId"], "lease-1");
			for (const std::string field : { "payload", "attributes" })
			{
				const auto& delivered = item["message"][field];
				EXPECT_EQ(delivered.is_array(), levels == 100) << command << " " << field;
				EXPECT_EQ(delivered.is_string() ? delivered.get<std::string>() : delivered.dump(), stored) << command << " " << field;
			}
		}
	}
}

// ---------------------------------------------------------------------------
// A link that cannot be followed, here one to itself, must not end a worker
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, UnreadableLinkInRequestsIsSkipped)
{
	fs::create_directories(config_.root + "/requests");
	fs::create_symlink("loop.json", config_.root + "/requests/loop.json");

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	write_request(make_request_json("req-beside-link", "client-1", "health"));
	EXPECT_TRUE(wait_for_response("client-1", "req-beside-link").has_value());
}

TEST_F(MailboxHandlerTest, UnreadableLinksDoNotStopCleanup)
{
	const auto long_ago = fs::file_time_type::clock::now() - std::chrono::hours(48);
	std::vector<std::string> old_files;
	for (int index = 0; index < 8; ++index)
	{
		for (const auto& name : { std::format("dead/old-{}.json", index), std::format("responses/client/old-{}.json", index),
			std::format("responses/client-{}/old.json", index) })
		{
			const auto file_path = config_.root + "/" + name;
			fs::create_directories(fs::path(file_path).parent_path());
			std::ofstream(file_path) << "{}";
			fs::last_write_time(file_path, long_ago);
			old_files.push_back(file_path);
		}
		for (const std::string folder : { "/dead", "/responses", "/responses/client" })
		{
			add_unreadable_link(config_.root + folder, index);
		}
	}

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (!old_files.empty() && std::chrono::steady_clock::now() < deadline)
	{
		std::erase_if(old_files, [](const std::string& file_path) { return !fs::exists(file_path); });
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
	EXPECT_EQ(old_files, std::vector<std::string>{});
}

// ---------------------------------------------------------------------------
// Links under responses/ must not lead the daemon to files outside the IPC folder
// ---------------------------------------------------------------------------

// TC-MBX-28: a refusal after the dispatch would run the publish and lose only its answer.
TEST_F(MailboxHandlerTest, LinkedClientFolderIsRefusedBeforeDispatch)
{
	const auto outside = temp_dir_->path() + "/outside";
	fs::create_directories(outside);
	fs::create_directories(config_.root + "/responses");
	fs::create_directory_symlink(outside, config_.root + "/responses/linked");

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	write_request(make_request_json("req-linked-1", "linked", "publish", { { "queue", "test" }, { "message", "{}" } }));
	// Files are taken in name order, so this answer means the linked request is finished.
	write_request(make_request_json("req-linked-2", "client-1", "health"));
	ASSERT_TRUE(wait_for_response("client-1", "req-linked-2").has_value());

	EXPECT_TRUE(mock_backend_->get_enqueue_calls().empty());
	EXPECT_TRUE(fs::is_empty(outside));
	ASSERT_TRUE(fs::exists(config_.root + "/dead/req-linked-1.json"));
	std::ifstream reason_file(config_.root + "/dead/req-linked-1.json.reason");
	EXPECT_EQ(json::parse(reason_file)["reason"], "response folder of clientId is a link");
}

// TC-MBX-28: the folder can also become a link while the request is handled.
TEST_F(MailboxHandlerTest, ClientFolderLinkedDuringDispatchIsNotWritten)
{
	const auto outside = temp_dir_->path() + "/outside";
	fs::create_directories(outside);

	handler_->register_custom_validator("add_link", [&](const std::string&)
	{
		fs::create_directory_symlink(outside, config_.root + "/responses/linked");
		return true;
	});
	ValidationRule rule;
	rule.field = "id";
	rule.type = ValidationRuleType::Custom;
	rule.custom_validator_name = "add_link";
	MessageSchema schema;
	schema.name = "link-schema";
	schema.rules = { rule };
	handler_->register_schema("test", schema);

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	write_request(make_request_json("req-linked-1", "linked", "publish", { { "queue", "test" }, { "message", R"({"id":"1"})" } }));
	write_request(make_request_json("req-linked-2", "client-1", "health"));
	ASSERT_TRUE(wait_for_response("client-1", "req-linked-2").has_value());

	EXPECT_EQ(mock_backend_->get_enqueue_calls().size(), 1u);
	EXPECT_TRUE(fs::is_symlink(config_.root + "/responses/linked"));
	EXPECT_TRUE(fs::is_empty(outside));
}

// TC-MBX-29
TEST_F(MailboxHandlerTest, LinkedTempFileIsReplacedNotFollowed)
{
	const auto outside = temp_dir_->path() + "/outside.txt";
	std::ofstream(outside) << "keep";
	const auto response_path = config_.root + "/responses/client-1/req-temp-link.json";
	fs::create_directories(fs::path(response_path).parent_path());
	fs::create_symlink(outside, response_path + ".tmp");

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	write_request(make_request_json("req-temp-link", "client-1", "health"));
	auto response = wait_for_response("client-1", "req-temp-link");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());
	EXPECT_FALSE(fs::is_symlink(response_path));

	std::string content;
	std::getline(std::ifstream(outside), content);
	EXPECT_EQ(content, "keep");
}

// TC-MBX-30: operators may keep the IPC root or responses/ itself elsewhere, so those links are followed.
TEST_F(MailboxHandlerTest, LinkedRootAndResponsesFolderStillWork)
{
	const auto real_root = temp_dir_->path() + "/real-ipc";
	const auto real_responses = temp_dir_->path() + "/real-responses";
	fs::create_directories(real_root);
	fs::create_directories(real_responses + "/client-1");
	fs::create_directory_symlink(real_root, config_.root);
	fs::create_directory_symlink(real_responses, config_.root + "/responses");
	const auto old_file = real_responses + "/client-1/old.json";
	std::ofstream(old_file) << "{}";
	fs::last_write_time(old_file, fs::file_time_type::clock::now() - std::chrono::hours(48));

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	for (const std::string client_id : { "client-1", "client-2" })
	{
		write_request(make_request_json("req-" + client_id, client_id, "health"));
		ASSERT_TRUE(wait_for_response(client_id, "req-" + client_id).has_value()) << client_id;
		EXPECT_TRUE(fs::exists(std::format("{}/{}/req-{}.json", real_responses, client_id, client_id)));
	}

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (fs::exists(old_file) && std::chrono::steady_clock::now() < deadline)
	{
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
	EXPECT_FALSE(fs::exists(old_file));
}

// TC-MBX-31
TEST_F(MailboxHandlerTest, CleanupDoesNotFollowLinkedClientFolder)
{
	const auto outside_file = temp_dir_->path() + "/outside/old.json";
	const auto client_file = config_.root + "/responses/client-1/old.json";
	for (const auto& file_path : { outside_file, client_file })
	{
		fs::create_directories(fs::path(file_path).parent_path());
		std::ofstream(file_path) << "{}";
		fs::last_write_time(file_path, fs::file_time_type::clock::now() - std::chrono::hours(48));
	}
	fs::create_directory_symlink(temp_dir_->path() + "/outside", config_.root + "/responses/linked");

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (fs::exists(client_file) && std::chrono::steady_clock::now() < deadline)
	{
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
	// Folders are read in no particular order. Stopping waits for the running pass, so the link has been visited too.
	handler_->stop();
	EXPECT_FALSE(fs::exists(client_file));
	EXPECT_TRUE(fs::exists(outside_file));
}

// ---------------------------------------------------------------------------
// Links in requests/ and dead/ must not lead the daemon to files outside the IPC folder
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, LinkedRequestGoesToDeadUnread)
{
	// A parser error quotes an unfinished string, so reading the second file would put its text in the reason.
	const std::map<std::string, std::string> outside_files = {
		{ "link-1", make_request_json("req-outside", "client-1", "publish", { { "queue", "test" }, { "message", "{}" } }).dump() },
		{ "link-2", "\"outside-secret" }
	};
	fs::create_directories(config_.root + "/requests");
	for (const auto& [name, content] : outside_files)
	{
		const auto outside = temp_dir_->path() + "/" + name + ".txt";
		std::ofstream(outside) << content;
		fs::create_symlink(outside, config_.root + "/requests/" + name + ".json");
	}

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	// Files are taken in name order, so this answer means both links are finished.
	write_request(make_request_json("req-after-links", "client-1", "health"));
	ASSERT_TRUE(wait_for_response("client-1", "req-after-links").has_value());

	EXPECT_TRUE(mock_backend_->get_enqueue_calls().empty());
	EXPECT_FALSE(fs::exists(config_.root + "/responses/client-1/req-outside.json"));
	for (const auto& [name, content] : outside_files)
	{
		const auto outside = temp_dir_->path() + "/" + name + ".txt";
		const auto dead_path = config_.root + "/dead/" + name + ".json";
		ASSERT_TRUE(fs::is_symlink(dead_path)) << name;
		EXPECT_EQ(fs::read_symlink(dead_path), outside);
		std::ifstream reason_file(dead_path + ".reason");
		EXPECT_EQ(json::parse(reason_file)["reason"], "request file is a link");

		std::string kept;
		std::getline(std::ifstream(outside), kept);
		EXPECT_EQ(kept, content);
	}
}

// TC-MBX-34: every client can write to requests/, and can put a FIFO in the place of a request that is listed already.
TEST_F(MailboxHandlerTest, RequestSwappedForFifoGoesToDeadUnread)
{
	const auto fifo = temp_dir_->path() + "/swap.fifo";
	ASSERT_EQ(::mkfifo(fifo.c_str(), 0600), 0);
	handler_->register_custom_validator("swap", [&](const std::string&)
	{
		fs::rename(fifo, config_.root + "/requests/req-swap-2.json");
		return true;
	});
	ValidationRule rule;
	rule.field = "id";
	rule.type = ValidationRuleType::Custom;
	rule.custom_validator_name = "swap";
	MessageSchema schema;
	schema.name = "swap-schema";
	schema.rules = { rule };
	handler_->register_schema("test", schema);

	// The first scan lists both requests, and handling the first one swaps the second.
	write_request(make_request_json("req-swap-1", "client-1", "publish", { { "queue", "test" }, { "message", R"({"id":"1"})" } }));
	write_request(make_request_json("req-swap-2", "client-1", "health"));
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);
	ASSERT_TRUE(wait_for_response("client-1", "req-swap-1").has_value());

	write_request(make_request_json("req-swap-3", "client-1", "health"));
	const auto answered = wait_for_response("client-1", "req-swap-3").has_value();
	EXPECT_TRUE(answered);
	if (!answered)
	{
		// Releases a worker that waits for someone to write to the FIFO. stop() would wait for it forever.
		::close(::open((config_.root + "/processing/req-swap-2.json").c_str(), O_WRONLY | O_NONBLOCK));
		return;
	}

	EXPECT_FALSE(fs::exists(config_.root + "/responses/client-1/req-swap-2.json"));
	EXPECT_TRUE(fs::is_fifo(config_.root + "/dead/req-swap-2.json"));
	std::ifstream reason_file(config_.root + "/dead/req-swap-2.json.reason");
	ASSERT_TRUE(reason_file.is_open());
	EXPECT_EQ(json::parse(reason_file)["reason"], "request file is not a regular file");
}

// TC-MBX-35
TEST_F(MailboxHandlerTest, ReasonFileIsNotLeftCutShort)
{
	fs::create_directories(config_.root + "/requests");
	std::ofstream(config_.root + "/requests/bad.json") << "{";

	// Like a full disk, this lets a write begin and then fail.
	rlimit limit{};
	ASSERT_EQ(::getrlimit(RLIMIT_FSIZE, &limit), 0);
	const rlimit small{ 20, limit.rlim_max };
	const auto old_signal_handler = std::signal(SIGXFSZ, SIG_IGN);
	ASSERT_EQ(::setrlimit(RLIMIT_FSIZE, &small), 0);

	const auto started = std::get<0>(handler_->start());
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (!fs::exists(config_.root + "/dead/bad.json") && std::chrono::steady_clock::now() < deadline)
	{
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
	// Stopping waits for the request, so its reason has been written or given up.
	handler_->stop();
	::setrlimit(RLIMIT_FSIZE, &limit);
	std::signal(SIGXFSZ, old_signal_handler);

	ASSERT_TRUE(started);
	EXPECT_TRUE(fs::exists(config_.root + "/dead/bad.json"));
	EXPECT_EQ(std::distance(fs::directory_iterator(config_.root + "/dead"), fs::directory_iterator()), 1);
}

TEST_F(MailboxHandlerTest, LinkedReasonFileIsReplacedNotFollowed)
{
	const auto outside = temp_dir_->path() + "/outside.txt";
	std::ofstream(outside) << "keep";
	const auto reason_path = config_.root + "/dead/bad-link.json.reason";
	fs::create_directories(config_.root + "/dead");
	fs::create_symlink(outside, reason_path);
	fs::create_directories(config_.root + "/requests");
	std::ofstream(config_.root + "/requests/bad-link.json") << "{";

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	// Files are taken in name order, so this answer means the bad request is finished.
	write_request(make_request_json("req-after-bad-link", "client-1", "health"));
	ASSERT_TRUE(wait_for_response("client-1", "req-after-bad-link").has_value());

	std::string content;
	std::getline(std::ifstream(outside), content);
	EXPECT_EQ(content, "keep");
	EXPECT_TRUE(fs::exists(config_.root + "/dead/bad-link.json"));
	ASSERT_FALSE(fs::is_symlink(reason_path));
	std::ifstream reason_file(reason_path);
	EXPECT_TRUE(json::parse(reason_file)["reason"].get<std::string>().starts_with("JSON parse error"));
}

TEST_F(MailboxHandlerTest, DeadLinksExpireByTheirOwnAge)
{
	const auto old_target = temp_dir_->path() + "/old-target.txt";
	const auto new_target = temp_dir_->path() + "/new-target.txt";
	for (const auto& target : { old_target, new_target })
	{
		std::ofstream(target) << "keep";
	}
	fs::last_write_time(old_target, fs::file_time_type::clock::now() - std::chrono::hours(48));

	const auto dead_dir = config_.root + "/dead/";
	fs::create_directories(dead_dir + "old-folder.json");
	ASSERT_EQ(::mkfifo((dead_dir + "old-fifo.json").c_str(), 0600), 0);
	ASSERT_EQ(::mkfifo((dead_dir + "new-fifo.json").c_str(), 0600), 0);
	fs::create_symlink(old_target, dead_dir + "new-link.json");
	fs::create_symlink(new_target, dead_dir + "old-link.json");
	fs::create_symlink(temp_dir_->path() + "/missing.txt", dead_dir + "old-broken-link.json");
	std::ofstream(dead_dir + "old-file.json") << "{}";
	for (const std::string name : { "old-link.json", "old-broken-link.json", "old-fifo.json", "old-folder.json", "old-file.json" })
	{
		const timespec long_ago[2] = { { std::time(nullptr) - 48 * 3600, 0 }, { std::time(nullptr) - 48 * 3600, 0 } };
		ASSERT_EQ(utimensat(AT_FDCWD, (dead_dir + name).c_str(), long_ago, AT_SYMLINK_NOFOLLOW), 0) << name;
	}

	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (fs::exists(dead_dir + "old-file.json") && std::chrono::steady_clock::now() < deadline)
	{
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
	// Folders are read in no particular order. Stopping waits for the running pass, so the others have been visited too.
	handler_->stop();
	EXPECT_FALSE(fs::exists(dead_dir + "old-file.json"));
	EXPECT_FALSE(fs::exists(dead_dir + "old-fifo.json"));
	EXPECT_TRUE(fs::exists(dead_dir + "new-fifo.json"));
	EXPECT_TRUE(fs::exists(dead_dir + "old-folder.json"));
	EXPECT_FALSE(fs::is_symlink(dead_dir + "old-link.json"));
	EXPECT_FALSE(fs::is_symlink(dead_dir + "old-broken-link.json"));
	EXPECT_TRUE(fs::is_symlink(dead_dir + "new-link.json"));
	EXPECT_TRUE(fs::exists(old_target));
	EXPECT_TRUE(fs::exists(new_target));
}

TEST_F(MailboxHandlerTest, MissingRequestIdGoesToDead)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	// Valid JSON but missing requestId
	json bad_request;
	bad_request["clientId"] = "client-1";
	bad_request["command"] = "health";

	auto request_dir = config_.root + "/requests";
	auto file_path = request_dir + "/missing-id.json";
	auto temp_path = file_path + ".tmp";

	std::ofstream file(temp_path);
	file << bad_request.dump();
	file.flush();
	file.close();
	fs::rename(temp_path, file_path);

	std::this_thread::sleep_for(std::chrono::milliseconds(500));

	auto dead_dir = config_.root + "/dead";
	bool found_in_dead = false;
	std::error_code ec;
	if (fs::exists(dead_dir, ec))
	{
		for (const auto& entry : fs::directory_iterator(dead_dir, ec))
		{
			if (entry.path().filename() == "missing-id.json")
			{
				found_in_dead = true;
				break;
			}
		}
	}
	EXPECT_TRUE(found_in_dead) << "Request with missing requestId should be moved to dead directory";
}

// ---------------------------------------------------------------------------
// Command alias tests (consume, extend, dlq, reprocess)
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, ConsumeAliasWorks)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "alias-q";
	payload["consumerId"] = "worker-01";

	// "consume" is an alias for "consume_next"
	auto req = make_request_json("req-alias-1", "client-1", "consume", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-alias-1");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());
}

TEST_F(MailboxHandlerTest, ExtendAliasWorks)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["messageKey"] = "msg:q:1";
	payload["visibilityTimeoutSec"] = 60;

	// "extend" is an alias for "extend_lease"
	auto req = make_request_json("req-alias-2", "client-1", "extend", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-alias-2");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());
}

// ---------------------------------------------------------------------------
// Multiple requests sequentially
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, MultipleRequestsProcessedSequentially)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	// Send 3 health requests
	for (int i = 0; i < 3; ++i)
	{
		auto req_id = std::format("req-multi-{}", i);
		auto req = make_request_json(req_id, "client-1", "health");
		write_request(req);

		// Small delay between writes to avoid race conditions
		std::this_thread::sleep_for(std::chrono::milliseconds(50));
	}

	// All 3 should get responses
	for (int i = 0; i < 3; ++i)
	{
		auto req_id = std::format("req-multi-{}", i);
		auto response = wait_for_response("client-1", req_id);
		ASSERT_TRUE(response.has_value()) << "Missing response for " << req_id;
		EXPECT_TRUE((*response)["ok"].get<bool>());
	}
}

// ---------------------------------------------------------------------------
// Multiple clients
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, MultipleClientsGetSeparateResponses)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	auto req1 = make_request_json("req-mc-1", "client-alpha", "health");
	auto req2 = make_request_json("req-mc-2", "client-beta", "health");

	write_request(req1);
	std::this_thread::sleep_for(std::chrono::milliseconds(50));
	write_request(req2);

	auto resp1 = wait_for_response("client-alpha", "req-mc-1");
	auto resp2 = wait_for_response("client-beta", "req-mc-2");

	ASSERT_TRUE(resp1.has_value());
	ASSERT_TRUE(resp2.has_value());

	EXPECT_EQ((*resp1)["requestId"], "req-mc-1");
	EXPECT_EQ((*resp2)["requestId"], "req-mc-2");
}

// ---------------------------------------------------------------------------
// Publish with delay
// ---------------------------------------------------------------------------

TEST_F(MailboxHandlerTest, PublishWithDelay)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json payload;
	payload["queue"] = "delayed-q";
	payload["message"] = R"({"data":"delayed"})";
	payload["delayMs"] = 5000;

	auto req = make_request_json("req-delay-1", "client-1", "publish", payload);
	write_request(req);

	auto response = wait_for_response("client-1", "req-delay-1");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());

	// Verify the envelope had delay applied
	auto calls = mock_backend_->get_enqueue_calls();
	ASSERT_GE(calls.size(), 1u);
	EXPECT_GT(calls[0].envelope.available_at_ms, calls[0].envelope.created_at_ms);
}

// ============================================================
// Batch Publish (FR-PUB-08)
// ============================================================
TEST_F(MailboxHandlerTest, BatchPublishMultipleMessages)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	json req;
	req["requestId"] = "batch-pub-01";
	req["clientId"] = "test-client";
	req["command"] = "batchPublish";
	req["payload"] = {
		{ "queue", "test-queue" },
		{ "messages", json::array({
			{ { "message", { { "data", 1 } } } },
			{ { "message", { { "data", 2 } } } },
			{ { "message", { { "data", 3 } } } }
		})}
	};

	write_request(req);
	auto response = wait_for_response("test-client", "batch-pub-01");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());

	auto& data = (*response)["data"];
	EXPECT_EQ(data["published"].get<int32_t>(), 3);
	EXPECT_EQ(data["total"].get<int32_t>(), 3);
}

// TC-MBX-40
TEST_F(MailboxHandlerTest, BatchPublishFailsOnlyIfNoMessageIsValid)
{
	MessageSchema schema;
	schema.name = "BatchSchema";
	schema.rules = { MessageValidator::required("deviceId"), MessageValidator::type_string("second") };
	handler_->register_schema("batch", schema);
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);
	const auto publish = [this](const std::string& name, const json& messages) -> json
	{
		write_request(make_request_json(name, "client-1", "batch_publish", { { "queue", "batch" }, { "messages", messages } }));
		return wait_for_response("client-1", name).value_or(json::object());
	};
	const json valid = { { "message", { { "deviceId", "one" } } } };
	const json invalid = { { "message", json::object() } };

	const auto refused = publish("refused", { invalid, { { "message", { { "deviceId", "two" }, { "second", 2 } } } } });
	ASSERT_FALSE(refused.value("ok", true)) << refused;
	EXPECT_EQ(refused["error"]["code"], "ERR_VALIDATION_FAILED");
	const auto text = refused["error"]["message"].get<std::string>();
	EXPECT_TRUE(text.starts_with("all 2 messages failed validation, the first with: ")) << text;
	EXPECT_NE(text.find("deviceId"), std::string::npos) << text;
	EXPECT_EQ(text.find("second"), std::string::npos) << text;
	EXPECT_TRUE(mock_backend_->get_enqueue_calls().empty());

	const auto partial = publish("partial", { invalid, valid });
	ASSERT_TRUE(partial.value("ok", false)) << partial;
	EXPECT_EQ(partial["data"], json({ { "published", 1 }, { "skipped", 1 }, { "total", 2 } }));
	EXPECT_EQ(mock_backend_->get_enqueue_calls().size(), 1u);

	const auto empty = publish("empty", json::array());
	ASSERT_TRUE(empty.value("ok", false)) << empty;
	EXPECT_EQ(empty["data"], json({ { "published", 0 }, { "skipped", 0 }, { "total", 0 } }));
}

// TC-MBX-15 (Defect D-21): a batch publish whose backend enqueues all fail must be
// reported as an error, not ok=true with published=0.
TEST_F(MailboxHandlerTest, BatchPublishReportsBackendFailure)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	mock_backend_->enqueue_should_succeed = false;

	json req;
	req["requestId"] = "batch-pub-fail";
	req["clientId"] = "test-client";
	req["command"] = "batchPublish";
	req["payload"] = {
		{ "queue", "test-queue" },
		{ "messages", json::array({
			{ { "message", { { "data", 1 } } } },
			{ { "message", { { "data", 2 } } } }
		})}
	};

	write_request(req);
	auto response = wait_for_response("test-client", "batch-pub-fail");
	ASSERT_TRUE(response.has_value());
	EXPECT_FALSE((*response)["ok"].get<bool>())
		<< "a batch where every backend enqueue failed must not report success";
}

// TC-MBX-43: a number that does not fit would have become another one without an error.
TEST_F(MailboxHandlerTest, NumbersOutOfRangeAreRefused)
{
	using numbers = std::vector<int64_t>;
	struct Field
	{
		std::string command;
		std::string name;
		std::string error;
		std::vector<std::pair<std::string, int64_t>> accepted; // as in the request and as the store gets it
		std::vector<std::string> refused;
		std::function<numbers(void)> stored;
	};
	const auto priorities = [this]() -> numbers
	{
		numbers values;
		for (const auto& call : mock_backend_->get_enqueue_calls())
		{
			values.push_back(call.envelope.priority);
		}
		return values;
	};
	const auto delays = [this]() -> numbers
	{
		numbers values;
		for (const auto& call : mock_backend_->get_enqueue_calls())
		{
			values.push_back(call.envelope.available_at_ms - call.envelope.created_at_ms);
		}
		return values;
	};
	const auto visibilities = [this]() -> numbers
	{
		const auto values = mock_backend_->get_lease_visibilities();
		return { values.begin(), values.end() };
	};
	const auto extensions = [this]() -> numbers
	{
		numbers values;
		for (const auto& call : mock_backend_->get_extend_calls())
		{
			values.push_back(call.visibility_timeout_sec);
		}
		return values;
	};
	const auto limits = [this]() -> numbers
	{
		const auto values = mock_backend_->get_limits();
		return { values.begin(), values.end() };
	};

	const auto longest_delay = INT64_MAX - now_ms() - 600000;
	const std::vector<std::pair<std::string, int64_t>> visibility_accepted = { { "1", 1 }, { "30.0", 30 }, { "2147483647", INT32_MAX }, { "2147483647.9", INT32_MAX } };
	const std::vector<std::string> visibility_refused = { "0", "-1", "0.5", "2147483648", "9223372036854775808", "18446744073709551615", "1e300", "-1e300" };
	const std::string visibility_error = "visibilityTimeoutSec must be from 1 to 2147483647";
	const std::vector<std::string> not_int64 = { "9223372036854775808", "9223372036854775808.0", "18446744073709551615", "1e300", "-1e300" };
	const std::vector<Field> fields = {
		{ "publish", "priority", "priority must be from -2147483648 to 2147483647",
			{ { "-2147483648", INT32_MIN }, { "2147483647", INT32_MAX }, { "1500.5", 1500 } },
			{ "-2147483649", "2147483648", "9223372036854775808", "18446744073709551615", "1e300", "-1e300" }, priorities },
		{ "publish", "delayMs", "delayMs must be from -9223372036854775808 to ",
			{ { "-9223372036854775808", INT64_MIN }, { "-1", -1 }, { "1500.5", 1500 }, { std::to_string(longest_delay), longest_delay } },
			{ std::to_string(INT64_MAX - now_ms() + 1), "9223372036854775807", "9223372036854775808", "18446744073709551615", "1e300", "-1e300" }, delays },
		{ "consume_next", "visibilityTimeoutSec", visibility_error, visibility_accepted, visibility_refused, visibilities },
		{ "batch_consume", "visibilityTimeoutSec", visibility_error, visibility_accepted, visibility_refused, visibilities },
		{ "extend_lease", "visibilityTimeoutSec", visibility_error, visibility_accepted, visibility_refused, extensions },
		{ "list_dlq", "limit", "limit must be from -9223372036854775808 to 9223372036854775807",
			{ { "-9223372036854775808", INT32_MIN }, { "-2147483649", INT32_MIN }, { "-1", -1 }, { "0", 0 }, { "7", 7 }, { "2147483648", INT32_MAX },
				{ "9223372036854775807", INT32_MAX } }, not_int64, limits },
		{ "batch_consume", "maxMessages", "maxMessages must be from -9223372036854775808 to 9223372036854775807",
			{ { "-9223372036854775808", 1 }, { "0", 1 }, { "1.9", 1 }, { "100", 100 }, { "101", 100 }, { "2147483648", 100 }, { "9223372036854775807", 100 } },
			not_int64, limits },
	};

	for (const auto& field : fields)
	{
		SCOPED_TRACE(field.command + " " + field.name);
		handler_.reset();
		mock_backend_ = std::make_shared<MailboxMockBackend>();
		handler_ = std::make_unique<MailboxHandler>(mock_backend_, queue_manager_, config_);
		int index = 0;
		const auto request_id = [&]() -> std::string { return std::format("{}-{}-{:02}", field.command, field.name, index++); };
		const auto send = [&](const std::string& number) -> void
		{
			write_request(make_request_json(request_id(), "client-1", field.command,
				{ { "queue", "numbers" }, { "messageKey", "msg:numbers:id" }, { field.name, json::parse(number) } }));
		};

		// The requests are handled in the order of their names if they are there before the start.
		numbers expected;
		for (const auto& [number, stored] : field.accepted)
		{
			send(number);
			expected.push_back(stored);
		}
		for (const auto& number : field.refused)
		{
			send(number);
		}
		for (const std::string value : { R"("5")", "true", "null" })
		{
			send(value);
		}
		auto [ok, err] = handler_->start();
		ASSERT_TRUE(ok);

		index = 0;
		for (const auto& [number, stored] : field.accepted)
		{
			EXPECT_TRUE(wait_for_response("client-1", request_id()).value_or(json::object()).value("ok", false)) << number;
		}
		for (const auto& number : field.refused)
		{
			const auto error = wait_for_response("client-1", request_id()).value_or(json::object()).value("error", json::object());
			EXPECT_EQ(error.value("code", ""), "ERR_INVALID_REQUEST") << number;
			EXPECT_TRUE(error.value("message", "").starts_with(field.error)) << number << ": " << error;
		}
		for (const std::string type : { "string", "boolean", "null" })
		{
			const auto error = wait_for_response("client-1", request_id()).value_or(json::object()).value("error", json::object());
			EXPECT_EQ(error.value("code", ""), "ERR_PARSE_ERROR") << type;
			EXPECT_NE(error.value("message", "").find("type must be number, but is " + type), std::string::npos) << error;
		}
		EXPECT_EQ(field.stored(), expected);
	}
}

// TC-MBX-43
TEST_F(MailboxHandlerTest, NumbersThatACommandDoesNotUseAreIgnored)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	for (const auto& [command, unused] : {
		std::pair{ "publish", json({ { "visibilityTimeoutSec", 0 }, { "limit", 1e300 }, { "maxMessages", UINT64_MAX } }) },
		std::pair{ "consume_next", json({ { "priority", 1e300 }, { "delayMs", INT64_MAX }, { "maxMessages", UINT64_MAX } }) },
		std::pair{ "ack", json({ { "visibilityTimeoutSec", 0 }, { "priority", 1e300 } }) },
		std::pair{ "nack", json({ { "visibilityTimeoutSec", 0 }, { "delayMs", INT64_MAX } }) },
		std::pair{ "list_dlq", json({ { "visibilityTimeoutSec", 0 }, { "maxMessages", 1e300 } }) } })
	{
		json payload = { { "queue", "numbers" }, { "messageKey", "msg:numbers:id" } };
		payload.update(unused);
		write_request(make_request_json(command, "client-1", command, payload));
		const auto response = wait_for_response("client-1", command).value_or(json::object());
		EXPECT_TRUE(response.value("ok", false)) << command << ": " << response;
	}
}

// TC-MBX-44: nothing of the batch is stored, so its publisher can send all of it again.
TEST_F(MailboxHandlerTest, BatchPublishRefusesNumbersOutOfRange)
{
	MessageSchema schema;
	schema.name = "BatchSchema";
	schema.rules = { MessageValidator::required("deviceId") };
	handler_->register_schema("batch", schema);
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);
	const auto publish = [this](const std::string& name, const json& payload) -> json
	{
		write_request(make_request_json(name, "client-1", "batch_publish", payload));
		return wait_for_response("client-1", name).value_or(json::object());
	};
	const json valid = { { "message", { { "deviceId", "one" } } } };
	const auto with = [](json message, const std::string& field, const json& number) -> json
	{
		message[field] = number;
		return message;
	};
	const auto refusal = [](const std::string& text) -> json { return { { "code", "ERR_INVALID_REQUEST" }, { "message", text } }; };

	const auto priority = publish("priority", { { "queue", "batch" }, { "messages", { valid, valid, with(valid, "priority", 2147483648) } } });
	EXPECT_EQ(priority["error"], refusal("message 3 of 3: priority must be from -2147483648 to 2147483647"));
	const auto common = publish("common", { { "queue", "batch" }, { "priority", 2147483648 }, { "messages", { valid, valid } } });
	EXPECT_EQ(common["error"], refusal("priority must be from -2147483648 to 2147483647"));
	// A message that fails the validation is left out of the batch, but its numbers are checked first.
	const json invalid = { { "message", json::object() } };
	const auto delay = publish("delay", { { "queue", "batch" }, { "messages", { valid, with(invalid, "delayMs", INT64_MAX) } } });
	EXPECT_EQ(delay["error"]["code"], "ERR_INVALID_REQUEST") << delay;
	EXPECT_TRUE(delay["error"]["message"].get<std::string>().starts_with("message 2 of 2: delayMs must be from -9223372036854775808 to ")) << delay;
	const auto text = publish("text", { { "queue", "batch" }, { "messages", { valid, "text" } } });
	EXPECT_EQ(text["error"]["code"], "ERR_PARSE_ERROR") << text;
	EXPECT_TRUE(mock_backend_->get_enqueue_calls().empty());

	const auto stored = publish("stored", { { "queue", "batch" }, { "priority", 7 }, { "messages", { valid, with(with(valid, "priority", -1.5), "delayMs", 2500) } } });
	EXPECT_TRUE(stored.value("ok", false)) << stored;
	const auto calls = mock_backend_->get_enqueue_calls();
	ASSERT_EQ(calls.size(), 2u);
	EXPECT_EQ(calls[0].envelope.priority, 7);
	EXPECT_EQ(calls[0].envelope.available_at_ms, calls[0].envelope.created_at_ms);
	EXPECT_EQ(calls[1].envelope.priority, -1);
	EXPECT_EQ(calls[1].envelope.available_at_ms, calls[1].envelope.created_at_ms + 2500);
}

// ============================================================
// Batch Consume (FR-CON-06)
// ============================================================
TEST_F(MailboxHandlerTest, BatchConsumeReturnsValidResponse)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	// Batch consume on empty queue (MockBackend returns no lease)
	json req;
	req["requestId"] = "batch-con-01";
	req["clientId"] = "test-client";
	req["command"] = "batchConsume";
	req["payload"] = {
		{ "queue", "test-queue" },
		{ "consumerId", "worker-1" },
		{ "maxMessages", 5 }
	};

	write_request(req);
	auto response = wait_for_response("test-client", "batch-con-01");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());

	auto& data = (*response)["data"];
	EXPECT_TRUE(data.contains("count"));
	EXPECT_TRUE(data.contains("messages"));
	EXPECT_TRUE(data["messages"].is_array());
	EXPECT_EQ(data["count"].get<int32_t>(), 0); // Empty queue
	EXPECT_FALSE(data.contains("error"));
}

TEST_F(MailboxHandlerTest, BatchConsumeReportsBackendFailure)
{
	mock_backend_->next_lease_result.error = "mock lease failure";
	auto [ok, error] = handler_->start();
	ASSERT_TRUE(ok) << error.value_or("unknown");

	write_request(make_request_json("batch-failure", "client-1", "batchConsume", { { "queue", "test-q" } }));
	auto response = wait_for_response("client-1", "batch-failure");
	ASSERT_TRUE(response.has_value());
	EXPECT_FALSE((*response)["ok"].get<bool>());
	EXPECT_EQ((*response)["error"]["code"], "ERR_INTERNAL_ERROR");
	EXPECT_EQ((*response)["error"]["message"], "mock lease failure");
}

TEST_F(MailboxHandlerTest, BatchConsumePreservesLeasesOnPartialFailure)
{
	MessageEnvelope message{};
	message.key = "msg:test-q:message-1";
	message.message_id = "message-1";
	message.queue = "test-q";
	message.payload_json = R"({"value":1})";
	message.attributes_json = "{}";
	LeaseToken lease{};
	lease.lease_id = "lease-1";
	lease.message_key = message.key;
	lease.consumer_id = "client-1";
	lease.lease_until_ms = now_ms() + 30000;
	mock_backend_->lease_results.push_back({ true, message, lease, std::nullopt });
	mock_backend_->lease_results.push_back({ false, std::nullopt, std::nullopt, "mock lease failure '\xed'" });
	auto [ok, error] = handler_->start();
	ASSERT_TRUE(ok) << error.value_or("unknown");

	write_request(make_request_json("batch-partial", "client-1", "batchConsume", { { "queue", "test-q" } }));
	auto response = wait_for_response("client-1", "batch-partial");
	ASSERT_TRUE(response.has_value());
	EXPECT_TRUE((*response)["ok"].get<bool>());
	const auto& data = (*response)["data"];
	ASSERT_EQ(data["count"], 1);
	EXPECT_EQ(data["messages"][0]["lease"]["leaseId"], lease.lease_id);
	EXPECT_EQ(data["messages"][0]["message"]["messageKey"], message.key);
	EXPECT_EQ(data["error"]["code"], "ERR_INTERNAL_ERROR");
	EXPECT_EQ(data["error"]["message"], "mock lease failure '\xef\xbf\xbd'");
}

TEST_F(MailboxHandlerTest, RejectsUnsafeQueueBeforeDispatch)
{
	auto [ok, error] = handler_->start();
	ASSERT_TRUE(ok) << error.value_or("unknown");
	const std::vector<std::string> queues = { "../escape", "/tmp/escape", "..", "a/b", "a\\b", std::string("a\0b", 3) };
	const std::vector<std::string> commands = { "publish", "consume", "status", "list_dlq", "batchPublish", "batchConsume" };
	int32_t index = 0;
	for (const auto& queue : queues)
	{
		for (const auto& command : commands)
		{
			const auto request_id = std::format("unsafe-queue-{}", index++);
			write_request(make_request_json(request_id, "client-1", command,
				{ { "queue", queue }, { "message", "{}" }, { "messages", json::array() } }));
			auto response = wait_for_response("client-1", request_id);
			ASSERT_TRUE(response.has_value()) << command << ": " << queue;
			EXPECT_FALSE((*response)["ok"].get<bool>());
			EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
		}
	}
	EXPECT_TRUE(mock_backend_->get_enqueue_calls().empty());
}

TEST_F(MailboxHandlerTest, RejectsUnsafeMessageKeyBeforeDispatch)
{
	auto [ok, error] = handler_->start();
	ASSERT_TRUE(ok) << error.value_or("unknown");
	const std::vector<std::string> keys = {
		"../../escape", "msg:..:id", "msg:queue:../../id", "msg:queue:a\\b",
		"msg_queue:id", "msg:queue_id", "other:queue:id", "msg:queue:id:extra"
	};
	const std::vector<std::string> commands = { "ack", "nack", "extendLease", "reprocess" };
	int32_t index = 0;
	for (const auto& key : keys)
	{
		for (const auto& command : commands)
		{
			const auto request_id = std::format("unsafe-key-{}", index++);
			write_request(make_request_json(request_id, "client-1", command, { { "messageKey", key } }));
			auto response = wait_for_response("client-1", request_id);
			ASSERT_TRUE(response.has_value());
			EXPECT_FALSE((*response)["ok"].get<bool>());
			EXPECT_EQ((*response)["error"]["code"], "ERR_INVALID_REQUEST");
		}
	}
	EXPECT_TRUE(mock_backend_->get_ack_calls().empty());
	EXPECT_TRUE(mock_backend_->get_nack_calls().empty());
	EXPECT_TRUE(mock_backend_->get_extend_calls().empty());
	EXPECT_TRUE(mock_backend_->get_reprocess_calls().empty());
}

// ============================================================
// TC-SEC-01: Path traversal defense in clientId (LIM-11 / INC-11)
// ============================================================
TEST_F(MailboxHandlerTest, RejectsPathTraversalInClientId)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok);

	// A malicious clientId tries to escape the responses directory.
	auto req = make_request_json("req-trav-1", "../escape", "health");
	write_request(req);

	// parse_request must reject it: no response is produced and nothing is
	// written outside ipc/responses.
	auto response = wait_for_response("../escape", "req-trav-1", 1500);
	EXPECT_FALSE(response.has_value()) << "path-traversal request was processed";

	std::error_code ec;
	EXPECT_FALSE(fs::exists(config_.root + "/escape", ec)) << "response escaped the responses directory";
}

// ============================================================
// TC-MBX-EVT-01: Event mode must detect requests published after
// startup via atomic rename (.tmp -> .json). efsw reports that
// rename as Moved (not Add), and the event loop previously scanned
// the requests directory only once at startup, so in the default
// (useFolderWatcher = true) configuration every subsequent request
// was silently ignored. (Defect D-01)
// ============================================================
class MailboxHandlerEventModeTest : public MailboxHandlerTest
{
protected:
	void SetUp(void) override
	{
		MailboxHandlerTest::SetUp();

		// Rebuild the handler in event-driven mode — the production default.
		handler_.reset();
		config_.use_folder_watcher = true;
		handler_ = std::make_unique<MailboxHandler>(mock_backend_, queue_manager_, config_);
	}
};

TEST_F(MailboxHandlerEventModeTest, DetectsAtomicRenamedRequestAfterStartup)
{
	auto [ok, err] = handler_->start();
	ASSERT_TRUE(ok) << "start failed: " << err.value_or("unknown");

	// Published after start() using the same .tmp -> rename pattern the real client uses.
	auto req = make_request_json("req-evt-1", "client-evt", "health");
	write_request(req);

	auto response = wait_for_response("client-evt", "req-evt-1", 5000);
	ASSERT_TRUE(response.has_value()) << "event-mode request via rename was never processed";
	EXPECT_TRUE((*response)["ok"].get<bool>());
}
