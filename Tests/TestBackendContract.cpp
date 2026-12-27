#include "TestHelpers.h"

#include "FileSystemAdapter.h"
#include "HybridAdapter.h"
#include "SQLiteAdapter.h"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// ============================================================
// Backend Contract Test (P0-4)
//
// Verifies that all 3 backends (SQLite, FileSystem, Hybrid)
// behave identically for the same operations.
// Related: FR-STR-03, TECH_DEBT P0-4
// ============================================================

enum class TestBackendType
{
	SQLite,
	FileSystem,
	Hybrid
};

class BackendContractTest : public ::testing::TestWithParam<TestBackendType>
{
protected:
	void SetUp() override
	{
		init_test_logger();
		temp_dir_ = std::make_unique<TempDir>("contract_test_");

		auto type = GetParam();
		switch (type)
		{
		case TestBackendType::SQLite:
		{
			auto schema = find_schema_path();
			auto adapter = std::make_unique<SQLiteAdapter>(schema);
			config_ = make_sqlite_config(temp_dir_->path());
			backend_ = std::move(adapter);
			break;
		}
		case TestBackendType::FileSystem:
		{
			auto adapter = std::make_unique<FileSystemAdapter>();
			config_ = make_fs_config(temp_dir_->path());
			backend_ = std::move(adapter);
			break;
		}
		case TestBackendType::Hybrid:
		{
			auto schema = find_schema_path();
			// Hybrid payloads are stored relative to the process working directory.
			original_cwd_ = std::filesystem::current_path();
			std::filesystem::current_path(temp_dir_->path_obj());
			auto adapter = std::make_unique<HybridAdapter>(schema);
			config_ = make_hybrid_config(temp_dir_->path());
			backend_ = std::move(adapter);
			break;
		}
		}

		auto [ok, error] = backend_->open(config_);
		ASSERT_TRUE(ok) << error.value_or("unknown error");
	}

	void TearDown() override
	{
		if (backend_)
		{
			backend_->close();
		}
		if (!original_cwd_.empty())
		{
			std::filesystem::current_path(original_cwd_);
		}
	}

	auto enqueue_and_lease(const MessageEnvelope& envelope, int32_t visibility_timeout_sec) -> LeaseToken
	{
		EXPECT_TRUE(std::get<0>(backend_->enqueue(envelope)));
		const auto result = backend_->lease_next(envelope.queue, "worker", visibility_timeout_sec);
		EXPECT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		return result.lease.value_or(LeaseToken{});
	}

	// The answer to every request that needs the lease. None of them may succeed.
	auto settle_errors(const LeaseToken& lease) -> std::vector<std::string>
	{
		std::vector<std::string> errors;
		for (const auto& [ok, error] : { backend_->ack(lease), backend_->extend_lease(lease, 30), backend_->nack(lease, "requeue", true),
				 backend_->nack(lease, "reject", false), backend_->nack(lease, "limit", true, 1, false) })
		{
			EXPECT_FALSE(ok);
			errors.push_back(error.value_or("no error"));
		}
		return errors;
	}

	// The first page of 4096 bytes holds the schema. It stays, so the database still opens.
	auto damage_database(void) -> void
	{
		backend_->close();
		std::fstream database(config_.sqlite.db_path, std::ios::in | std::ios::out | std::ios::binary);
		database.seekp(4096);
		database << std::string(std::filesystem::file_size(config_.sqlite.db_path) - 4096, 'x');
		database.close();
		auto [ok, error] = backend_->open(config_);
		ASSERT_TRUE(ok) << error.value_or("");
	}

	auto expect_messages(uint64_t ready, uint64_t inflight, uint64_t dlq) -> void
	{
		const auto [metrics, error] = backend_->metrics("contract-q");
		EXPECT_FALSE(error.has_value()) << error.value_or("");
		EXPECT_EQ(metrics.ready, ready);
		EXPECT_EQ(metrics.inflight, inflight);
		EXPECT_EQ(metrics.delayed, 0u);
		EXPECT_EQ(metrics.dlq, dlq);
	}

	// All files in the folder for failed messages, also temporary ones
	auto failed_files(void) -> std::vector<std::filesystem::path>
	{
		std::vector<std::filesystem::path> files;
		for (std::error_code ec; const auto& entry : std::filesystem::recursive_directory_iterator(config_.failed_root, ec))
		{
			if (!entry.is_directory())
			{
				files.push_back(entry.path());
			}
		}
		return files;
	}

	auto failed_file(const MessageEnvelope& envelope) -> std::filesystem::path
	{
		return std::filesystem::path(config_.failed_root) / envelope.queue / (envelope.message_id + ".json");
	}

	auto expect_saved(const MessageEnvelope& envelope, int32_t attempt, const std::string& reason) -> void
	{
		ASSERT_EQ(failed_files(), std::vector{ failed_file(envelope) });
		std::ifstream file(failed_file(envelope));
		auto saved = nlohmann::json::parse(file);
		EXPECT_LE(std::abs(make_envelope().created_at_ms - saved["savedAt"].get<int64_t>()), 60000);
		saved.erase("savedAt");
		EXPECT_EQ(saved, nlohmann::json({ { "messageKey", envelope.key }, { "messageId", envelope.message_id }, { "queue", envelope.queue },
			{ "payload", envelope.payload_json }, { "attributes", envelope.attributes_json }, { "priority", envelope.priority },
			{ "attempt", attempt }, { "createdAt", envelope.created_at_ms }, { "targetConsumerId", envelope.target_consumer_id },
			{ "reason", reason } }));
		std::filesystem::remove(failed_file(envelope));
	}

	std::filesystem::path original_cwd_;
	std::unique_ptr<TempDir> temp_dir_;
	std::unique_ptr<BackendAdapter> backend_;
	BackendConfig config_;
};

// ============================================================
// TC-CONTRACT-01: Enqueue and Lease
// ============================================================
TEST_P(BackendContractTest, EnqueueAndLeaseNext)
{
	auto envelope = make_envelope("contract-q", R"({"test":"enqueue-lease"})");

	auto [ok, error] = backend_->enqueue(envelope);
	ASSERT_TRUE(ok) << error.value_or("");

	auto result = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.message.has_value());
	ASSERT_TRUE(result.lease.has_value());
	EXPECT_EQ(result.message->queue, "contract-q");
	EXPECT_FALSE(result.lease->lease_id.empty());
	EXPECT_FALSE(result.lease->message_key.empty());
}

// ============================================================
// TC-CONTRACT-02: ACK deletes message
// ============================================================
TEST_P(BackendContractTest, AckDeletesMessage)
{
	auto envelope = make_envelope("contract-q", R"({"test":"ack"})");
	backend_->enqueue(envelope);

	auto lease = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(lease.leased);

	auto [ok, error] = backend_->ack(lease.lease.value());
	ASSERT_TRUE(ok) << error.value_or("");

	// Queue should be empty now
	auto [metrics, m_error] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics.ready, 0u);
	EXPECT_EQ(metrics.inflight, 0u);
}

// ============================================================
// TC-CONTRACT-03: NACK with requeue
// ============================================================
TEST_P(BackendContractTest, NackWithRequeue)
{
	auto envelope = make_envelope("contract-q", R"({"test":"nack-requeue"})");
	backend_->enqueue(envelope);

	auto lease = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(lease.leased);

	auto [ok, error] = backend_->nack(lease.lease.value(), "test failure", true);
	ASSERT_TRUE(ok) << error.value_or("");

	// Message should be back to ready (or delayed)
	auto [metrics, m_error] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics.inflight, 0u);
	EXPECT_GE(metrics.ready + metrics.delayed, 1u);
}

// ============================================================
// TC-CONTRACT-04: NACK without requeue → DLQ
// ============================================================
TEST_P(BackendContractTest, NackWithoutRequeueToDlq)
{
	auto envelope = make_envelope("contract-q", R"({"test":"nack-dlq"})");
	backend_->enqueue(envelope);

	auto lease = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(lease.leased);

	auto [ok, error] = backend_->nack(lease.lease.value(), "permanent failure", false);
	ASSERT_TRUE(ok) << error.value_or("");

	auto [metrics, m_error] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics.ready, 0u);
	EXPECT_EQ(metrics.inflight, 0u);
	EXPECT_EQ(metrics.dlq, 1u);
}

// ============================================================
// TC-CONTRACT-05: Target consumer filtering
// ============================================================
TEST_P(BackendContractTest, TargetConsumerFiltering)
{
	auto envelope = make_envelope("contract-q", R"({"test":"target"})", 0, "specific-worker");
	backend_->enqueue(envelope);

	// Wrong consumer should get nothing
	auto wrong = backend_->lease_next("contract-q", "other-worker", 30);
	EXPECT_FALSE(wrong.leased);

	// Correct consumer should get the message
	auto correct = backend_->lease_next("contract-q", "specific-worker", 30);
	EXPECT_TRUE(correct.leased);
}

// ============================================================
// TC-CONTRACT-06: Priority ordering
// ============================================================
TEST_P(BackendContractTest, PriorityOrdering)
{
	auto low = make_envelope("contract-q", R"({"priority":"low"})", 1);
	auto high = make_envelope("contract-q", R"({"priority":"high"})", 10);
	auto medium = make_envelope("contract-q", R"({"priority":"medium"})", 5);

	// Enqueue in random order
	backend_->enqueue(low);
	backend_->enqueue(high);
	backend_->enqueue(medium);

	// Should consume in priority DESC order: high(10), medium(5), low(1)
	auto first = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(first.leased);
	EXPECT_EQ(first.message->priority, 10);
	backend_->ack(first.lease.value());

	auto second = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(second.leased);
	EXPECT_EQ(second.message->priority, 5);
	backend_->ack(second.lease.value());

	auto third = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(third.leased);
	EXPECT_EQ(third.message->priority, 1);
	backend_->ack(third.lease.value());
}

// ============================================================
// TC-CONTRACT-07: Delayed message not visible until available
// ============================================================
TEST_P(BackendContractTest, DelayedMessageActivation)
{
	auto envelope = make_envelope("contract-q", R"({"test":"delayed"})");
	envelope.available_at_ms = envelope.created_at_ms + 60000; // 60s in the future

	backend_->enqueue(envelope);

	// Should not be leasable yet
	auto lease = backend_->lease_next("contract-q", "worker-1", 30);
	EXPECT_FALSE(lease.leased);

	// Check metrics: should be delayed
	auto [metrics, m_error] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics.ready, 0u);
	EXPECT_EQ(metrics.delayed, 1u);
}

// ============================================================
// TC-CONTRACT-08: TTL purge
// ============================================================
TEST_P(BackendContractTest, TtlPurge)
{
	auto envelope = make_envelope("contract-q", R"({"test":"ttl"})");
	envelope.expired_at_ms = 1; // Already expired (epoch ms = 1)

	backend_->enqueue(envelope);

	auto [purged, error] = backend_->purge_expired_messages();
	EXPECT_GE(purged, 1);

	auto [metrics, m_error] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics.ready, 0u);
}

// ============================================================
// TC-CONTRACT-09: DLQ reprocess
// ============================================================
TEST_P(BackendContractTest, DlqReprocess)
{
	auto envelope = make_envelope("contract-q", R"({"test":"dlq-reprocess"})");
	backend_->enqueue(envelope);

	auto lease = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(lease.leased);
	backend_->nack(lease.lease.value(), "fail", false);

	auto [metrics_before, _] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics_before.dlq, 1u);

	auto [ok, error] = backend_->reprocess_dlq_message(lease.lease->message_key);
	ASSERT_TRUE(ok) << error.value_or("");

	auto [metrics_after, __] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics_after.dlq, 0u);
	EXPECT_EQ(metrics_after.ready, 1u);
}

// ============================================================
// TC-CONTRACT-10: Metrics accuracy
// ============================================================
TEST_P(BackendContractTest, MetricsAccuracy)
{
	// Enqueue 3 messages
	backend_->enqueue(make_envelope("contract-q", R"({"n":1})"));
	backend_->enqueue(make_envelope("contract-q", R"({"n":2})"));
	backend_->enqueue(make_envelope("contract-q", R"({"n":3})"));

	auto [m1, _1] = backend_->metrics("contract-q");
	EXPECT_EQ(m1.ready, 3u);
	EXPECT_EQ(m1.inflight, 0u);

	// Lease one
	auto lease = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(lease.leased);

	auto [m2, _2] = backend_->metrics("contract-q");
	EXPECT_EQ(m2.ready, 2u);
	EXPECT_EQ(m2.inflight, 1u);

	// ACK
	backend_->ack(lease.lease.value());

	auto [m3, _3] = backend_->metrics("contract-q");
	EXPECT_EQ(m3.ready, 2u);
	EXPECT_EQ(m3.inflight, 0u);
}

// ============================================================
// TC-CONTRACT-11: Policy save and load
// ============================================================
TEST_P(BackendContractTest, PolicySaveLoad)
{
	QueuePolicy policy;
	policy.visibility_timeout_sec = 60;
	policy.ttl_sec = 3600;
	policy.retry.limit = 3;
	policy.retry.backoff = "exponential";
	policy.retry.initial_delay_sec = 2;
	policy.retry.max_delay_sec = 120;
	policy.dlq.enabled = true;
	policy.dlq.queue = "test-dlq";
	policy.dlq.retention_days = 7;
	policy.dlq.restart_ttl_on_reprocess = false;

	auto [save_ok, save_error] = backend_->save_policy("contract-q", policy);
	ASSERT_TRUE(save_ok) << save_error.value_or("");

	auto [loaded, load_error] = backend_->load_policy("contract-q");
	ASSERT_TRUE(loaded.has_value()) << load_error.value_or("");

	EXPECT_EQ(loaded->visibility_timeout_sec, 60);
	EXPECT_EQ(loaded->ttl_sec, 3600);
	EXPECT_EQ(loaded->retry.limit, 3);
	EXPECT_EQ(loaded->retry.backoff, "exponential");
	EXPECT_EQ(loaded->dlq.enabled, true);
	EXPECT_FALSE(loaded->dlq.restart_ttl_on_reprocess);
}

// TC-CONTRACT-21
TEST_P(BackendContractTest, RestartTtlSettingSurvivesReopen)
{
	const auto reload = [this]() -> std::optional<QueuePolicy>
	{
		backend_->close();
		EXPECT_TRUE(std::get<0>(backend_->open(config_)));
		return std::get<0>(backend_->load_policy("contract-q"));
	};

	QueuePolicy policy;
	policy.dlq.restart_ttl_on_reprocess = false;
	ASSERT_TRUE(std::get<0>(backend_->save_policy("contract-q", policy)));
	const auto saved = reload();
	ASSERT_TRUE(saved.has_value());
	EXPECT_FALSE(saved->dlq.restart_ttl_on_reprocess);

	// A policy that was saved before the setting existed
	const std::string setting = "restartTtlOnReprocess";
	if (GetParam() == TestBackendType::FileSystem)
	{
		const auto path = std::filesystem::path(config_.filesystem.root) / "meta/policy_contract-q.json";
		std::ifstream file(path);
		std::string content(std::istreambuf_iterator<char>(file), {});
		const auto position = content.find(setting);
		ASSERT_NE(position, std::string::npos);
		std::ofstream(path) << content.replace(position, setting.size(), "removed");
	}
	else
	{
		DataBase::SQLite database;
		ASSERT_TRUE(database.open(config_.sqlite.db_path));
		ASSERT_TRUE(database.execute(std::format("UPDATE kv SET value = replace(value, '{}', 'removed');", setting)));
	}
	const auto old = reload();
	ASSERT_TRUE(old.has_value());
	EXPECT_TRUE(old->dlq.restart_ttl_on_reprocess);
}

// ============================================================
// TC-CONTRACT-12: Empty queue lease returns empty
// ============================================================
TEST_P(BackendContractTest, EmptyQueueLeaseReturnsEmpty)
{
	auto result = backend_->lease_next("nonexistent-queue", "worker-1", 30);
	EXPECT_FALSE(result.leased);
	EXPECT_FALSE(result.message.has_value());
}

// ============================================================
// TC-CONTRACT-13: Batch enqueue
// ============================================================
TEST_P(BackendContractTest, BatchEnqueue)
{
	std::vector<MessageEnvelope> messages;
	for (int i = 0; i < 5; ++i)
	{
		messages.push_back(make_envelope("contract-q", std::format(R"({{"batch":{}}})", i)));
	}

	auto [count, error] = backend_->batch_enqueue(messages);
	EXPECT_EQ(count, 5);

	auto [metrics, m_error] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics.ready, 5u);
}

// ============================================================
// TC-CONTRACT-14: Batch lease next
// ============================================================
TEST_P(BackendContractTest, BatchLeaseNext)
{
	const auto store = [this](int32_t priority, int age_ms, const std::string& target = "", int expires_in_ms = 0) -> std::string
	{
		auto envelope = make_envelope("contract-q", "{}", priority, target);
		envelope.available_at_ms -= age_ms;
		envelope.expired_at_ms = expires_in_ms != 0 ? envelope.created_at_ms + expires_in_ms : 0;
		EXPECT_TRUE(std::get<0>(backend_->enqueue(envelope)));
		return envelope.key;
	};
	const auto low = store(1, 4000);
	const auto high_late = store(9, 1000);
	const auto high_early = store(9, 3000, "", 60000);
	const auto middle_late = store(5, 1000, "worker-1");
	const auto middle_early = store(5, 2000);
	store(9, 5000, "worker-2");
	store(9, 5000, "", -1000);
	store(9, -60000);

	const auto lease_batch = [this](int32_t max_messages) -> std::vector<std::string>
	{
		const auto [results, error] = backend_->batch_lease_next("contract-q", "worker-1", 30, max_messages);
		EXPECT_FALSE(error.has_value()) << error.value_or("");
		std::vector<std::string> keys;
		for (const auto& result : results)
		{
			EXPECT_TRUE(result.leased);
			EXPECT_EQ(result.message.value_or(MessageEnvelope{}).attempt, 1);
			const auto lease = result.lease.value_or(LeaseToken{});
			EXPECT_TRUE(std::get<0>(backend_->extend_lease(lease, 30))) << lease.message_key;
			keys.push_back(lease.message_key);
		}
		return keys;
	};
	EXPECT_EQ(lease_batch(2), (std::vector{ high_early, high_late }));
	EXPECT_EQ(lease_batch(3), (std::vector{ middle_early, middle_late, low }));
	EXPECT_TRUE(lease_batch(10).empty());

	auto [metrics, m_error] = backend_->metrics("contract-q");
	EXPECT_EQ(metrics.ready, 2u);
	EXPECT_EQ(metrics.inflight, 5u);
	EXPECT_EQ(metrics.delayed, 1u);
}

// ============================================================
// TC-CONTRACT-15: Stale/forged lease_id rejected (LIM-08 / INC-08 fencing)
// ============================================================
TEST_P(BackendContractTest, StaleLeaseAckRejected)
{
	backend_->enqueue(make_envelope("contract-q", R"({"v":1})"));

	auto result = backend_->lease_next("contract-q", "worker-1", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	// A token with the correct key/consumer but a wrong (non-empty) lease_id must be
	// rejected by every backend.
	LeaseToken forged = result.lease.value();
	forged.lease_id = "forged-lease-id";

	auto [bad_ok, bad_err] = backend_->ack(forged);
	EXPECT_FALSE(bad_ok) << "ack with a wrong lease_id must be rejected (fencing)";

	// The genuine lease token still settles the message.
	auto [ok, err] = backend_->ack(result.lease.value());
	EXPECT_TRUE(ok) << (err ? *err : "");
}

// ============================================================
// TC-CONTRACT-16: Lease ownership fencing, identical on every backend. The empty-lease_id path
// is where SQLite/Hybrid used to accept a foreign settle while FileSystem rejected it. (D-55)
// ============================================================
TEST_P(BackendContractTest, SettleRejectsForeignConsumer)
{
	backend_->enqueue(make_envelope("contract-q", R"({"v":1})"));

	auto result = backend_->lease_next("contract-q", "owner-1", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	LeaseToken foreign = result.lease.value();
	foreign.consumer_id = "thief-2";

	auto [ack_ok, ack_err] = backend_->ack(foreign);
	EXPECT_FALSE(ack_ok) << "ack from a non-owning consumer must be rejected";

	auto [extend_ok, extend_err] = backend_->extend_lease(foreign, 60);
	EXPECT_FALSE(extend_ok) << "extend_lease from a non-owning consumer must be rejected";

	auto [nack_ok, nack_err] = backend_->nack(foreign, "spoofed", true, -1);
	EXPECT_FALSE(nack_ok) << "nack from a non-owning consumer must be rejected";

	LeaseToken tokenless = foreign;
	tokenless.lease_id = "";

	auto [tokenless_ok, tokenless_err] = backend_->ack(tokenless);
	EXPECT_FALSE(tokenless_ok) << "ack without a lease token must still honor ownership";

	auto [ok, err] = backend_->ack(result.lease.value());
	EXPECT_TRUE(ok) << (err ? *err : "");
}

// ============================================================
// TC-CONTRACT-17: Redrive must not report success for non-DLQ messages.
// ============================================================
TEST_P(BackendContractTest, RejectReprocessOutsideDlq)
{
	auto envelope = make_envelope("contract-q", R"({"test":"redrive-state"})");
	auto [missing_ok, missing_error] = backend_->reprocess_dlq_message(envelope.key);
	EXPECT_FALSE(missing_ok);
	EXPECT_TRUE(missing_error.has_value());
	auto [enqueued, enqueue_error] = backend_->enqueue(envelope);
	ASSERT_TRUE(enqueued) << enqueue_error.value_or("");
	auto [ready_ok, ready_error] = backend_->reprocess_dlq_message(envelope.key);
	EXPECT_FALSE(ready_ok);
	EXPECT_EQ(ready_error, "DLQ message not found");
	auto leased = backend_->lease_next("contract-q", "worker", 30);
	ASSERT_TRUE(leased.leased);
	auto [inflight_ok, inflight_error] = backend_->reprocess_dlq_message(envelope.key);
	EXPECT_FALSE(inflight_ok);
	EXPECT_EQ(inflight_error, "DLQ message not found");
	auto [acked, ack_error] = backend_->ack(leased.lease.value());
	EXPECT_TRUE(acked) << ack_error.value_or("");
}

// TC-CONTRACT-18: No sweep runs in this fixture. Only the stored deadline can fence the owner.
TEST_P(BackendContractTest, RejectExpiredLeaseBeforeSweep)
{
	auto envelope = make_envelope("contract-q");
	ASSERT_TRUE(std::get<0>(backend_->enqueue(envelope)));
	auto result = backend_->lease_next(envelope.queue, "worker", 0);
	ASSERT_TRUE(result.leased) << result.error.value_or("");
	ASSERT_TRUE(result.lease.has_value());
	auto lease = *result.lease;
	lease.lease_until_ms += 60000;

	EXPECT_FALSE(std::get<0>(backend_->extend_lease(lease, 30)));
	EXPECT_FALSE(std::get<0>(backend_->ack(lease)));
	EXPECT_FALSE(std::get<0>(backend_->nack(lease, "late", true)));
	EXPECT_FALSE(std::get<0>(backend_->nack(lease, "late", false)));

	auto [expired, error] = backend_->get_expired_inflight_messages();
	ASSERT_FALSE(error.has_value()) << error.value_or("");
	ASSERT_EQ(expired.size(), 1u);
	EXPECT_EQ(expired.front().message_key, envelope.key);
	EXPECT_EQ(expired.front().attempt, 1);
}

// TC-CONTRACT-20: Redrive must not report success for a message that the next TTL purge deletes
TEST_P(BackendContractTest, ReprocessRefusesExpiredMessage)
{
	const auto now_ms = []() { return make_envelope().created_at_ms; };
	const auto move_to_dlq = [&](int64_t expired_at_ms) -> std::string
	{
		auto envelope = make_envelope("contract-q");
		envelope.expired_at_ms = expired_at_ms;
		EXPECT_TRUE(std::get<0>(backend_->enqueue(envelope)));
		const auto result = backend_->lease_next(envelope.queue, "worker", 30);
		EXPECT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		EXPECT_TRUE(std::get<0>(backend_->nack(result.lease.value_or(LeaseToken{}), "failed", false)));
		return envelope.key;
	};
	const auto expect_messages = [&](uint64_t dlq, uint64_t ready)
	{
		const auto [metrics, error] = backend_->metrics("contract-q");
		EXPECT_FALSE(error.has_value()) << error.value_or("");
		EXPECT_EQ(metrics.dlq, dlq);
		EXPECT_EQ(metrics.ready, ready);
	};

	// An expired message is not delivered, so the time has to run out in the DLQ.
	const auto expires_at = now_ms() + 500;
	const auto expired_key = move_to_dlq(expires_at);
	while (now_ms() < expires_at)
	{
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
	}
	const auto [expired_ok, expired_error] = backend_->reprocess_dlq_message(expired_key);
	EXPECT_FALSE(expired_ok);
	EXPECT_EQ(expired_error, "DLQ message has expired");
	expect_messages(1, 0);
	const auto [listed, list_error] = backend_->list_dlq_messages("contract-q", 10);
	ASSERT_EQ(listed.size(), 1u) << list_error.value_or("");
	EXPECT_EQ(listed.front().reason, "failed");
	EXPECT_EQ(listed.front().attempt, 1);

	for (const auto expired_at_ms : { int64_t{ 0 }, now_ms() + 60000 })
	{
		const auto key = move_to_dlq(expired_at_ms);
		const auto [ok, error] = backend_->reprocess_dlq_message(key);
		EXPECT_TRUE(ok) << error.value_or("");
		expect_messages(1, 1);
		const auto result = backend_->lease_next("contract-q", "worker", 30);
		ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		EXPECT_EQ(result.lease->message_key, key);
		EXPECT_TRUE(std::get<0>(backend_->ack(*result.lease)));
	}
}

// TC-CONTRACT-22
TEST_P(BackendContractTest, ReprocessRestartsTtl)
{
	const auto now_ms = []() { return make_envelope().created_at_ms; };
	std::vector<std::string> keys;
	const auto expires_at = now_ms() + 1500;
	for (const auto expired_at_ms : { expires_at, expires_at, expires_at, int64_t{ 0 } })
	{
		auto envelope = make_envelope("contract-q");
		envelope.expired_at_ms = expired_at_ms;
		ASSERT_TRUE(std::get<0>(backend_->enqueue(envelope)));
		const auto result = backend_->lease_next(envelope.queue, "worker", 30);
		ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		ASSERT_TRUE(std::get<0>(backend_->nack(*result.lease, "failed", false)));
		keys.push_back(envelope.key);
	}
	const auto reprocess = [&](const std::string& key, int32_t restart_ttl_sec)
	{
		const auto [ok, error] = backend_->reprocess_dlq_message(key, restart_ttl_sec);
		EXPECT_TRUE(ok) << error.value_or("");
	};
	const auto expect_delivery = [&](const std::string& key)
	{
		const auto result = backend_->lease_next("contract-q", "worker", 30);
		ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		EXPECT_EQ(result.lease->message_key, key);
		EXPECT_EQ(result.message->attempt, 1);
		EXPECT_TRUE(std::get<0>(backend_->ack(*result.lease)));
	};
	const auto wait_until = [&](int64_t time_ms)
	{
		while (now_ms() <= time_ms)
		{
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
	};

	wait_until(expires_at);
	reprocess(keys[0], 60);
	expect_delivery(keys[0]);

	// The new TTL applies to a message that expired before as well as to one that had none. With 0 there is none.
	reprocess(keys[1], 1);
	reprocess(keys[3], 1);
	reprocess(keys[2], 0);
	wait_until(now_ms() + 1000);
	const auto [purged, error] = backend_->purge_expired_messages();
	EXPECT_FALSE(error.has_value()) << error.value_or("");
	EXPECT_EQ(purged, 2);
	expect_delivery(keys[2]);
	EXPECT_FALSE(backend_->lease_next("contract-q", "worker", 30).leased);
}

// TC-CONTRACT-23
TEST_P(BackendContractTest, MoveToFileSavesMessageAndRemovesIt)
{
	auto envelope = make_envelope("contract-q", R"({"text":"온도 \"높음\"\n","path":"C:\\"})", 5, "worker");
	envelope.attributes_json = R"({"source":"라인-2"})";
	const auto lease = enqueue_and_lease(envelope, 0);

	const auto [ok, error] = backend_->move_to_file(envelope.key, "retry limit exceeded (attempt 1)");
	EXPECT_TRUE(ok) << error.value_or("");
	expect_saved(envelope, 1, "retry limit exceeded (attempt 1)");
	expect_messages(0, 0, 0);

	// The store keeps nothing of the message, neither a file nor a row.
	for (const auto& entry : std::filesystem::recursive_directory_iterator(temp_dir_->path()))
	{
		EXPECT_EQ(entry.path().filename().string().find(envelope.message_id), std::string::npos) << entry.path();
	}
	if (GetParam() != TestBackendType::FileSystem)
	{
		DataBase::SQLite database;
		ASSERT_TRUE(database.open(config_.sqlite.db_path));
		EXPECT_EQ(database.query("SELECT (SELECT COUNT(*) FROM kv) + (SELECT COUNT(*) FROM msg_index);")->rows.at(0).at(0), "0");
	}

	EXPECT_FALSE(std::get<0>(backend_->ack(lease)));
	EXPECT_FALSE(std::get<0>(backend_->nack(lease, "late", true)));
	EXPECT_FALSE(std::get<0>(backend_->move_to_file(envelope.key, "again")));
	EXPECT_TRUE(failed_files().empty());
}

// TC-CONTRACT-24
TEST_P(BackendContractTest, NackAtRetryLimitWithoutDlqSavesMessage)
{
	const auto envelope = make_envelope("contract-q");
	const auto first = enqueue_and_lease(envelope, 30);
	EXPECT_TRUE(std::get<0>(backend_->nack(first, "first", true, 2, false)));
	expect_messages(1, 0, 0);

	const auto result = backend_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
	auto foreign = *result.lease;
	foreign.consumer_id = "other";
	EXPECT_FALSE(std::get<0>(backend_->nack(first, "stale", true, 2, false)));
	EXPECT_FALSE(std::get<0>(backend_->nack(foreign, "foreign", true, 2, false)));
	EXPECT_TRUE(failed_files().empty());
	expect_messages(0, 1, 0);

	const auto [ok, error] = backend_->nack(*result.lease, "second", true, 2, false);
	EXPECT_TRUE(ok) << error.value_or("");
	expect_saved(envelope, 2, "second");
	expect_messages(0, 0, 0);

	const auto late = make_envelope("contract-q");
	EXPECT_FALSE(std::get<0>(backend_->nack(enqueue_and_lease(late, 0), "late", true, 1, false)));
	EXPECT_TRUE(failed_files().empty());
	expect_messages(0, 1, 0);

	// An explicit rejection goes to the DLQ even if it is disabled, and so does every message at its limit if it is not.
	EXPECT_TRUE(std::get<0>(backend_->nack(enqueue_and_lease(make_envelope("contract-q"), 30), "rejected", false, 1, false)));
	EXPECT_TRUE(std::get<0>(backend_->nack(enqueue_and_lease(make_envelope("contract-q"), 30), "limit", true, 1, true)));
	EXPECT_TRUE(failed_files().empty());
	expect_messages(0, 1, 2);
}

// TC-CONTRACT-25
TEST_P(BackendContractTest, MessageThatCannotBeSavedStays)
{
	const auto expired = make_envelope("contract-q");
	enqueue_and_lease(expired, 0);
	const auto held = make_envelope("contract-q");
	const auto lease = enqueue_and_lease(held, 30);
	const auto expect_kept = [&](const std::string& problem)
	{
		SCOPED_TRACE(problem);
		const auto [swept, sweep_error] = backend_->move_to_file(expired.key, "swept");
		EXPECT_FALSE(swept);
		EXPECT_TRUE(sweep_error.has_value());
		const auto [ok, error] = backend_->nack(lease, "failed", true, 1, false);
		EXPECT_FALSE(ok);
		EXPECT_TRUE(error.has_value());
		expect_messages(0, 2, 0);
		EXPECT_TRUE(std::ranges::none_of(failed_files(), [](const auto& path) { return path.extension() == ".tmp"; }));
	};

	std::ofstream(config_.failed_root) << "not a folder";
	expect_kept("file in place of the folder");
	std::filesystem::remove(config_.failed_root);

	for (const auto& envelope : { expired, held })
	{
		std::filesystem::create_directories(failed_file(envelope) / "kept");
	}
	expect_kept("folder in place of the file");
	std::filesystem::remove_all(config_.failed_root);

	const auto folder = std::exchange(config_.failed_root, "");
	backend_->close();
	ASSERT_TRUE(std::get<0>(backend_->open(config_)));
	expect_kept("no folder configured");
	config_.failed_root = folder;
	backend_->close();
	ASSERT_TRUE(std::get<0>(backend_->open(config_)));

	EXPECT_TRUE(std::get<0>(backend_->move_to_file(expired.key, "swept")));
	expect_saved(expired, 1, "swept");
	EXPECT_TRUE(std::get<0>(backend_->nack(lease, "failed", true, 1, false)));
	expect_saved(held, 1, "failed");
	expect_messages(0, 0, 0);
}

// TC-CONTRACT-26: the consumer may have extended its lease, or got a new one, since the sweep listed the expired ones.
TEST_P(BackendContractTest, MoveToFileRefusesMessageWithoutExpiredLease)
{
	const auto envelope = make_envelope("contract-q");
	ASSERT_TRUE(std::get<0>(backend_->enqueue(envelope)));
	EXPECT_FALSE(std::get<0>(backend_->move_to_file(envelope.key, "ready")));
	expect_messages(1, 0, 0);

	const auto result = backend_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
	EXPECT_FALSE(std::get<0>(backend_->move_to_file(envelope.key, "held")));
	EXPECT_TRUE(failed_files().empty());
	EXPECT_TRUE(std::get<0>(backend_->ack(*result.lease)));
}

// TC-CONTRACT-27: saving it would fail at every interval.
TEST_P(BackendContractTest, DamagedMessageAtRetryLimitGoesToDlq)
{
	const auto damage = [this](const MessageEnvelope& envelope)
	{
		if (GetParam() == TestBackendType::SQLite)
		{
			DataBase::SQLite database;
			ASSERT_TRUE(database.open(config_.sqlite.db_path));
			ASSERT_TRUE(database.execute(std::format("UPDATE kv SET value = '{{}}' WHERE key = '{}';", envelope.key)));
			return;
		}
		const auto folder = GetParam() == TestBackendType::Hybrid ? std::filesystem::path("data/payloads/contract-q/active")
																  : std::filesystem::path(config_.filesystem.root) / "contract-q/processing";
		std::ofstream(folder / (envelope.message_id + ".json")) << "{}";
	};

	const auto expired = make_envelope("contract-q");
	enqueue_and_lease(expired, 0);
	damage(expired);
	const auto [swept, sweep_error] = backend_->move_to_file(expired.key, "swept");
	EXPECT_TRUE(swept) << sweep_error.value_or("");
	expect_messages(0, 0, 1);

	const auto held = make_envelope("contract-q");
	const auto lease = enqueue_and_lease(held, 30);
	damage(held);
	const auto [ok, error] = backend_->nack(lease, "failed", true, 1, false);
	EXPECT_TRUE(ok) << error.value_or("");
	expect_messages(0, 0, 2);
	EXPECT_TRUE(failed_files().empty());

	const auto [dlq, dlq_error] = backend_->list_dlq_messages("contract-q", 10);
	ASSERT_EQ(dlq.size(), 2u) << dlq_error.value_or("");
	for (const auto& message : dlq)
	{
		EXPECT_TRUE(message.reason.starts_with("damaged message: ")) << message.reason;
	}
}

// TC-CONTRACT-28: a consumer gives the message up after this error, so it must be the same for every store and reason.
TEST_P(BackendContractTest, RefusedLeaseIsReportedAsSuch)
{
	const std::vector<std::string> refused(5, lease_not_held);
	const auto lease = enqueue_and_lease(make_envelope("contract-q"), 30);
	auto foreign = lease;
	foreign.consumer_id = "other";
	EXPECT_EQ(settle_errors(foreign), refused);
	auto forged = lease;
	forged.lease_id = "forged";
	EXPECT_EQ(settle_errors(forged), refused);
	EXPECT_EQ(settle_errors(enqueue_and_lease(make_envelope("contract-q"), 0)), refused);
	expect_messages(0, 2, 0);

	// The lease ID may be left out, but the consumer must still match.
	foreign.lease_id.clear();
	EXPECT_EQ(settle_errors(foreign), refused);
	auto unnamed = lease;
	unnamed.lease_id.clear();
	EXPECT_TRUE(std::get<0>(backend_->extend_lease(unnamed, 30)));
	EXPECT_TRUE(std::get<0>(backend_->ack(unnamed)));
	EXPECT_EQ(settle_errors(lease), refused);
	expect_messages(0, 1, 0);

	const auto lease_unnamed = [this](const MessageEnvelope& envelope) -> LeaseToken
	{
		auto token = enqueue_and_lease(envelope, 30);
		token.lease_id.clear();
		return token;
	};
	const auto saved = make_envelope("contract-q");
	EXPECT_TRUE(std::get<0>(backend_->nack(lease_unnamed(saved), "limit", true, 1, false)));
	expect_saved(saved, 1, "limit");
	EXPECT_TRUE(std::get<0>(backend_->nack(lease_unnamed(make_envelope("contract-q")), "reject", false)));
	expect_messages(0, 1, 1);
	EXPECT_TRUE(std::get<0>(backend_->nack(lease_unnamed(make_envelope("contract-q")), "requeue", true)));
	expect_messages(1, 1, 1);
}

// TC-CONTRACT-30: FileSystem names the lease file after the queue and the message ID, which has 24 characters in the daemon.
// With the ending of the temporary file, 217 characters are the longest queue name that fits.
TEST_P(BackendContractTest, MessagesOfLongQueueNamesAreSettled)
{
	const auto expect_ok = [](const std::tuple<bool, std::optional<std::string>>& result) -> void
	{
		EXPECT_TRUE(std::get<0>(result)) << std::get<1>(result).value_or("");
	};
	for (const size_t length : { 217, 218, 255 })
	{
		SCOPED_TRACE(length);
		const std::string queue(length, 'q');
		const auto make_message = [&](const std::string& message_id) -> MessageEnvelope
		{
			auto envelope = make_envelope(queue);
			envelope.message_id = message_id;
			envelope.key = std::format("msg:{}:{}", queue, message_id);
			return envelope;
		};
		const auto lease_again = [&]() -> LeaseToken
		{
			const auto result = backend_->lease_next(queue, "worker", 30);
			EXPECT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
			return result.lease.value_or(LeaseToken{});
		};

		const auto held = make_message("0123-4567-89AB-CDEF-0001");
		const auto lease = enqueue_and_lease(held, 30);
		expect_ok(backend_->extend_lease(lease, 30));
		expect_ok(backend_->nack(lease, "requeue", true));
		expect_ok(backend_->nack(lease_again(), "reject", false));
		const auto rejected = std::get<0>(backend_->list_dlq_messages(queue, 10));
		ASSERT_EQ(rejected.size(), 1u);
		EXPECT_EQ(rejected.front().message_key, held.key);
		expect_ok(backend_->reprocess_dlq_message(held.key));
		const auto kept = lease_again();
		backend_->close();
		expect_ok(backend_->open(config_));
		expect_ok(backend_->ack(kept));

		const auto expired = make_message("0123-4567-89AB-CDEF-0002");
		enqueue_and_lease(expired, 0);
		const auto listed = std::get<0>(backend_->get_expired_inflight_messages());
		ASSERT_EQ(listed.size(), 1u);
		EXPECT_EQ(listed.front().message_key, expired.key);
		expect_ok(backend_->delay_message(expired.key, 1));
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
		EXPECT_EQ(std::get<0>(backend_->process_delayed_messages()), 1);
		expect_ok(backend_->ack(lease_again()));

		const auto swept = make_message("0123-4567-89AB-CDEF-0003");
		enqueue_and_lease(swept, 0);
		expect_ok(backend_->move_to_dlq(swept.key, "swept"));
		const auto [metrics, error] = backend_->metrics(queue);
		EXPECT_FALSE(error.has_value()) << error.value_or("");
		EXPECT_EQ(metrics.dlq, 1u);
		EXPECT_EQ(metrics.ready + metrics.inflight + metrics.delayed, 0u);
	}
}

// TC-CONTRACT-31: a consumer that gives a message back at once would otherwise get the same one again and never reach the others.
TEST_P(BackendContractTest, RequeuedMessageGoesBehindWaitingOnes)
{
	std::vector<std::string> keys;
	for (const int age_ms : { 3000, 2000, 1000 })
	{
		auto envelope = make_envelope("contract-q");
		envelope.available_at_ms -= age_ms;
		ASSERT_TRUE(std::get<0>(backend_->enqueue(envelope)));
		keys.push_back(envelope.key);
	}

	const auto first = backend_->lease_next("contract-q", "worker", 30);
	ASSERT_TRUE(first.lease.has_value()) << first.error.value_or("no message");
	EXPECT_EQ(first.lease->message_key, keys[0]);
	const auto [ok, error] = backend_->nack(*first.lease, "busy", true);
	EXPECT_TRUE(ok) << error.value_or("");

	for (const auto& [key, attempt] : { std::pair{ keys[1], 1 }, std::pair{ keys[2], 1 }, std::pair{ keys[0], 2 } })
	{
		const auto result = backend_->lease_next("contract-q", "worker", 30);
		ASSERT_TRUE(result.message.has_value()) << result.error.value_or("no message");
		EXPECT_EQ(result.message->key, key);
		EXPECT_EQ(result.message->attempt, attempt);
	}
}

// TC-CONTRACT-32: whoever asks for a few entries, such as the agent, wants to see the latest ones.
TEST_P(BackendContractTest, DlqListStartsWithTheLatest)
{
	std::vector<LeaseToken> leases;
	for (int i = 0; i < 5; ++i)
	{
		leases.push_back(enqueue_and_lease(make_envelope("contract-q"), 30));
	}

	// Another order than that of the message IDs
	std::vector<std::string> latest_first;
	for (const int index : { 2, 0, 4, 1, 3 })
	{
		ASSERT_TRUE(std::get<0>(backend_->nack(leases[index], "failed", false)));
		latest_first.insert(latest_first.begin(), leases[index].message_key);
		std::this_thread::sleep_for(std::chrono::milliseconds(5));
	}

	const auto listed = [this](int32_t limit) -> std::vector<std::string>
	{
		const auto [messages, error] = backend_->list_dlq_messages("contract-q", limit);
		EXPECT_FALSE(error.has_value()) << error.value_or("");
		std::vector<std::string> keys;
		for (const auto& message : messages)
		{
			keys.push_back(message.message_key);
		}
		return keys;
	};
	EXPECT_EQ(listed(2), std::vector(latest_first.begin(), latest_first.begin() + 2));
	EXPECT_EQ(listed(10), latest_first);
	EXPECT_EQ(listed(-1), latest_first);
	EXPECT_TRUE(listed(0).empty());
}

// TC-CONTRACT-33: message IDs are random, so they can repeat. The first message must not be replaced.
TEST_P(BackendContractTest, MessageWithKnownIdIsRefused)
{
	const auto expect_refused = [this](const MessageEnvelope& stored) -> void
	{
		const auto counts = [&]() -> std::vector<uint64_t>
		{
			const auto metrics = std::get<0>(backend_->metrics(stored.queue));
			return { metrics.ready, metrics.inflight, metrics.delayed, metrics.dlq };
		};
		const auto counts_before = counts();
		for (const int delay_ms : { 0, 60000 })
		{
			auto again = stored;
			again.payload_json = R"({"v":"second"})";
			again.available_at_ms = make_envelope().created_at_ms + delay_ms;
			const auto [ok, error] = backend_->enqueue(again);
			EXPECT_FALSE(ok) << delay_ms;
			if (GetParam() == TestBackendType::FileSystem)
			{
				EXPECT_EQ(error, "message ID already exists");
			}
			EXPECT_EQ(counts(), counts_before) << delay_ms;
		}
	};
	const auto lease_first = [this](const MessageEnvelope& stored) -> LeaseToken
	{
		const auto result = backend_->lease_next(stored.queue, "worker", 30);
		EXPECT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		EXPECT_EQ(result.message.value_or(MessageEnvelope{}).payload_json, stored.payload_json);
		return result.lease.value_or(LeaseToken{});
	};

	const auto envelope = make_envelope("contract-q", R"({"v":"first"})");
	ASSERT_TRUE(std::get<0>(backend_->enqueue(envelope)));
	expect_refused(envelope);
	const auto lease = lease_first(envelope);
	expect_refused(envelope);
	ASSERT_TRUE(std::get<0>(backend_->nack(lease, "failed", false)));
	expect_refused(envelope);
	ASSERT_TRUE(std::get<0>(backend_->reprocess_dlq_message(envelope.key)));
	EXPECT_TRUE(std::get<0>(backend_->ack(lease_first(envelope))));

	auto delayed = make_envelope("contract-q", R"({"v":"first"})");
	delayed.available_at_ms += 200;
	ASSERT_TRUE(std::get<0>(backend_->enqueue(delayed)));
	expect_refused(delayed);
	std::this_thread::sleep_for(std::chrono::milliseconds(210));
	EXPECT_EQ(std::get<0>(backend_->process_delayed_messages()), 1);
	lease_first(delayed);
}

TEST_P(BackendContractTest, EmbeddedNullsSurviveDlqAndFailedFile)
{
	const std::string reason("first\0last", 10);
	const std::string target("worker\0A", 8);
	const auto envelope = make_envelope("contract-q", "{}", 0, target);
	ASSERT_TRUE(std::get<0>(backend_->enqueue(envelope)));
	ASSERT_FALSE(backend_->lease_next(envelope.queue, "worker", 30).leased);
	const auto first = backend_->lease_next(envelope.queue, target, 30);
	ASSERT_TRUE(first.lease.has_value()) << first.error.value_or("");
	ASSERT_TRUE(std::get<0>(backend_->nack(*first.lease, reason, false)));
	const auto entries = std::get<0>(backend_->list_dlq_messages(envelope.queue, 1));
	ASSERT_EQ(entries.size(), 1u);
	EXPECT_EQ(entries.front().reason, reason);
	ASSERT_TRUE(std::get<0>(backend_->reprocess_dlq_message(envelope.key)));
	const auto second = backend_->lease_next(envelope.queue, target, 30);
	ASSERT_TRUE(second.lease.has_value()) << second.error.value_or("");
	ASSERT_TRUE(std::get<0>(backend_->nack(*second.lease, reason, true, 1, false)));
	expect_saved(envelope, 1, reason);
}

// The FileSystem backend has no database.
using DatabaseContractTest = BackendContractTest;

// TC-CONTRACT-29: the lease may still be valid, so the consumer has to try again instead of giving the message up.
TEST_P(DatabaseContractTest, DamagedDatabaseIsNotARefusedLease)
{
	const auto lease = enqueue_and_lease(make_envelope("contract-q"), 30);
	ASSERT_NO_FATAL_FAILURE(damage_database());
	for (const auto& error : settle_errors(lease))
	{
		EXPECT_NE(error, lease_not_held);
	}
}

// TC-CONTRACT-19: A database that cannot be read must not look like an empty queue
TEST_P(DatabaseContractTest, DamagedDatabaseIsReported)
{
	const auto envelope = make_envelope("contract-q");
	ASSERT_TRUE(std::get<0>(backend_->enqueue(envelope)));
	ASSERT_NO_FATAL_FAILURE(damage_database());

	EXPECT_TRUE(std::get<1>(backend_->metrics(envelope.queue)).has_value());
	EXPECT_TRUE(std::get<1>(backend_->list_dlq_messages(envelope.queue, 10)).has_value());
	EXPECT_TRUE(std::get<1>(backend_->get_expired_inflight_messages()).has_value());
	EXPECT_TRUE(std::get<1>(backend_->recover_expired_leases()).has_value());
	EXPECT_TRUE(std::get<1>(backend_->process_delayed_messages()).has_value());
	EXPECT_TRUE(std::get<1>(backend_->purge_expired_messages()).has_value());
	EXPECT_TRUE(std::get<1>(backend_->purge_dlq_messages(envelope.queue, envelope.created_at_ms)).has_value());
	EXPECT_TRUE(std::get<1>(backend_->load_policy(envelope.queue)).has_value());
	EXPECT_TRUE(std::get<1>(backend_->move_to_file(envelope.key, "swept")).has_value());
	// A transaction that a failed purge left open would fail this one with another error.
	EXPECT_EQ(backend_->lease_next(envelope.queue, "worker", 30).error, "cannot read database : database disk image is malformed");
}

// ============================================================
// Instantiate tests for the backends
// ============================================================
static auto backend_name(const ::testing::TestParamInfo<TestBackendType>& info) -> std::string
{
	switch (info.param)
	{
	case TestBackendType::SQLite: return "SQLite";
	case TestBackendType::FileSystem: return "FileSystem";
	case TestBackendType::Hybrid: return "Hybrid";
	default: return "Unknown";
	}
}

INSTANTIATE_TEST_SUITE_P(
	AllBackends,
	BackendContractTest,
	::testing::Values(
		TestBackendType::SQLite,
		TestBackendType::FileSystem,
		TestBackendType::Hybrid
	),
	backend_name
);

INSTANTIATE_TEST_SUITE_P(
	Databases,
	DatabaseContractTest,
	::testing::Values(
		TestBackendType::SQLite,
		TestBackendType::Hybrid
	),
	backend_name
);
