#include "TestHelpers.h"
#include "FileSystemAdapter.h"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <thread>
#include <chrono>

#include <unistd.h>

namespace fs = std::filesystem;

class FileSystemAdapterTest : public ::testing::Test
{
protected:
	std::unique_ptr<TempDir> temp_dir_;
	std::unique_ptr<FileSystemAdapter> adapter_;

	void SetUp() override
	{
		init_test_logger();

		temp_dir_ = std::make_unique<TempDir>("fs_adapter_test");
		adapter_ = std::make_unique<FileSystemAdapter>();

		auto config = make_fs_config(temp_dir_->path());
		auto [ok, err] = adapter_->open(config);
		ASSERT_TRUE(ok) << "Failed to open adapter: " << err.value_or("unknown");
	}

	void TearDown() override
	{
		if (adapter_)
		{
			adapter_->close();
			adapter_.reset();
		}
		temp_dir_.reset();
	}

	// Puts a file in the place of a folder, which can then not be listed. Unlike missing permissions, this stops root too.
	auto block_folder(const fs::path& folder) -> void
	{
		fs::rename(folder, folder.string() + ".backup");
		std::ofstream(folder) << "not a folder";
	}

	auto restore_folder(const fs::path& folder) -> void
	{
		fs::remove(folder);
		fs::rename(folder.string() + ".backup", folder);
	}

	// Stores a message that is due at once in the given folder of its queue.
	auto store_message(const std::string& queue, const std::string& folder, int64_t expired_at_ms) -> void
	{
		auto envelope = make_envelope(queue);
		envelope.expired_at_ms = expired_at_ms;
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		const auto queue_dir = temp_dir_->path_obj() / "fs" / queue;
		const auto filename = envelope.message_id + ".json";
		fs::rename(queue_dir / "inbox" / filename, queue_dir / folder / filename);
	}

	auto reopen(int64_t max_messages_per_queue = 0) -> void
	{
		adapter_->close();
		auto config = make_fs_config(temp_dir_->path());
		config.filesystem.max_messages_per_queue = max_messages_per_queue;
		auto [ok, error] = adapter_->open(config);
		ASSERT_TRUE(ok) << error.value_or("");
	}

	auto publish_error(const std::string& queue, int64_t delay_ms = 0) -> std::optional<std::string>
	{
		auto envelope = make_envelope(queue);
		envelope.available_at_ms += delay_ms;
		return std::get<1>(adapter_->enqueue(envelope));
	}

	// The messages of a queue in the order ready, inflight, delayed, dlq
	auto counts(const std::string& queue) -> std::vector<uint64_t>
	{
		const auto [metrics, error] = adapter_->metrics(queue);
		EXPECT_EQ(error, std::nullopt);
		return { metrics.ready, metrics.inflight, metrics.delayed, metrics.dlq };
	}

	auto lease_path(const MessageEnvelope& envelope) -> fs::path
	{
		return temp_dir_->path_obj() / "fs/meta/leases" / std::format("msg_{}_{}.json", envelope.queue, envelope.message_id);
	}
};

// ---------------------------------------------------------------------------
// OpenClose: directories are created after open, type mismatch error
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, OpenClose)
{
	auto root = temp_dir_->path() + "/fs";
	// open() creates root and meta directories only
	EXPECT_TRUE(fs::exists(root));
	EXPECT_TRUE(fs::exists(root + "/meta"));

	// Per-queue directories are created lazily on first enqueue
	// Directory structure: root/{queue}/{inbox|processing|archive|dlq|delayed}
	auto env = make_envelope("open_close_q", R"({"data":"test"})");
	adapter_->enqueue(env);
	EXPECT_TRUE(fs::exists(root + "/open_close_q/inbox"));
	EXPECT_TRUE(fs::exists(root + "/open_close_q/processing"));
	EXPECT_TRUE(fs::exists(root + "/open_close_q/archive"));
	EXPECT_TRUE(fs::exists(root + "/open_close_q/dlq"));
}

// ---------------------------------------------------------------------------
// EnqueueAndLease: enqueue creates file, lease returns message
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, EnqueueAndLease)
{
	auto env = make_envelope("telemetry", R"({"temp":36.5})");
	auto original_key = env.key;

	auto [ok, err] = adapter_->enqueue(env);
	ASSERT_TRUE(ok) << "enqueue failed: " << err.value_or("unknown");

	// Lease the message
	auto result = adapter_->lease_next("telemetry", "worker-01", 30);
	ASSERT_TRUE(result.leased) << "lease_next failed: " << result.error.value_or("unknown");
	ASSERT_TRUE(result.message.has_value());
	ASSERT_TRUE(result.lease.has_value());

	EXPECT_EQ(result.message->queue, "telemetry");
	EXPECT_EQ(result.message->payload_json, R"({"temp":36.5})");
	EXPECT_EQ(result.message->key, original_key);
	EXPECT_EQ(result.lease->consumer_id, "worker-01");
	EXPECT_FALSE(result.lease->lease_id.empty());
}

// ---------------------------------------------------------------------------
// EnqueueMultipleAndLease: order by priority
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, EnqueueMultipleAndLease)
{
	// FileSystemAdapter does not sort by priority — it returns messages
	// in directory listing order (typically alphabetical by filename).
	// This test verifies all 3 messages are leased successfully.
	auto env1 = make_envelope("events", R"({"type":"first"})");
	auto env2 = make_envelope("events", R"({"type":"second"})");
	auto env3 = make_envelope("events", R"({"type":"third"})");

	adapter_->enqueue(env1);
	adapter_->enqueue(env2);
	adapter_->enqueue(env3);

	std::vector<std::string> leased_payloads;
	for (int i = 0; i < 3; i++)
	{
		auto r = adapter_->lease_next("events", "w1", 30);
		ASSERT_TRUE(r.leased) << "Lease " << i << " failed";
		ASSERT_TRUE(r.message.has_value());
		leased_payloads.push_back(r.message->payload_json);
	}
	EXPECT_EQ(leased_payloads.size(), 3u);

	// Fourth lease should fail (no more messages)
	auto r4 = adapter_->lease_next("events", "w1", 30);
	EXPECT_FALSE(r4.leased);
}

// ---------------------------------------------------------------------------
// AckMovesToArchive: ack moves file from processing to archive
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, AckMovesToArchive)
{
	auto env = make_envelope("jobs", R"({"action":"build"})");
	adapter_->enqueue(env);

	auto result = adapter_->lease_next("jobs", "w1", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	auto [aok, aerr] = adapter_->ack(result.lease.value());
	EXPECT_TRUE(aok) << "ack failed: " << aerr.value_or("unknown");

	// Should not be leasable anymore
	auto result2 = adapter_->lease_next("jobs", "w1", 30);
	EXPECT_FALSE(result2.leased) << "Message should be deleted after ack";
}

// ---------------------------------------------------------------------------
// NackRequeue: nack with requeue returns to inbox
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, NackRequeue)
{
	auto env = make_envelope("tasks", R"({"step":"validate"})");
	adapter_->enqueue(env);

	auto result = adapter_->lease_next("tasks", "w1", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	auto [nok, nerr] = adapter_->nack(result.lease.value(), "transient failure", true);
	EXPECT_TRUE(nok) << "nack requeue failed: " << nerr.value_or("unknown");

	// Should be able to lease it again
	auto result2 = adapter_->lease_next("tasks", "w2", 30);
	ASSERT_TRUE(result2.leased);
	ASSERT_TRUE(result2.message.has_value());
	EXPECT_EQ(result2.message->payload_json, R"({"step":"validate"})");

	// A message whose file cannot be written or read is requeued as well, only without its new place in the queue.
	const auto queue_dir = temp_dir_->path_obj() / "fs/tasks";
	const auto filename = env.message_id + ".json";
	const auto blocker = queue_dir / "processing" / (filename + ".tmp");
	fs::create_directories(blocker / "in_use");
	const auto [unwritten, write_error] = adapter_->nack(*result2.lease, "disk full", true);
	EXPECT_TRUE(unwritten) << write_error.value_or("");
	fs::remove_all(blocker);

	const auto result3 = adapter_->lease_next("tasks", "w3", 30);
	ASSERT_TRUE(result3.lease.has_value()) << result3.error.value_or("no message");
	std::ofstream(queue_dir / "processing" / filename) << "{";
	const auto [unread, read_error] = adapter_->nack(*result3.lease, "damaged", true);
	EXPECT_TRUE(unread) << read_error.value_or("");
	EXPECT_TRUE(fs::exists(queue_dir / "inbox" / filename));
}

// ---------------------------------------------------------------------------
// NackToDlq: nack without requeue moves to dlq
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, NackToDlq)
{
	auto env = make_envelope("orders", R"({"id":"ORD-001"})");
	adapter_->enqueue(env);

	auto result = adapter_->lease_next("orders", "w1", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	auto [nok, nerr] = adapter_->nack(result.lease.value(), "permanent failure", false);
	EXPECT_TRUE(nok) << "nack to dlq failed: " << nerr.value_or("unknown");

	// Should not be able to lease anything from the main queue
	auto result2 = adapter_->lease_next("orders", "w1", 30);
	EXPECT_FALSE(result2.leased);
}

// ---------------------------------------------------------------------------
// NackRejectsWrongConsumer (Defect D-03): nack from a consumer that does not own
// the lease must be rejected, matching ack/extend_lease fencing. The owner can
// still nack afterwards.
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, NackRejectsWrongConsumer)
{
	auto env = make_envelope("fencing_q", R"({"id":"X"})");
	adapter_->enqueue(env);

	auto result = adapter_->lease_next("fencing_q", "w1", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	// Empty lease_id isolates the consumer-id fencing (empty is the backward-compat path).
	LeaseToken forged = result.lease.value();
	forged.consumer_id = "attacker-w2";
	forged.lease_id = "";

	auto [nok, nerr] = adapter_->nack(forged, "spoofed", true);
	EXPECT_FALSE(nok) << "nack from a non-owning consumer must be rejected";
	EXPECT_TRUE(nerr.has_value());

	// The legitimate owner can still nack.
	auto [nok2, nerr2] = adapter_->nack(result.lease.value(), "real", true);
	EXPECT_TRUE(nok2) << "owner nack should succeed: " << nerr2.value_or("unknown");
}

// ---------------------------------------------------------------------------
// NackRejectsExpiredLease (Defect D-03): a holder whose lease has expired must
// not be able to nack — the message may already have been reclaimed/re-leased.
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, NackRejectsExpiredLease)
{
	auto env = make_envelope("fencing_q2", R"({"id":"Y"})");
	adapter_->enqueue(env);

	auto result = adapter_->lease_next("fencing_q2", "w1", 1);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	std::this_thread::sleep_for(std::chrono::milliseconds(1300));

	auto [nok, nerr] = adapter_->nack(result.lease.value(), "late", true);
	EXPECT_FALSE(nok) << "nack after lease expiry must be rejected";
	EXPECT_TRUE(nerr.has_value());
}

// ---------------------------------------------------------------------------
// ExtendLease: extend lease updates expiry
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, ExtendLease)
{
	auto env = make_envelope("work", R"({"task":"long_run"})");
	adapter_->enqueue(env);

	auto result = adapter_->lease_next("work", "w1", 5);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	auto [eok, eerr] = adapter_->extend_lease(result.lease.value(), 60);
	EXPECT_TRUE(eok) << "extend_lease failed: " << eerr.value_or("unknown");
}

// ---------------------------------------------------------------------------
// Metrics: file count based metrics
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, Metrics)
{
	// Empty queue
	auto [m0, m0err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m0.ready, 0u);
	EXPECT_EQ(m0.inflight, 0u);
	EXPECT_EQ(m0.delayed, 0u);
	EXPECT_EQ(m0.dlq, 0u);

	// Enqueue 3 messages
	adapter_->enqueue(make_envelope("stats_q", R"({"n":1})"));
	adapter_->enqueue(make_envelope("stats_q", R"({"n":2})"));
	adapter_->enqueue(make_envelope("stats_q", R"({"n":3})"));

	auto [m1, m1err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m1.ready, 3u);

	// Lease one
	auto result = adapter_->lease_next("stats_q", "w1", 30);
	ASSERT_TRUE(result.leased);

	auto [m2, m2err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m2.ready, 2u);
	EXPECT_EQ(m2.inflight, 1u);

	// Ack it
	adapter_->ack(result.lease.value());

	auto [m3, m3err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m3.ready, 2u);
	EXPECT_EQ(m3.inflight, 0u);

	// Lease and nack to DLQ
	auto result2 = adapter_->lease_next("stats_q", "w1", 30);
	ASSERT_TRUE(result2.leased);
	adapter_->nack(result2.lease.value(), "fail", false);

	auto [m4, m4err] = adapter_->metrics("stats_q");
	EXPECT_EQ(m4.ready, 1u);
	EXPECT_EQ(m4.dlq, 1u);
}

// ---------------------------------------------------------------------------
// PolicySaveLoad: save/load policy roundtrip
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, PolicySaveLoad)
{
	QueuePolicy policy;
	policy.visibility_timeout_sec = 45;
	policy.retry.limit = 5;
	policy.retry.backoff = "exponential";
	policy.retry.initial_delay_sec = 2;
	policy.retry.max_delay_sec = 120;
	policy.dlq.enabled = true;
	policy.dlq.queue = "policy_q_dlq";
	policy.dlq.retention_days = 14;

	auto [sok, serr] = adapter_->save_policy("policy_q", policy);
	ASSERT_TRUE(sok) << "save_policy failed: " << serr.value_or("unknown");

	auto [loaded, lerr] = adapter_->load_policy("policy_q");
	ASSERT_TRUE(loaded.has_value()) << "load_policy failed: " << lerr.value_or("unknown");

	EXPECT_EQ(loaded->visibility_timeout_sec, 45);
	EXPECT_EQ(loaded->retry.limit, 5);
	EXPECT_EQ(loaded->retry.backoff, "exponential");
	EXPECT_TRUE(loaded->dlq.enabled);
	EXPECT_EQ(loaded->dlq.queue, "policy_q_dlq");
	EXPECT_EQ(loaded->dlq.retention_days, 14);
}

// ---------------------------------------------------------------------------
// AtomicWriteFailureDoesNotClobberExistingFile (Defect D-02)
// A durable write that cannot complete must abort BEFORE the rename, leaving the
// previously-persisted file byte-for-byte intact instead of replacing it with a
// truncated/empty file. Failure is simulated by occupying "<file>.tmp" with a
// non-empty directory so the temp open() fails (EISDIR).
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, AtomicWriteFailureDoesNotClobberExistingFile)
{
	QueuePolicy original;
	original.visibility_timeout_sec = 45;
	original.retry.limit = 5;
	original.retry.backoff = "exponential";

	auto [sok, serr] = adapter_->save_policy("dfull_q", original);
	ASSERT_TRUE(sok) << "initial save_policy failed: " << serr.value_or("unknown");

	const auto policy_file = temp_dir_->path() + "/fs/meta/policy_dfull_q.json";
	ASSERT_TRUE(fs::exists(policy_file));

	std::string original_content;
	{
		std::ifstream in(policy_file, std::ios::binary);
		ASSERT_TRUE(in.is_open());
		original_content.assign((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
	}
	ASSERT_FALSE(original_content.empty());

	// Block the temp write: a non-empty directory at "<file>.tmp" makes open() fail and
	// survives atomic_write's cleanup remove(), so the write cannot be promoted.
	const auto blocking_tmp = policy_file + ".tmp";
	std::error_code ec;
	fs::create_directory(blocking_tmp, ec);
	ASSERT_FALSE(ec) << "could not set up blocking temp dir";
	{
		std::ofstream keep(blocking_tmp + "/keep");
		keep << "x";
	}

	QueuePolicy changed;
	changed.visibility_timeout_sec = 999;
	changed.retry.limit = 1;
	changed.retry.backoff = "fixed";

	auto [ok2, err2] = adapter_->save_policy("dfull_q", changed);
	EXPECT_FALSE(ok2) << "save_policy must fail when the durable write cannot complete";
	EXPECT_TRUE(err2.has_value());

	std::string after_content;
	{
		std::ifstream in(policy_file, std::ios::binary);
		ASSERT_TRUE(in.is_open());
		after_content.assign((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
	}
	EXPECT_EQ(after_content, original_content) << "existing file was clobbered by a failed write";
	const auto [loaded, load_error] = adapter_->load_policy("dfull_q");
	ASSERT_TRUE(loaded.has_value()) << load_error.value_or("");
	EXPECT_EQ(loaded->visibility_timeout_sec, original.visibility_timeout_sec);
	EXPECT_EQ(loaded->retry.limit, original.retry.limit);

	fs::remove_all(blocking_tmp, ec);
}

// ---------------------------------------------------------------------------
// RecoverExpiredLeases: lease a message, wait, recover
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, RecoverExpiredLeases)
{
	auto env = make_envelope("recover_q", R"({"data":"recover_me"})");
	adapter_->enqueue(env);

	// Lease with very short timeout (1 second)
	auto result = adapter_->lease_next("recover_q", "w1", 1);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.lease.has_value());

	// Wait for lease to expire
	std::this_thread::sleep_for(std::chrono::milliseconds(1500));

	// Now recover should find the expired lease
	auto [count, rerr] = adapter_->recover_expired_leases();
	EXPECT_GE(count, 1);

	// Message should be leasable again
	auto result2 = adapter_->lease_next("recover_q", "w2", 30);
	ASSERT_TRUE(result2.leased);
	ASSERT_TRUE(result2.message.has_value());
	EXPECT_EQ(result2.message->payload_json, R"({"data":"recover_me"})");
}

TEST_F(FileSystemAdapterTest, FailedRecoveryKeepsTheLeaseUntilTheInboxIsRestored)
{
	const auto message = make_envelope("recovery");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
	ASSERT_TRUE(adapter_->lease_next(message.queue, "worker", 0).leased);
	const auto inbox = temp_dir_->path_obj() / "fs/recovery/inbox";
	block_folder(inbox);
	const auto [count, error] = adapter_->recover_expired_leases();
	restore_folder(inbox);
	EXPECT_EQ(count, 0);
	EXPECT_TRUE(error.has_value());
	EXPECT_TRUE(fs::exists(lease_path(message)));
	EXPECT_EQ(std::get<0>(adapter_->recover_expired_leases()), 1);
	EXPECT_FALSE(fs::exists(lease_path(message)));
	EXPECT_EQ(counts(message.queue), (std::vector<uint64_t>{ 1, 0, 0, 0 }));
}

// ---------------------------------------------------------------------------
// ProcessDelayedMessages: enqueue with delay, process
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, ProcessDelayedMessages)
{
	auto env = make_envelope("delay_q", R"({"data":"delayed"})");
	adapter_->enqueue(env);

	// Must lease first to create lease meta (required by delay_message), which has to be expired
	auto lease_result = adapter_->lease_next("delay_q", "w1", 0);
	ASSERT_TRUE(lease_result.leased);

	// Now delay the message (moves from processing to delayed)
	auto [dok, derr] = adapter_->delay_message(env.key, 500);
	ASSERT_TRUE(dok) << "delay_message failed: " << derr.value_or("unknown");

	// Process delayed - should not be ready yet
	auto [pcount0, perr0] = adapter_->process_delayed_messages();

	// Wait for delay to pass
	std::this_thread::sleep_for(std::chrono::milliseconds(700));

	// Now process should move it back to ready
	auto [pcount, perr] = adapter_->process_delayed_messages();
	EXPECT_GE(pcount, 1);

	// Should be leasable again
	auto result = adapter_->lease_next("delay_q", "w2", 30);
	ASSERT_TRUE(result.leased);
	ASSERT_TRUE(result.message.has_value());
	EXPECT_EQ(result.message->payload_json, R"({"data":"delayed"})");
}

// ---------------------------------------------------------------------------
// MoveToDlq: directly move a message to DLQ
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, MoveToDlq)
{
	auto env = make_envelope("dlq_test_q", R"({"data":"poison"})");
	auto msg_key = env.key;
	adapter_->enqueue(env);

	// Must lease first to create lease meta (required by move_to_dlq), which has to be expired
	auto lease_result = adapter_->lease_next("dlq_test_q", "w1", 0);
	ASSERT_TRUE(lease_result.leased);

	auto [dok, derr] = adapter_->move_to_dlq(msg_key, "poison pill");
	EXPECT_TRUE(dok) << "move_to_dlq failed: " << derr.value_or("unknown");

	// DLQ metric should reflect the move
	auto [m, merr] = adapter_->metrics("dlq_test_q");
	EXPECT_EQ(m.dlq, 1u);
	EXPECT_EQ(m.ready, 0u);
}

// ---------------------------------------------------------------------------
// TargetConsumerId: only targeted consumer can lease
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// ReprocessDlq: move DLQ message back to inbox
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, ReprocessDlqMessageMovesBackToReady)
{
	auto env = make_envelope("reprocess_q", R"({"data":"dlq_reprocess"})");
	auto msg_key = env.key;
	adapter_->enqueue(env);

	// Lease then move to DLQ
	auto lease_result = adapter_->lease_next("reprocess_q", "w1", 0);
	ASSERT_TRUE(lease_result.leased);

	auto [move_ok, move_err] = adapter_->move_to_dlq(msg_key, "test failure");
	ASSERT_TRUE(move_ok) << "move_to_dlq failed: " << move_err.value_or("unknown");

	// Verify in DLQ
	auto [m1, m1err] = adapter_->metrics("reprocess_q");
	EXPECT_EQ(m1.dlq, 1u);
	EXPECT_EQ(m1.ready, 0u);

	// Someone may have moved the folder away for a while, and the message with it.
	const auto dlq = temp_dir_->path_obj() / "fs/reprocess_q/dlq";
	const auto backup = dlq.string() + ".backup";
	fs::rename(dlq, backup);
	EXPECT_EQ(std::get<1>(adapter_->reprocess_dlq_message(msg_key)), "cannot read DLQ message: message file missing");
	fs::create_directories(dlq / (env.message_id + ".json"));
	EXPECT_EQ(std::get<1>(adapter_->reprocess_dlq_message(msg_key)), "cannot read DLQ message: message file is not a regular file");
	fs::remove_all(dlq);
	fs::rename(backup, dlq);

	// Reprocess: move from DLQ back to inbox
	auto [reprocess_ok, reprocess_err] = adapter_->reprocess_dlq_message(msg_key);
	EXPECT_TRUE(reprocess_ok) << "reprocess_dlq_message failed: " << reprocess_err.value_or("unknown");

	// Verify back in ready
	auto [m2, m2err] = adapter_->metrics("reprocess_q");
	EXPECT_EQ(m2.dlq, 0u);
	EXPECT_EQ(m2.ready, 1u);

	// Should be leasable again
	auto result = adapter_->lease_next("reprocess_q", "w2", 30);
	EXPECT_TRUE(result.leased) << "Reprocessed message should be leasable";
	if (result.message.has_value())
	{
		EXPECT_EQ(result.message->payload_json, R"({"data":"dlq_reprocess"})");
	}
}

TEST_F(FileSystemAdapterTest, ReprocessDlqNonexistentKeyFails)
{
	auto [ok, err] = adapter_->reprocess_dlq_message("nonexistent-key-12345");
	EXPECT_FALSE(ok) << "reprocess_dlq_message should fail for nonexistent key";
}

// ---------------------------------------------------------------------------
// TargetConsumerId: only targeted consumer can lease
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, TargetConsumerId)
{
	auto env = make_envelope("targeted_q", R"({"msg":"for_worker2"})", 0, "worker-02");
	adapter_->enqueue(env);

	// worker-01 should not receive this message
	auto result1 = adapter_->lease_next("targeted_q", "worker-01", 30);
	EXPECT_FALSE(result1.leased) << "worker-01 should not receive targeted message";

	// worker-02 should receive it
	auto result2 = adapter_->lease_next("targeted_q", "worker-02", 30);
	ASSERT_TRUE(result2.leased);
	ASSERT_TRUE(result2.message.has_value());
	EXPECT_EQ(result2.message->payload_json, R"({"msg":"for_worker2"})");
	EXPECT_EQ(result2.message->target_consumer_id, "worker-02");
}

// ---------------------------------------------------------------------------
// TTL (Time-To-Live) Tests
// ---------------------------------------------------------------------------

namespace
{
	auto fs_now_ms() -> int64_t
	{
		return std::chrono::duration_cast<std::chrono::milliseconds>(
			std::chrono::system_clock::now().time_since_epoch()
		).count();
	}
}

TEST_F(FileSystemAdapterTest, EnqueueWithTTL)
{
	auto env = make_envelope("ttl-fq", R"({"data":"ttl_test"})");
	env.expired_at_ms = fs_now_ms() + 60000;

	auto [ok, err] = adapter_->enqueue(env);
	EXPECT_TRUE(ok) << err.value_or("");

	auto [metrics, m_err] = adapter_->metrics("ttl-fq");
	EXPECT_EQ(metrics.ready, 1u);
}

TEST_F(FileSystemAdapterTest, LeaseSkipsExpiredMessages)
{
	auto env = make_envelope("ttl-fq2", R"({"data":"expired"})");
	env.expired_at_ms = fs_now_ms() - 1000;

	adapter_->enqueue(env);

	auto result = adapter_->lease_next("ttl-fq2", "consumer-1", 30);
	EXPECT_FALSE(result.leased) << "Expired message should not be leased";
}

TEST_F(FileSystemAdapterTest, PurgeExpiredMessages)
{
	auto env1 = make_envelope("ttl-fq3", R"({"data":"expired"})");
	env1.expired_at_ms = fs_now_ms() - 1000;
	adapter_->enqueue(env1);

	auto env2 = make_envelope("ttl-fq3", R"({"data":"not_expired"})");
	env2.expired_at_ms = fs_now_ms() + 60000;
	adapter_->enqueue(env2);

	auto env3 = make_envelope("ttl-fq3", R"({"data":"no_ttl"})");
	adapter_->enqueue(env3);

	auto [purged, p_err] = adapter_->purge_expired_messages();
	EXPECT_EQ(purged, 1) << "Should purge only the expired message";

	auto [metrics, m_err] = adapter_->metrics("ttl-fq3");
	EXPECT_EQ(metrics.ready, 2u) << "2 messages should remain (not expired + no TTL)";
}

// TC-FS-14
TEST_F(FileSystemAdapterTest, LeaseRejectsMissingPayloadField)
{
	auto envelope = make_envelope("damaged");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	auto path = fs::path(temp_dir_->path()) / "fs/damaged/inbox" / (envelope.message_id + ".json");
	auto stored = nlohmann::json::parse(std::ifstream(path));
	ASSERT_EQ(stored.erase("payload"), 1u);
	std::ofstream(path) << stored;

	auto result = adapter_->lease_next(envelope.queue, "worker", 30);
	EXPECT_FALSE(result.leased);
	EXPECT_TRUE(result.error.has_value());
	EXPECT_FALSE(result.message.has_value());
	EXPECT_FALSE(result.lease.has_value());
	ASSERT_TRUE(fs::exists(path));

	stored["payload"] = envelope.payload_json;
	std::ofstream(path) << stored;
	auto recovered = adapter_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(recovered.leased) << recovered.error.value_or("");
	ASSERT_TRUE(recovered.message.has_value());
	EXPECT_EQ(recovered.message->attempt, 1);
	EXPECT_EQ(recovered.message->payload_json, envelope.payload_json);
}

// ---------------------------------------------------------------------------
// Links that cannot be followed and files that cannot be read must not end a scan
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, UnreadableLinksInQueueFoldersAreSkipped)
{
	const auto queue_dir = temp_dir_->path_obj() / "fs/links";
	for (int index = 0; index < 8; ++index)
	{
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("links"))));
		add_unreadable_link(queue_dir / "inbox", index);
	}
	EXPECT_EQ(std::get<0>(adapter_->metrics("links")).ready, 8u);

	for (int index = 0; index < 8; ++index)
	{
		auto result = adapter_->lease_next("links", "worker", 30);
		ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("");
		ASSERT_TRUE(std::get<0>(adapter_->nack(*result.lease, "failed", false)));
		add_unreadable_link(queue_dir / "dlq", index);
	}
	EXPECT_EQ(std::get<0>(adapter_->list_dlq_messages("links", 100)).size(), 8u);
	EXPECT_EQ(std::get<0>(adapter_->purge_dlq_messages("links", fs_now_ms())), 8);
}

TEST_F(FileSystemAdapterTest, UnreadableLinksDoNotHideExpiredLeases)
{
	for (int index = 0; index < 8; ++index)
	{
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("links"))));
		ASSERT_TRUE(adapter_->lease_next("links", "worker", 0).leased);
		add_unreadable_link(temp_dir_->path_obj() / "fs/meta/leases", index);
	}

	EXPECT_EQ(std::get<0>(adapter_->get_expired_inflight_messages()).size(), 8u);
	EXPECT_EQ(std::get<0>(adapter_->recover_expired_leases()), 8);
}

TEST_F(FileSystemAdapterTest, UnreadableLinksDoNotStopSweeps)
{
	const auto root = temp_dir_->path_obj() / "fs";
	for (int index = 0; index < 8; ++index)
	{
		const auto due = make_envelope(std::format("queue-{}", index));
		auto expired = make_envelope(due.queue);
		expired.expired_at_ms = fs_now_ms() - 1000;
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(due)));
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(expired)));
		const auto filename = due.message_id + ".json";
		fs::rename(root / due.queue / "inbox" / filename, root / due.queue / "delayed" / filename);
		add_unreadable_link(root, index);
	}

	EXPECT_EQ(std::get<0>(adapter_->process_delayed_messages()), 8);
	EXPECT_EQ(std::get<0>(adapter_->purge_expired_messages()), 8);
}

TEST_F(FileSystemAdapterTest, UnreadableMessageDoesNotHoldUpOthers)
{
	const auto unreadable = make_envelope("io_error");
	const auto readable = make_envelope("io_error");
	auto expired = make_envelope("io_error");
	expired.expired_at_ms = fs_now_ms() - 1000;
	for (const auto& envelope : { unreadable, readable, expired })
	{
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	}
	const auto path = temp_dir_->path_obj() / "fs/io_error/inbox" / (unreadable.message_id + ".json");
	fs::remove(path);
	fs::create_symlink(unreadable_file, path);

	EXPECT_EQ(std::get<0>(adapter_->purge_expired_messages()), 1);
	auto result = adapter_->lease_next("io_error", "worker", 30);
	ASSERT_TRUE(result.message.has_value()) << result.error.value_or("");
	EXPECT_EQ(result.message->key, readable.key);

	result = adapter_->lease_next("io_error", "worker", 30);
	EXPECT_FALSE(result.leased);
	EXPECT_EQ(result.error.has_value(), fs::exists(unreadable_file));
}

// TC-FS-19
TEST_F(FileSystemAdapterTest, UnlistableQueueFoldersAreReported)
{
	auto [absent, absent_error] = adapter_->metrics("absent");
	EXPECT_FALSE(absent_error.has_value()) << absent_error.value_or("");
	EXPECT_EQ(absent.ready + absent.inflight + absent.delayed + absent.dlq, 0u);
	EXPECT_FALSE(adapter_->lease_next("absent", "worker", 30).error.has_value());
	EXPECT_FALSE(std::get<1>(adapter_->list_dlq_messages("absent", 10)).has_value());

	// Nothing below a link to itself can be looked up, not even by root. That is not the same as being absent.
	fs::create_symlink("loop", temp_dir_->path_obj() / "fs/loop");
	EXPECT_TRUE(std::get<1>(adapter_->metrics("loop")).has_value());
	EXPECT_TRUE(adapter_->lease_next("loop", "worker", 30).error.has_value());
	EXPECT_TRUE(std::get<1>(adapter_->list_dlq_messages("loop", 10)).has_value());

	ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("blocked"))));
	const auto dead = adapter_->lease_next("blocked", "worker", 30);
	ASSERT_TRUE(dead.lease.has_value());
	ASSERT_TRUE(std::get<0>(adapter_->nack(*dead.lease, "failed", false)));
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("blocked"))));

	const auto queue_dir = temp_dir_->path_obj() / "fs/blocked";
	for (const std::string name : { "inbox", "processing", "delayed", "dlq" })
	{
		const auto folder = queue_dir / name;
		const auto names_folder = [&folder](const std::optional<std::string>& error)
		{
			return error.value_or("").find(folder.string()) != std::string::npos;
		};
		block_folder(folder);
		auto [metrics, error] = adapter_->metrics("blocked");
		EXPECT_TRUE(names_folder(error)) << name << ": " << error.value_or("no error");
		EXPECT_EQ(metrics.ready + metrics.dlq, 0u) << name;
		if (name == "inbox")
		{
			const auto result = adapter_->lease_next("blocked", "worker", 30);
			EXPECT_FALSE(result.leased);
			EXPECT_TRUE(names_folder(result.error)) << result.error.value_or("no error");
		}
		if (name == "dlq")
		{
			EXPECT_TRUE(names_folder(std::get<1>(adapter_->list_dlq_messages("blocked", 10))));
		}
		restore_folder(folder);
	}

	auto [metrics, error] = adapter_->metrics("blocked");
	EXPECT_FALSE(error.has_value()) << error.value_or("");
	EXPECT_EQ(metrics.ready, 1u);
	EXPECT_EQ(metrics.dlq, 1u);
	EXPECT_TRUE(adapter_->lease_next("blocked", "worker", 30).leased);
}

// TC-FS-20
TEST_F(FileSystemAdapterTest, UnlistableQueueFoldersDoNotStopSweeps)
{
	// Queues are read in no particular order, so a sweep that stops at an error misses some of the eight healthy ones.
	const auto root = temp_dir_->path_obj() / "fs";
	const auto expired_at = fs_now_ms() - 1000;

	// One kind of folder is blocked at a time, so that its error is not hidden by the other.
	for (const std::string blocked : { "delayed", "inbox" })
	{
		const std::string other = blocked == "inbox" ? "delayed" : "inbox";
		const auto queue_prefix = std::format("no-{}-", blocked);
		for (int index = 0; index < 8; ++index)
		{
			const auto healthy = std::format("healthy-{}", index);
			const auto unlistable = std::format("{}{}", queue_prefix, index);
			store_message(healthy, "delayed", 0);
			store_message(healthy, "inbox", expired_at);
			store_message(unlistable, other, expired_at);
			block_folder(root / unlistable / blocked);
		}

		auto [processed, process_error] = adapter_->process_delayed_messages();
		EXPECT_EQ(processed, 8) << blocked;
		EXPECT_EQ(process_error.value_or("").find(queue_prefix) != std::string::npos, blocked == "delayed")
			<< process_error.value_or("no error");

		// The other folder of a queue is still purged when one of them cannot be listed.
		auto [purged, purge_error] = adapter_->purge_expired_messages();
		EXPECT_EQ(purged, 16) << blocked;
		EXPECT_NE(purge_error.value_or("").find(queue_prefix), std::string::npos) << purge_error.value_or("no error");

		for (int index = 0; index < 8; ++index)
		{
			restore_folder(root / std::format("{}{}", queue_prefix, index) / blocked);
		}
	}
	for (int index = 0; index < 8; ++index)
	{
		EXPECT_EQ(std::get<0>(adapter_->metrics(std::format("healthy-{}", index))).ready, 2u);
	}
}

// TC-FS-20
TEST_F(FileSystemAdapterTest, ForeignFolderIsSkippedBySweeps)
{
	const auto root = temp_dir_->path_obj() / "fs";
	const auto expired_at = fs_now_ms() - 1000;
	store_message("healthy", "delayed", 0);
	store_message("healthy", "inbox", expired_at);
	store_message("no-inbox", "delayed", expired_at);
	fs::remove(root / "no-inbox/inbox");

	// Like the lost+found of a mount point. Root can enter it, but finds no queue folders.
	const auto foreign = root / "lost+found";
	fs::create_directory(foreign);
	fs::permissions(foreign, fs::perms::none);
	auto [processed, process_error] = adapter_->process_delayed_messages();
	auto [purged, purge_error] = adapter_->purge_expired_messages();
	fs::permissions(foreign, fs::perms::owner_all);

	EXPECT_FALSE(process_error.has_value()) << process_error.value_or("");
	EXPECT_EQ(processed, 1);
	EXPECT_FALSE(purge_error.has_value()) << purge_error.value_or("");
	EXPECT_EQ(purged, 2);
}

// ---------------------------------------------------------------------------
// A daemon that stopped between moving a message and writing or deleting its lease
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, StaleLeaseOfSettledMessageIsRemoved)
{
	const std::vector<std::function<std::tuple<bool, std::optional<std::string>>(const std::string&)>> sweeps = {
		[this](const std::string& key) { return adapter_->delay_message(key, 1000); },
		[this](const std::string& key) { return adapter_->delay_message(key, 0); },
		[this](const std::string& key) { return adapter_->move_to_dlq(key, "retry limit exceeded"); },
	};
	for (const auto& sweep : sweeps)
	{
		const auto envelope = make_envelope("settled");
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		const auto leased = adapter_->lease_next("settled", "worker", 30);
		ASSERT_TRUE(leased.lease.has_value());
		const auto stale = lease_path(envelope);
		auto meta = nlohmann::json::parse(std::ifstream(stale));
		meta["leaseUntil"] = 1;
		ASSERT_TRUE(std::get<0>(adapter_->ack(*leased.lease)));
		std::ofstream(stale) << meta;

		const auto records = records_of([&]()
			{
				auto [ok, error] = sweep(envelope.key);
				EXPECT_TRUE(ok) << error.value_or("");
			});
		EXPECT_NE(records.find(envelope.key), std::string::npos) << records;
		EXPECT_FALSE(fs::exists(stale));
		EXPECT_TRUE(fs::exists(temp_dir_->path_obj() / "fs/settled/archive" / (envelope.message_id + ".json")));
	}

	const auto metrics = std::get<0>(adapter_->metrics("settled"));
	EXPECT_EQ(metrics.ready + metrics.inflight + metrics.delayed + metrics.dlq, 0u);
}

// Without its lease, a message in processing is not delivered again until the next start.
TEST_F(FileSystemAdapterTest, LeaseIsKeptWhenMessageCannotBeMoved)
{
	const auto envelope = make_envelope("stuck");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	ASSERT_TRUE(adapter_->lease_next("stuck", "worker", 0).leased);
	const auto queue_dir = temp_dir_->path_obj() / "fs/stuck";
	const auto sweep_into = [&](const std::string& folder)
	{
		return folder == "dlq" ? adapter_->move_to_dlq(envelope.key, "retry limit exceeded")
							   : adapter_->delay_message(envelope.key, folder == "inbox" ? 0 : 1);
	};
	const auto expect_kept = [&](const std::string& folder)
	{
		auto [ok, error] = sweep_into(folder);
		EXPECT_FALSE(ok) << folder;
		EXPECT_TRUE(error.has_value()) << folder;
		EXPECT_TRUE(fs::exists(lease_path(envelope))) << folder;
	};

	for (const std::string folder : { "inbox", "delayed", "dlq" })
	{
		// Moving into a missing folder fails with the same error as moving a missing message.
		fs::remove(queue_dir / folder);
		expect_kept(folder);
		EXPECT_TRUE(fs::exists(queue_dir / "processing" / (envelope.message_id + ".json"))) << folder;
		fs::create_directory(queue_dir / folder);

		// Below a link to itself, nobody can tell whether the message exists.
		fs::rename(queue_dir / "processing", queue_dir / "processing.backup");
		fs::create_symlink("processing", queue_dir / "processing");
		expect_kept(folder);
		restore_folder(queue_dir / "processing");

		// While someone has the folder of the queue elsewhere, its messages are away but not settled.
		const auto away = temp_dir_->path_obj() / "stuck.away";
		fs::rename(queue_dir, away);
		expect_kept(folder);
		fs::rename(away, queue_dir);

		auto [ok, error] = sweep_into(folder);
		EXPECT_TRUE(ok) << folder << ": " << error.value_or("");
		EXPECT_FALSE(fs::exists(lease_path(envelope))) << folder;
		EXPECT_TRUE(fs::exists(queue_dir / folder / (envelope.message_id + ".json"))) << folder;
		if (folder == "delayed")
		{
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
			EXPECT_EQ(std::get<0>(adapter_->process_delayed_messages()), 1);
		}
		if (folder == "dlq")
		{
			EXPECT_TRUE(std::get<0>(adapter_->reprocess_dlq_message(envelope.key)));
		}
		ASSERT_TRUE(adapter_->lease_next("stuck", "worker", 0).leased) << folder;
	}
}

// TC-FS-27: of two daemons on the same store, the one that cannot move a message must leave the lease of the other alone.
TEST_F(FileSystemAdapterTest, FailedMoveKeepsTheLeaseOfAnotherDaemon)
{
	const auto envelope = make_envelope("shared");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	const auto queue_dir = temp_dir_->path_obj() / "fs/shared";
	const auto filename = envelope.message_id + ".json";
	const auto expect_not_leased = [&]()
	{
		const auto result = adapter_->lease_next("shared", "loser", 30);
		EXPECT_FALSE(result.leased);
		EXPECT_TRUE(result.error.has_value());
		EXPECT_TRUE(fs::exists(queue_dir / "inbox" / filename));
	};
	const auto stored_lease = [&]()
	{
		std::ifstream file(lease_path(envelope));
		return std::string(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
	};

	ASSERT_TRUE(adapter_->lease_next("shared", "winner", 30).leased);
	const auto lease = stored_lease();
	ASSERT_NE(lease.find("winner"), std::string::npos);
	fs::rename(queue_dir / "processing" / filename, queue_dir / "inbox" / filename);

	block_folder(queue_dir / "processing");
	expect_not_leased();
	EXPECT_EQ(stored_lease(), lease);
	restore_folder(queue_dir / "processing");

	// Without a lease, the message must not stay in processing.
	const auto leases = temp_dir_->path_obj() / "fs/meta/leases";
	block_folder(leases);
	expect_not_leased();
	EXPECT_TRUE(fs::is_empty(queue_dir / "processing"));
	restore_folder(leases);
}

TEST_F(FileSystemAdapterTest, MessagesWithoutLeaseAreRequeuedOnOpen)
{
	const auto lease_message = [this](int32_t visibility_timeout_sec)
	{
		const auto envelope = make_envelope("crashed");
		EXPECT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		EXPECT_TRUE(adapter_->lease_next("crashed", "worker", visibility_timeout_sec).leased);
		return envelope;
	};
	const auto path_in = [this](const std::string& folder, const MessageEnvelope& envelope)
	{
		return temp_dir_->path_obj() / "fs/crashed" / folder / (envelope.message_id + ".json");
	};
	const auto content_of = [](const fs::path& path)
	{
		std::ifstream file(path);
		return std::string(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
	};

	const auto unleased = lease_message(30);
	fs::remove(lease_path(unleased));
	const auto half_leased = lease_message(30);
	fs::rename(lease_path(half_leased), lease_path(half_leased).string() + ".tmp");

	const auto valid = lease_message(30);
	const auto expired = lease_message(0);
	const auto damaged = lease_message(30);
	std::ofstream(lease_path(damaged)) << "{";
	const auto unreadable = lease_message(30);
	fs::remove(lease_path(unreadable));
	fs::create_symlink(lease_path(unreadable).filename(), lease_path(unreadable));

	const auto stored = content_of(path_in("processing", unleased));
	const auto records = records_of([this]() { reopen(); });

	EXPECT_NE(records.find("Requeued 2 messages without a lease in queue crashed"), std::string::npos) << records;
	EXPECT_EQ(content_of(path_in("inbox", unleased)), stored);
	EXPECT_TRUE(fs::exists(path_in("inbox", half_leased)));
	for (const auto& envelope : { valid, expired, damaged, unreadable })
	{
		EXPECT_TRUE(fs::exists(path_in("processing", envelope))) << envelope.key;
	}
	const auto metrics = std::get<0>(adapter_->metrics("crashed"));
	EXPECT_EQ(metrics.ready, 2u);
	EXPECT_EQ(metrics.inflight, 4u);
	EXPECT_TRUE(adapter_->lease_next("crashed", "worker", 30).leased);
}

TEST_F(FileSystemAdapterTest, LeasedMessagesAreNotRequeuedIfLeasesCannotBeListed)
{
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("held"))));
	ASSERT_TRUE(adapter_->lease_next("held", "worker", 30).leased);
	const auto leases = temp_dir_->path_obj() / "fs/meta/leases";

	block_folder(leases);
	const auto records = records_of([this]() { reopen(); });
	EXPECT_NE(records.find("cannot list " + leases.string()), std::string::npos) << records;
	EXPECT_EQ(std::get<0>(adapter_->metrics("held")).inflight, 1u);
	restore_folder(leases);

	// The folder is created with the first lease, so there is none if the daemon stopped just before.
	fs::remove_all(leases);
	reopen();
	EXPECT_EQ(std::get<0>(adapter_->metrics("held")).ready, 1u);
}

TEST_F(FileSystemAdapterTest, OpenSucceedsBesideFoldersThatCannotBeRequeued)
{
	// Queues are read in no particular order, so stopping at an error would miss some of the eight healthy ones.
	const auto root = temp_dir_->path_obj() / "fs";
	for (int index = 0; index < 8; ++index)
	{
		store_message(std::format("healthy-{}", index), "processing", 0);
	}
	store_message("damaged", "processing", 0);
	std::ofstream(root / "damaged/processing/0.json") << "{";
	store_message("no-inbox", "processing", 0);
	fs::remove(root / "no-inbox/inbox");
	store_message("unlistable", "processing", 0);
	block_folder(root / "unlistable/processing");
	// Stands for a folder that the daemon may not enter: the lookup below it fails, here for root too.
	fs::create_directory(root / "lost+found");
	fs::create_symlink("processing", root / "lost+found/processing");

	const auto records = records_of([this]() { reopen(); });

	for (int index = 0; index < 8; ++index)
	{
		EXPECT_EQ(std::get<0>(adapter_->metrics(std::format("healthy-{}", index))).ready, 1u) << index;
	}
	EXPECT_EQ(std::get<0>(adapter_->metrics("damaged")).ready, 1u);
	EXPECT_EQ(std::get<0>(adapter_->metrics("damaged")).inflight, 1u);
	EXPECT_EQ(std::get<0>(adapter_->metrics("no-inbox")).inflight, 1u);
	for (const std::string queue : { "damaged", "no-inbox", "unlistable" })
	{
		EXPECT_NE(records.find("Failed to look for messages without a lease in queue " + queue), std::string::npos) << records;
	}
	EXPECT_EQ(records.find("lost+found"), std::string::npos) << records;
}

// ---------------------------------------------------------------------------
// A folder of the store that cannot be listed is not the same as one without anything to do
// ---------------------------------------------------------------------------
TEST_F(FileSystemAdapterTest, UnlistableStoreFoldersAreReportedBySweeps)
{
	const auto root = temp_dir_->path_obj() / "fs";
	const auto names_folder = [](const std::optional<std::string>& error, const fs::path& folder)
	{
		return error.value_or("").starts_with(std::format("cannot list {}: ", folder.string()));
	};
	const auto error_of = [](const auto& result) { return std::get<1>(result).value_or("no error"); };

	// Nothing has been leased or moved to a DLQ yet, so these folders do not exist.
	EXPECT_EQ(error_of(adapter_->get_expired_inflight_messages()), "no error");
	EXPECT_EQ(error_of(adapter_->recover_expired_leases()), "no error");
	EXPECT_EQ(error_of(adapter_->purge_dlq_messages("absent", fs_now_ms())), "no error");

	ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("leased"))));
	ASSERT_TRUE(adapter_->lease_next("leased", "worker", 0).leased);
	const auto leases = root / "meta/leases";
	block_folder(leases);
	EXPECT_TRUE(names_folder(std::get<1>(adapter_->get_expired_inflight_messages()), leases));
	EXPECT_TRUE(names_folder(std::get<1>(adapter_->recover_expired_leases()), leases));
	restore_folder(leases);
	EXPECT_EQ(std::get<0>(adapter_->get_expired_inflight_messages()).size(), 1u);

	store_message("dead", "dlq", 0);
	const auto dlq = root / "dead/dlq";
	block_folder(dlq);
	EXPECT_TRUE(names_folder(std::get<1>(adapter_->purge_dlq_messages("dead", fs_now_ms())), dlq));
	restore_folder(dlq);
	EXPECT_EQ(error_of(adapter_->purge_dlq_messages("dead", fs_now_ms())), "no error");

	store_message("due", "delayed", 0);
	block_folder(root);
	EXPECT_TRUE(names_folder(std::get<1>(adapter_->process_delayed_messages()), root));
	EXPECT_TRUE(names_folder(std::get<1>(adapter_->purge_expired_messages()), root));
	fs::remove(root);
	EXPECT_EQ(error_of(adapter_->process_delayed_messages()), "no error");
	EXPECT_EQ(error_of(adapter_->purge_expired_messages()), "no error");
	fs::rename(root.string() + ".backup", root);
	EXPECT_EQ(std::get<0>(adapter_->process_delayed_messages()), 1);
}

// TC-FS-28: create_directories() returns false without an error if another program makes the folder first. On macOS a
// slash at the end of the path does the same. On Linux it does not, so there this test also passed before the fix.
TEST_F(FileSystemAdapterTest, FolderNamesWithSlashAreAccepted)
{
	auto config = make_fs_config(temp_dir_->path());
	config.filesystem.root = temp_dir_->path() + "/other/";
	FileSystemAdapter root_with_slash;
	auto [opened, open_error] = root_with_slash.open(config);
	EXPECT_TRUE(opened) << open_error.value_or("");

	config = make_fs_config(temp_dir_->path());
	config.filesystem.inbox_dir = "inbox/";
	FileSystemAdapter inbox_with_slash;
	ASSERT_TRUE(std::get<0>(inbox_with_slash.open(config)));
	auto [enqueued, enqueue_error] = inbox_with_slash.enqueue(make_envelope("slash"));
	EXPECT_TRUE(enqueued) << enqueue_error.value_or("");
	EXPECT_TRUE(inbox_with_slash.lease_next("slash", "worker", 30).leased);
}

// TC-FS-29: errors end up in responses and logs.
TEST_F(FileSystemAdapterTest, ParseErrorsDoNotQuoteTheStoredMessage)
{
	const auto envelope = make_envelope("damaged", R"({"password":"secret-value"})");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	const auto queue_dir = temp_dir_->path_obj() / "fs/damaged";
	const auto filename = envelope.message_id + ".json";
	std::string content;
	std::getline(std::ifstream(queue_dir / "inbox" / filename), content, '\0');
	const auto secret = content.find("secret");
	ASSERT_NE(secret, std::string::npos);
	std::ofstream(queue_dir / "inbox" / filename) << content.substr(0, secret + 8);
	const auto expect_hidden = [](const std::string& error)
	{
		EXPECT_EQ(error.find("secret"), std::string::npos) << error;
		EXPECT_NE(error.find("json error 101"), std::string::npos) << error;
	};

	fs::rename(queue_dir / "inbox" / filename, queue_dir / "processing" / filename);
	expect_hidden(records_of([this]() { reopen(); }));

	fs::rename(queue_dir / "processing" / filename, queue_dir / "dlq" / filename);
	expect_hidden(std::get<1>(adapter_->reprocess_dlq_message(envelope.key)).value_or("no error"));
}

// TC-FS-30: the message has been settled already, so only its lease is left.
TEST_F(FileSystemAdapterTest, MessageAtRetryLimitWithoutFileLosesItsLease)
{
	const auto processing = temp_dir_->path_obj() / "fs/settled/processing";
	for (const auto visibility : { 30, 0 })
	{
		const auto envelope = make_envelope("settled");
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		const auto result = adapter_->lease_next(envelope.queue, "worker", visibility);
		ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
		const auto settle = [&]()
		{
			return visibility > 0 ? adapter_->nack(*result.lease, "failed", true, 1, false) : adapter_->move_to_file(envelope.key, "swept");
		};

		// Someone may have moved the whole folder away for a while, and the message with it.
		fs::rename(processing, processing.string() + ".backup");
		EXPECT_FALSE(std::get<0>(settle())) << visibility;
		EXPECT_TRUE(fs::exists(lease_path(envelope))) << visibility;
		fs::rename(processing.string() + ".backup", processing);

		const auto filename = envelope.message_id + ".json";
		fs::rename(processing / filename, processing.parent_path() / "archive" / filename);
		auto [ok, error] = settle();
		EXPECT_TRUE(ok) << error.value_or("");
		EXPECT_FALSE(fs::exists(lease_path(envelope))) << visibility;
	}
	EXPECT_FALSE(fs::exists(temp_dir_->path_obj() / "failed"));
}

// TC-FS-31
TEST_F(FileSystemAdapterTest, SavedMessageThatCannotBeRemovedKeepsItsLease)
{
	if (geteuid() == 0)
	{
		GTEST_SKIP() << "Nothing is closed to root";
	}

	const auto envelope = make_envelope("stuck");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	ASSERT_TRUE(adapter_->lease_next(envelope.queue, "worker", 0).leased);
	const auto processing = temp_dir_->path_obj() / "fs/stuck/processing";
	fs::permissions(processing, fs::perms::owner_read | fs::perms::owner_exec);
	const auto [first, first_error] = adapter_->move_to_file(envelope.key, "swept");
	fs::permissions(processing, fs::perms::owner_all);
	EXPECT_FALSE(first);
	EXPECT_TRUE(fs::exists(lease_path(envelope)));

	auto [ok, error] = adapter_->move_to_file(envelope.key, "swept");
	EXPECT_TRUE(ok) << error.value_or("");
	EXPECT_FALSE(fs::exists(lease_path(envelope)));
	EXPECT_TRUE(fs::is_empty(processing));
	EXPECT_TRUE(fs::exists(temp_dir_->path_obj() / "failed/stuck" / (envelope.message_id + ".json")));
}

// TC-FS-32: the message is on a disk that is away for a while, so its lease must not be taken for a stale one.
TEST_F(FileSystemAdapterTest, LeaseStaysWhileProcessingFolderCannotBeReached)
{
	using settle_callback = std::function<std::tuple<bool, std::optional<std::string>>(const std::string&)>;
	const std::vector<std::pair<std::string, settle_callback>> settles = {
		{ "retry now", [this](const std::string& key) { return adapter_->delay_message(key, 0); } },
		{ "retry later", [this](const std::string& key) { return adapter_->delay_message(key, 60000); } },
		{ "dlq", [this](const std::string& key) { return adapter_->move_to_dlq(key, "swept"); } },
		{ "file", [this](const std::string& key) { return adapter_->move_to_file(key, "swept"); } }
	};
	const auto processing = temp_dir_->path_obj() / "fs/away/processing";
	const auto backup = processing.string() + ".backup";
	for (const auto& [name, settle] : settles)
	{
		const auto envelope = make_envelope("away");
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		ASSERT_TRUE(adapter_->lease_next(envelope.queue, "worker", 0).leased) << name;

		fs::rename(processing, backup);
		fs::create_symlink("nowhere", processing);
		EXPECT_FALSE(std::get<0>(settle(envelope.key))) << name;
		EXPECT_TRUE(fs::exists(lease_path(envelope))) << name;
		fs::remove(processing);
		std::ofstream(processing) << "not a folder";
		EXPECT_FALSE(std::get<0>(settle(envelope.key))) << name;
		EXPECT_TRUE(fs::exists(lease_path(envelope))) << name;
		fs::remove(processing);
		fs::rename(backup, processing);

		auto [ok, error] = settle(envelope.key);
		EXPECT_TRUE(ok) << name << ": " << error.value_or("");
		EXPECT_FALSE(fs::exists(lease_path(envelope))) << name;
		EXPECT_TRUE(fs::is_empty(processing)) << name;
		if (name == "retry now")
		{
			const auto result = adapter_->lease_next(envelope.queue, "worker", 30);
			ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("no message");
			EXPECT_TRUE(std::get<0>(adapter_->ack(*result.lease)));
		}
	}
	const auto metrics = std::get<0>(adapter_->metrics("away"));
	EXPECT_EQ(metrics.delayed, 1u);
	EXPECT_EQ(metrics.dlq, 1u);
	EXPECT_EQ(metrics.inflight, 0u);
}

// TC-FS-33: a crash can leave the expired lease of a message that is back in inbox/, so the sweep lists a message that can be leased.
TEST_F(FileSystemAdapterTest, SweepDoesNotTakeBackMessageThatWasLeasedAgain)
{
	using settle_callback = std::function<std::tuple<bool, std::optional<std::string>>(const std::string&)>;
	const std::vector<std::pair<std::string, settle_callback>> settles = {
		{ "retry-later", [this](const std::string& key) { return adapter_->delay_message(key, 60000); } },
		{ "retry-now", [this](const std::string& key) { return adapter_->delay_message(key, 0); } },
		{ "dlq", [this](const std::string& key) { return adapter_->move_to_dlq(key, "swept"); } }
	};
	for (const auto& [queue, settle] : settles)
	{
		SCOPED_TRACE(queue);
		const auto envelope = make_envelope(queue);
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		ASSERT_TRUE(adapter_->lease_next(queue, "crashed", 0).leased);
		const auto queue_dir = temp_dir_->path_obj() / "fs" / queue;
		const auto filename = envelope.message_id + ".json";
		fs::rename(queue_dir / "processing" / filename, queue_dir / "inbox" / filename);

		const auto expired = std::get<0>(adapter_->get_expired_inflight_messages());
		ASSERT_EQ(expired.size(), 1u);
		ASSERT_EQ(expired[0].message_key, envelope.key);
		const auto leased = adapter_->lease_next(queue, "worker", 30);
		ASSERT_TRUE(leased.lease.has_value()) << leased.error.value_or("no message");

		const auto [ok, error] = settle(expired[0].message_key);
		EXPECT_FALSE(ok);
		EXPECT_EQ(error.value_or("no error"), "message has no expired lease");
		EXPECT_TRUE(fs::exists(queue_dir / "processing" / filename));
		const auto [acked, ack_error] = adapter_->ack(*leased.lease);
		EXPECT_TRUE(acked) << ack_error.value_or("");
	}
}

// TC-FS-34: the lease may still be valid, so the consumer has to try again instead of giving the message up.
TEST_F(FileSystemAdapterTest, UnreadableLeaseIsNotARefusedLease)
{
	const auto envelope = make_envelope("held");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	const auto leased = adapter_->lease_next(envelope.queue, "worker", 30);
	ASSERT_TRUE(leased.lease.has_value()) << leased.error.value_or("no message");
	const auto file = lease_path(envelope);
	const auto folder = file.parent_path();
	// Only the log says which file it is and what is wrong with it.
	const auto expect_logged = [&](const std::string& problem, const std::string& cause) -> void
	{
		const auto records = records_of([&]() -> void
			{
				for (const auto& [ok, error] : { adapter_->ack(*leased.lease), adapter_->extend_lease(*leased.lease, 30),
						 adapter_->nack(*leased.lease, "failed", true), adapter_->nack(*leased.lease, "failed", false) })
				{
					EXPECT_FALSE(ok) << problem;
					EXPECT_EQ(error.value_or("no error"), "cannot read lease") << problem;
				}
			});
		const auto expected = std::format(R"("Cannot read the lease of message {}: {}","message_type":"ERROR")", envelope.key, cause);
		EXPECT_NE(records.find(expected), std::string::npos) << problem << ": " << records;
		EXPECT_EQ(records.find(leased.lease->lease_id.substr(0, 8)), std::string::npos) << problem << ": " << records;
	};
	const auto expect_error = [&](const std::string& problem) -> void { expect_logged(problem, std::format("cannot open file: {}", file.string())); };

	fs::rename(folder, folder.string() + ".backup");
	expect_error("missing folder");
	const auto processing = temp_dir_->path_obj() / "fs" / envelope.queue / "processing";
	fs::rename(processing, processing.string() + ".backup");
	fs::create_directory(processing);
	expect_error("missing folder and empty processing folder");
	fs::remove(processing);
	fs::rename(processing.string() + ".backup", processing);
	const auto other = make_envelope(envelope.queue);
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(other)));
	ASSERT_TRUE(adapter_->lease_next(other.queue, "worker", 30).leased);
	ASSERT_TRUE(fs::is_directory(folder));
	expect_error("folder created again by another lease");
	fs::remove_all(folder);
	fs::rename(folder.string() + ".backup", folder);

	fs::rename(file, file.string() + ".backup");
	expect_error("missing file");
	fs::rename(processing, processing.string() + ".backup");
	expect_error("missing file and processing folder");
	fs::rename(processing.string() + ".backup", processing);
	fs::create_symlink(file.filename(), file);
	expect_error("link to itself");
	fs::remove(file);
	std::string content;
	std::getline(std::ifstream(file.string() + ".backup"), content, '\0');
	const auto lease_id = content.find(leased.lease->lease_id);
	ASSERT_NE(lease_id, std::string::npos);
	std::ofstream(file) << content.substr(0, lease_id + 8);
	expect_logged("damaged file", std::format("lease meta parse error: {}: json error 101", file.string()));
	fs::rename(file.string() + ".backup", file);

	const auto [ok, error] = adapter_->ack(*leased.lease);
	EXPECT_TRUE(ok) << error.value_or("");
}

// TC-FS-35: leases outlive the daemon, so every build must give them the same names.
TEST_F(FileSystemAdapterTest, FileNamesOfLongQueueNamesAreFixed)
{
	const auto make_message = [](const std::string& queue) -> MessageEnvelope
	{
		auto envelope = make_envelope(queue);
		envelope.message_id = "0123-4567-89AB-CDEF-0123";
		envelope.key = std::format("msg:{}:{}", queue, envelope.message_id);
		return envelope;
	};
	const auto meta = temp_dir_->path_obj() / "fs/meta";
	const std::string half(127, 'q');
	const std::vector<std::pair<MessageEnvelope, fs::path>> messages = {
		{ make_message(std::string(217, 'q')), lease_path(make_message(std::string(217, 'q'))).filename() },
		{ make_message(half + "q" + half), "long_79cf99a4c527d747_0123-4567-89AB-CDEF-0123.json" },
		{ make_message(half + "r" + half), "long_4257bbdc8648e878_0123-4567-89AB-CDEF-0123.json" }
	};
	for (const auto& [message, name] : messages)
	{
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
		const auto result = adapter_->lease_next(message.queue, "worker", 0);
		ASSERT_TRUE(result.leased) << result.error.value_or("no message");
		EXPECT_TRUE(fs::exists(meta / "leases" / name)) << name;
	}
	for (const auto& [message, name] : messages)
	{
		const auto [ok, error] = adapter_->delay_message(message.key, 60000);
		EXPECT_TRUE(ok) << error.value_or("");
		EXPECT_FALSE(fs::exists(meta / "leases" / name)) << name;
		EXPECT_TRUE(fs::exists(meta / "delayed" / name)) << name;
	}

	const std::string queue(255, 'q');
	QueuePolicy policy;
	policy.visibility_timeout_sec = 45;
	const auto [saved, save_error] = adapter_->save_policy(queue, policy);
	EXPECT_TRUE(saved) << save_error.value_or("");
	reopen();
	const auto loaded = std::get<0>(adapter_->load_policy(queue));
	ASSERT_TRUE(loaded.has_value());
	EXPECT_EQ(loaded->visibility_timeout_sec, 45);
}

// TC-FS-36: the leases of a batch that ends with an error have been issued, so they are returned with it.
TEST_F(FileSystemAdapterTest, BatchReportsProblemsBesideItsLeases)
{
	const std::string queue = "batch";
	const auto queue_dir = temp_dir_->path_obj() / "fs" / queue;
	std::vector<std::string> ids;
	for (const int age_ms : { 5000, 4000, 3000, 2000, 1000 })
	{
		auto envelope = make_envelope(queue);
		envelope.available_at_ms -= age_ms;
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		ids.push_back(envelope.message_id);
	}
	std::ofstream(queue_dir / "inbox" / (ids[0] + ".json")) << "{}";
	const auto lease_batch = [&](int32_t max_messages) -> std::pair<std::vector<std::string>, std::optional<std::string>>
	{
		const auto [results, error] = adapter_->batch_lease_next(queue, "worker", 30, max_messages);
		std::vector<std::string> leased;
		for (const auto& result : results)
		{
			leased.push_back(result.message.value_or(MessageEnvelope{}).message_id);
		}
		return { leased, error };
	};

	// The damaged file does not matter while there are enough others.
	EXPECT_EQ(lease_batch(1), (std::pair{ std::vector{ ids[1] }, std::optional<std::string>() }));

	const auto blocker = queue_dir / "processing" / (ids[3] + ".json");
	fs::create_directories(blocker / "in_use");
	const auto [leased, move_error] = lease_batch(10);
	EXPECT_EQ(leased, std::vector{ ids[2] });
	EXPECT_TRUE(move_error.value_or("no error").starts_with("move failed: ")) << move_error.value_or("no error");
	fs::remove_all(blocker);

	// It does not matter either if there are just enough, only if a message is lacking.
	EXPECT_EQ(lease_batch(2), (std::pair{ std::vector{ ids[3], ids[4] }, std::optional<std::string>() }));
	const auto last = make_envelope(queue);
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(last)));
	EXPECT_EQ(lease_batch(2), (std::pair{ std::vector{ last.message_id }, std::optional<std::string>("invalid stored envelope") }));
	EXPECT_EQ(lease_batch(1), (std::pair{ std::vector<std::string>(), std::optional<std::string>("invalid stored envelope") }));
}

// TC-FS-37: a message with the same ID may be in the folder that cannot be reached.
TEST_F(FileSystemAdapterTest, MessageIsRefusedIfItsIdCannotBeChecked)
{
	const auto envelope = make_envelope("away");
	const auto queue_dir = temp_dir_->path_obj() / "fs/away";
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope(envelope.queue))));
	for (const std::string folder : { "processing", "delayed", "dlq" })
	{
		block_folder(queue_dir / folder);
		const auto [ok, error] = adapter_->enqueue(envelope);
		EXPECT_FALSE(ok) << folder;
		EXPECT_EQ(error, std::format("cannot look for the message ID in {}", folder));
		EXPECT_FALSE(fs::exists(queue_dir / "inbox" / (envelope.message_id + ".json"))) << folder;
		restore_folder(queue_dir / folder);
	}

	const auto [ok, error] = adapter_->enqueue(envelope);
	EXPECT_TRUE(ok) << error.value_or("");
}

// TC-FS-38: a message in inbox can be due in the future if the clock was set back after it had become due.
TEST_F(FileSystemAdapterTest, MessageInInboxWaitsUntilItIsDue)
{
	const auto envelope = make_envelope("early");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
	const auto path = temp_dir_->path_obj() / "fs/early/inbox" / (envelope.message_id + ".json");
	auto stored = nlohmann::json::parse(std::ifstream(path));
	stored["availableAt"] = envelope.available_at_ms + 60000;
	std::ofstream(path) << stored.dump();

	const auto single = adapter_->lease_next(envelope.queue, "worker", 30);
	EXPECT_FALSE(single.leased);
	EXPECT_EQ(single.error, std::nullopt);
	const auto [batch, error] = adapter_->batch_lease_next(envelope.queue, "worker", 30, 10);
	EXPECT_TRUE(batch.empty());
	EXPECT_EQ(error, std::nullopt);

	stored["availableAt"] = envelope.available_at_ms;
	std::ofstream(path) << stored.dump();
	EXPECT_TRUE(adapter_->lease_next(envelope.queue, "worker", 30).leased);
}

// TC-FS-39: a short list must not read the whole DLQ, but has to be the same as if it had.
TEST_F(FileSystemAdapterTest, DlqListReadsOnlyTheLatestFiles)
{
	const auto dlq_file = [this](const std::string& id) -> fs::path { return temp_dir_->path_obj() / "fs/dead/dlq" / (id + ".json"); };
	const auto listed = [this](int32_t limit) -> std::string
	{
		const auto [messages, error] = adapter_->list_dlq_messages("dead", limit);
		EXPECT_EQ(error, std::nullopt);
		std::string ids;
		for (const auto& message : messages)
		{
			ids += message.message_key.substr(message.message_key.rfind(':') + 1);
		}
		return ids;
	};

	// The names are in another order than the times.
	for (const std::string id : { "b", "d", "a", "c" })
	{
		auto envelope = make_envelope("dead");
		envelope.message_id = id;
		envelope.key = "msg:dead:" + id;
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(envelope)));
		ASSERT_TRUE(std::get<0>(adapter_->nack(adapter_->lease_next("dead", "worker", 30).lease.value_or(LeaseToken{}), "failed", false)));
		std::this_thread::sleep_for(std::chrono::milliseconds(2));
	}

	// Some file systems cannot tell the times of these files apart.
	const auto now = fs::file_time_type::clock::now();
	for (const std::string id : { "a", "b", "c", "d" })
	{
		fs::last_write_time(dlq_file(id), now);
	}
	EXPECT_EQ(listed(1), "c");
	EXPECT_EQ(listed(3), "cad");

	// A damaged file does not take the place of a message.
	std::ofstream(dlq_file("c")) << "{";
	fs::last_write_time(dlq_file("d"), now - std::chrono::seconds(10));
	fs::last_write_time(dlq_file("b"), now - std::chrono::seconds(20));
	EXPECT_EQ(listed(2), "ad");

	// This entry would be the first one if its file, the oldest, were read.
	auto stored = nlohmann::json::parse(std::ifstream(dlq_file("b")));
	stored["dlqAt"] = stored.at("dlqAt").get<int64_t>() + 60000;
	std::ofstream(dlq_file("b")) << stored.dump();
	fs::last_write_time(dlq_file("b"), now - std::chrono::seconds(20));
	EXPECT_EQ(listed(2), "ad");
	EXPECT_EQ(listed(-1), "bad");
}

// TC-FS-40: a message takes up room in every state, but only a publish can be refused.
TEST_F(FileSystemAdapterTest, FullQueueRefusesOnlyPublishes)
{
	using states = std::vector<uint64_t>;
	const std::string queue = "full";
	const std::string error = "queue is full: 1 more would exceed filesystem.maxMessagesPerQueue (4) with ready 1, inflight 1, delayed 1, dlq 1";
	const auto lease = [&](int32_t visibility_timeout_sec) -> LeaseToken
	{
		return adapter_->lease_next(queue, "worker", visibility_timeout_sec).lease.value_or(LeaseToken{});
	};
	EXPECT_NE(records_of([this]() -> void { reopen(4); }).find("maxMessagesPerQueue: 4"), std::string::npos);

	ASSERT_EQ(publish_error(queue), std::nullopt);
	// A write that was cut short leaves such a file, which is no message.
	std::ofstream(temp_dir_->path_obj() / "fs/full/inbox/cut-short.json.tmp") << "{";
	const auto dead = lease(30);
	ASSERT_TRUE(std::get<0>(adapter_->nack(dead, "failed", false)));
	ASSERT_EQ(publish_error(queue), std::nullopt);
	const auto held = lease(30);
	ASSERT_EQ(publish_error(queue, 300), std::nullopt);
	ASSERT_EQ(publish_error(queue), std::nullopt);
	EXPECT_EQ(publish_error(queue), error);
	EXPECT_EQ(publish_error(queue, 60000), error);
	EXPECT_EQ(counts(queue), (states{ 1, 1, 1, 1 }));
	EXPECT_EQ(publish_error("other"), std::nullopt);

	// The files count, not what the adapter remembers.
	reopen(4);
	EXPECT_EQ(publish_error(queue), error);

	EXPECT_TRUE(std::get<0>(adapter_->nack(held, "again", true)));
	EXPECT_EQ(counts(queue), (states{ 2, 0, 1, 1 }));
	EXPECT_TRUE(std::get<0>(adapter_->move_to_dlq(lease(0).message_key, "expired")));
	EXPECT_EQ(counts(queue), (states{ 1, 0, 1, 2 }));
	EXPECT_TRUE(std::get<0>(adapter_->reprocess_dlq_message(dead.message_key)));
	std::this_thread::sleep_for(std::chrono::milliseconds(310));
	EXPECT_EQ(std::get<0>(adapter_->process_delayed_messages()), 1);
	EXPECT_EQ(counts(queue), (states{ 3, 0, 0, 1 }));
	EXPECT_TRUE(publish_error(queue).value_or("").starts_with(queue_full));

	// An acknowledged message is only kept in archive, which does not count.
	EXPECT_TRUE(std::get<0>(adapter_->ack(lease(30))));
	EXPECT_EQ(publish_error(queue), std::nullopt);
	EXPECT_TRUE(publish_error(queue).value_or("").starts_with(queue_full));

	reopen(3);
	EXPECT_TRUE(publish_error(queue).value_or("").starts_with(queue_full));
	EXPECT_EQ(counts(queue), (states{ 3, 0, 0, 1 }));
	reopen(0);
	EXPECT_EQ(publish_error(queue), std::nullopt);
}

// TC-FS-40
TEST_F(FileSystemAdapterTest, PurgedMessagesMakeRoom)
{
	reopen(2);
	store_message("full", "inbox", fs_now_ms() - 1000);
	store_message("full", "delayed", fs_now_ms() - 1000);
	EXPECT_TRUE(publish_error("full").value_or("").starts_with(queue_full));
	EXPECT_EQ(std::get<0>(adapter_->purge_expired_messages()), 2);
	EXPECT_EQ(publish_error("full"), std::nullopt);
}

// TC-FS-41: whoever publishes a batch that does not fit can send all of it again.
TEST_F(FileSystemAdapterTest, BatchWithoutRoomIsRefusedAsAWhole)
{
	using result = std::tuple<int32_t, std::optional<std::string>>;
	const auto publish = [this](const std::vector<std::string>& queues) -> result
	{
		std::vector<MessageEnvelope> messages;
		for (const auto& queue : queues)
		{
			messages.push_back(make_envelope(queue));
		}
		return adapter_->batch_enqueue(messages);
	};
	const auto refusal = [](int32_t count, int32_t ready) -> result
	{
		return { 0, std::format("queue is full: {} more would exceed filesystem.maxMessagesPerQueue (3) with ready {}, inflight 0, delayed 0, dlq 0", count, ready) };
	};
	const auto ready = [this](const std::string& queue) -> uint64_t { return counts(queue).front(); };
	reopen(3);

	EXPECT_EQ(publish({ "full", "full" }), (result{ 2, std::nullopt }));
	EXPECT_EQ(publish({ "full", "full" }), refusal(2, 2));
	EXPECT_EQ(ready("full"), 2u);
	EXPECT_EQ(publish({ "full" }), (result{ 1, std::nullopt }));

	// One queue without room is enough, wherever it stands in the batch.
	EXPECT_EQ(publish({ "a", "full", "z" }), refusal(1, 3));
	EXPECT_EQ(publish({ "a", "a", "a", "a" }), refusal(4, 0));
	EXPECT_EQ(ready("a") + ready("z"), 0u);
	EXPECT_EQ(publish({ "a", "z", "a", "z", "a" }), (result{ 5, std::nullopt }));

	// Any other failure leaves the rest of the batch stored.
	const auto message = make_envelope("ids");
	EXPECT_EQ(adapter_->batch_enqueue({ message, message, make_envelope("ids") }), (result{ 2, "message ID already exists" }));
	EXPECT_EQ(ready("ids"), 2u);
}

// TC-FS-42: a queue that cannot be counted may have room, so its publisher must not be told that it is full.
TEST_F(FileSystemAdapterTest, QueueThatCannotBeCountedIsNotFull)
{
	const auto folder = temp_dir_->path_obj() / "fs/away/dlq";
	reopen(3);
	ASSERT_EQ(publish_error("away"), std::nullopt);
	block_folder(folder);
	const std::string count_error = "cannot count the messages in the queue";

	// Counting takes long in a large queue, so it is left out while there is certainly room.
	EXPECT_EQ(publish_error("away"), "cannot look for the message ID in dlq");
	EXPECT_EQ(publish_error("away"), "cannot look for the message ID in dlq");
	// Only the log names the path.
	const auto records = records_of([&]() -> void { EXPECT_EQ(publish_error("away"), count_error); });
	EXPECT_NE(records.find("Cannot count the messages in queue away: cannot list " + folder.string()), std::string::npos) << records;
	EXPECT_EQ(adapter_->batch_enqueue({ make_envelope("away") }), (std::tuple{ 0, std::optional(count_error) }));
	// Nothing is known about a queue at the start.
	reopen(10);
	EXPECT_EQ(publish_error("away"), count_error);

	restore_folder(folder);
	EXPECT_EQ(publish_error("away"), std::nullopt);
	EXPECT_EQ(counts("away"), (std::vector<uint64_t>{ 2, 0, 0, 0 }));
}

TEST_F(FileSystemAdapterTest, AttemptMustBeSavedBeforeDelivery)
{
	const auto message = make_envelope("jobs");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
	const auto blocker = temp_dir_->path_obj() / "fs/jobs/processing" / (message.message_id + ".json.tmp");
	fs::create_directories(blocker / "in_use");

	const auto refused = adapter_->lease_next("jobs", "worker", 30);
	EXPECT_FALSE(refused.leased);
	EXPECT_FALSE(refused.lease.has_value());
	EXPECT_TRUE(refused.error.has_value());
	EXPECT_FALSE(fs::exists(lease_path(message)));
	EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 1, 0, 0, 0 }));

	const auto first = make_envelope("jobs", "{}", 1);
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(first)));
	const auto [batch, error] = adapter_->batch_lease_next("jobs", "worker", 30, 2);
	EXPECT_TRUE(error.has_value());
	ASSERT_EQ(batch.size(), 1u);
	ASSERT_TRUE(batch.front().lease.has_value());
	EXPECT_EQ(batch.front().lease->message_key, first.key);
	EXPECT_TRUE(std::get<0>(adapter_->ack(*batch.front().lease)));
	EXPECT_FALSE(fs::exists(lease_path(message)));

	fs::remove_all(blocker);
	reopen();
	for (int attempt : { 1, 2 })
	{
		const auto result = adapter_->lease_next("jobs", "worker", 30);
		ASSERT_TRUE(result.lease && result.message) << result.error.value_or("");
		EXPECT_EQ(result.message->attempt, attempt);
		EXPECT_EQ(result.message->payload_json, message.payload_json);
		ASSERT_TRUE(std::get<0>(adapter_->nack(*result.lease, "failed", true, 2)));
	}
	EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 0, 0, 0, 1 }));
}

TEST_F(FileSystemAdapterTest, FailedBackoffWriteKeepsExpiredLease)
{
	const auto message = make_envelope("jobs");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
	ASSERT_TRUE(adapter_->lease_next("jobs", "worker", 0).leased);
	const auto blocker = temp_dir_->path_obj() / "fs/jobs/processing" / (message.message_id + ".json.tmp");
	fs::create_directories(blocker / "in_use");

	const auto [delayed, error] = adapter_->delay_message(message.key, 60000);
	EXPECT_FALSE(delayed);
	EXPECT_TRUE(error.has_value());
	EXPECT_EQ(std::get<0>(adapter_->process_delayed_messages()), 0);
	EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 0, 1, 0, 0 }));
	EXPECT_TRUE(fs::exists(lease_path(message)));

	fs::remove_all(blocker);
	reopen();
	ASSERT_TRUE(std::get<0>(adapter_->delay_message(message.key, 60000)));
	EXPECT_EQ(std::get<0>(adapter_->process_delayed_messages()), 0);
	EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 0, 0, 1, 0 }));
	EXPECT_FALSE(fs::exists(lease_path(message)));
}

TEST_F(FileSystemAdapterTest, FailedDlqWriteCanBeRetriedWithTheSameLease)
{
	for (int visibility : { 0, 30 })
	{
		const auto message = make_envelope("jobs");
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
		const auto result = adapter_->lease_next("jobs", "worker", visibility);
		ASSERT_TRUE(result.lease);
		const auto move = [&]()
		{
			return visibility == 0 ? adapter_->move_to_dlq(message.key, "expired") : adapter_->nack(*result.lease, "rejected", false);
		};
		const auto blocker = temp_dir_->path_obj() / "fs/jobs/processing" / (message.message_id + ".json.tmp");
		fs::create_directories(blocker / "in_use");
		const auto [moved, error] = move();
		EXPECT_FALSE(moved);
		EXPECT_TRUE(error.has_value());
		EXPECT_TRUE(fs::exists(lease_path(message)));
		EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 0, 1, 0, 0 }));

		fs::remove_all(blocker);
		ASSERT_TRUE(std::get<0>(move()));
		const auto entries = std::get<0>(adapter_->list_dlq_messages("jobs", 1));
		ASSERT_EQ(entries.size(), 1u);
		EXPECT_EQ(entries.front().reason, visibility == 0 ? "expired" : "rejected");
		EXPECT_GT(entries.front().dlq_at_ms, 0);
		EXPECT_EQ(std::get<0>(adapter_->purge_dlq_messages("jobs", fs_now_ms())), 1);
	}
}

TEST_F(FileSystemAdapterTest, ReprocessRefusesUndeliverableEnvelope)
{
	const auto message = make_envelope("jobs");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
	ASSERT_TRUE(adapter_->lease_next("jobs", "worker", 0).leased);
	ASSERT_TRUE(std::get<0>(adapter_->move_to_dlq(message.key, "expired")));
	const auto file = temp_dir_->path_obj() / "fs/jobs/dlq" / (message.message_id + ".json");
	const auto original = nlohmann::json::parse(std::ifstream(file));
	for (const std::string field : { "payload", "key", "messageId", "queue" })
	{
		auto damaged = original;
		damaged.erase(field);
		std::ofstream(file) << damaged;
		EXPECT_FALSE(std::get<0>(adapter_->reprocess_dlq_message(message.key, 60))) << field;
		ASSERT_TRUE(fs::exists(file));
		EXPECT_EQ(nlohmann::json::parse(std::ifstream(file)), damaged);
	}
	std::ofstream(file) << original;
	EXPECT_TRUE(std::get<0>(adapter_->reprocess_dlq_message(message.key, 60)));
	EXPECT_TRUE(adapter_->lease_next("jobs", "worker", 30).leased);
}

TEST_F(FileSystemAdapterTest, FailedReprocessPreservesDlqRecord)
{
	const auto message = make_envelope("jobs");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
	ASSERT_TRUE(adapter_->lease_next("jobs", "worker", 0).leased);
	ASSERT_TRUE(std::get<0>(adapter_->move_to_dlq(message.key, "expired")));
	const auto queue = temp_dir_->path_obj() / "fs/jobs";
	const auto file = queue / "dlq" / (message.message_id + ".json");
	const auto original = nlohmann::json::parse(std::ifstream(file));
	block_folder(queue / "inbox");
	EXPECT_FALSE(std::get<0>(adapter_->reprocess_dlq_message(message.key, 60)));
	EXPECT_EQ(nlohmann::json::parse(std::ifstream(file)), original);
	restore_folder(queue / "inbox");
	EXPECT_TRUE(std::get<0>(adapter_->reprocess_dlq_message(message.key, 60)));
	EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 1, 0, 0, 0 }));
}

TEST_F(FileSystemAdapterTest, InvalidIdentityOrAttemptDoesNotBlockTheNextMessage)
{
	const auto damaged = make_envelope("jobs", "{}", 1);
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(damaged)));
	const auto file = temp_dir_->path_obj() / "fs/jobs/inbox" / (damaged.message_id + ".json");
	const auto original = nlohmann::json::parse(std::ifstream(file));
	for (const auto& change : nlohmann::json::array({ { { "messageId", "" } }, { { "queue", "other" } }, { { "key", "" } },
		{ { "attempt", -1 } }, { { "attempt", 2147483647 } }, { { "attempt", 4294967296LL } }, { { "attempt", 1.5 } } }))
	{
		auto stored = original;
		stored.update(change);
		std::ofstream(file) << stored;
		const auto next = make_envelope("jobs");
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(next)));
		const auto result = adapter_->lease_next("jobs", "worker", 30);
		ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("");
		ASSERT_EQ(result.lease->message_key, next.key) << change;
		ASSERT_TRUE(std::get<0>(adapter_->ack(*result.lease)));
		EXPECT_TRUE(adapter_->lease_next("jobs", "worker", 30).error.has_value());
		ASSERT_TRUE(fs::exists(file));
	}
	std::ofstream(file) << original;
	EXPECT_TRUE(adapter_->lease_next("jobs", "worker", 30).leased);
}

TEST_F(FileSystemAdapterTest, FailedDlqMoveKeepsTheOriginalListOrder)
{
	if (::geteuid() == 0)
	{
		GTEST_SKIP() << "root can write to a read-only folder";
	}
	const auto queue = temp_dir_->path_obj() / "fs/jobs";
	const auto first = make_envelope("jobs");
	const auto second = make_envelope("jobs");
	for (const auto& entry : { first, second })
	{
		ASSERT_TRUE(std::get<0>(adapter_->enqueue(entry)));
		ASSERT_TRUE(adapter_->lease_next("jobs", "worker", 0).leased);
		ASSERT_TRUE(std::get<0>(adapter_->move_to_dlq(entry.key, "failed")));
		std::this_thread::sleep_for(std::chrono::milliseconds(2));
	}
	const auto file = queue / "dlq" / (first.message_id + ".json");
	const auto original = nlohmann::json::parse(std::ifstream(file));
	const auto modified = fs::last_write_time(file);
	fs::permissions(queue / "inbox", fs::perms::owner_read | fs::perms::owner_exec);
	const auto [ok, error] = adapter_->reprocess_dlq_message(first.key, 60);
	fs::permissions(queue / "inbox", fs::perms::owner_all);
	EXPECT_FALSE(ok);
	EXPECT_TRUE(error.has_value());
	EXPECT_EQ(nlohmann::json::parse(std::ifstream(file)), original);
	EXPECT_EQ(fs::last_write_time(file), modified);
	const auto latest = std::get<0>(adapter_->list_dlq_messages("jobs", 1));
	ASSERT_EQ(latest.size(), 1u);
	EXPECT_EQ(latest.front().message_key, second.key);
}

TEST_F(FileSystemAdapterTest, IncompleteAttemptAndUnusableKeysAreNotLeased)
{
	const auto message = make_envelope("jobs");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
	const auto file = temp_dir_->path_obj() / "fs/jobs/inbox" / (message.message_id + ".json");
	auto stored = nlohmann::json::parse(std::ifstream(file));
	stored.erase("attempt");
	std::ofstream(file) << stored;
	EXPECT_FALSE(adapter_->lease_next("jobs", "worker", 30).leased);
	stored["attempt"] = 1;
	for (const std::string id : { "bad id", ".", "..", "a:b" })
	{
		stored["messageId"] = id;
		stored["key"] = "msg:jobs:" + id;
		std::ofstream(file.parent_path() / (id + ".json")) << stored;
		EXPECT_FALSE(adapter_->lease_next("jobs", "worker", 30).leased) << id;
	}
	const auto next = make_envelope("jobs");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(next)));
	const auto lease = adapter_->lease_next("jobs", "worker", 30);
	ASSERT_TRUE(lease.lease.has_value());
	EXPECT_EQ(lease.lease->message_key, next.key);
	EXPECT_TRUE(std::get<0>(adapter_->ack(*lease.lease)));
}

TEST_F(FileSystemAdapterTest, InconsistentLeaseIsKeptUntilRepaired)
{
	const auto message = make_envelope("jobs");
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(make_envelope("other"))));
	ASSERT_TRUE(adapter_->lease_next(message.queue, "worker", 0).leased);
	const auto file = lease_path(message);
	const auto original = nlohmann::json::parse(std::ifstream(file));
	for (const auto& change : nlohmann::json::array({ { { "queue", "other" } }, { { "messageKey", "msg:jobs:other" } },
		{ { "attempt", -1 } }, { { "attempt", 4294967297LL } }, { { "leaseUntil", 0.5 } } }))
	{
		auto damaged = original;
		damaged.update(change);
		std::ofstream(file) << damaged;
		EXPECT_TRUE(std::get<0>(adapter_->get_expired_inflight_messages()).empty()) << change;
		EXPECT_FALSE(std::get<0>(adapter_->delay_message(message.key, 0))) << change;
		EXPECT_EQ(std::get<0>(adapter_->recover_expired_leases()), 0) << change;
		EXPECT_TRUE(fs::exists(file)) << change;
		EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 0, 1, 0, 0 }));
	}
	const auto healthy = adapter_->lease_next("other", "worker", 0);
	ASSERT_TRUE(healthy.lease.has_value());
	const auto [expired, scan_error] = adapter_->get_expired_inflight_messages();
	EXPECT_TRUE(scan_error.has_value());
	ASSERT_EQ(expired.size(), 1u);
	EXPECT_EQ(expired.front().message_key, healthy.lease->message_key);
	const auto [recovered, recovery_error] = adapter_->recover_expired_leases();
	EXPECT_TRUE(recovery_error.has_value());
	EXPECT_EQ(recovered, 1);
	EXPECT_TRUE(fs::exists(file));
	EXPECT_EQ(counts("other"), (std::vector<uint64_t>{ 1, 0, 0, 0 }));

	std::ofstream(file) << original;
	EXPECT_EQ(std::get<0>(adapter_->get_expired_inflight_messages()).size(), 1u);
	EXPECT_TRUE(std::get<0>(adapter_->delay_message(message.key, 0)));
	EXPECT_FALSE(fs::exists(file));
	EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 1, 0, 0, 0 }));
}

TEST_F(FileSystemAdapterTest, MetaQueueCountsOnlyItsOwnDelayedMessages)
{
	reopen(1);
	ASSERT_FALSE(publish_error("other", 60000).has_value());
	ASSERT_FALSE(publish_error(std::string(240, 'q'), 60000).has_value());
	EXPECT_EQ(counts("meta"), (std::vector<uint64_t>{ 0, 0, 0, 0 }));

	auto own = make_envelope("meta");
	own.available_at_ms += 60000;
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(own)));
	reopen(1);
	EXPECT_EQ(counts("meta"), (std::vector<uint64_t>{ 0, 0, 1, 0 }));
	EXPECT_TRUE(publish_error("meta").has_value());
	EXPECT_EQ(counts("other"), (std::vector<uint64_t>{ 0, 0, 1, 0 }));

	const auto path = temp_dir_->path_obj() / "fs/meta/delayed" / (own.message_id + ".json");
	auto stored = nlohmann::json::parse(std::ifstream(path));
	stored.erase("key");
	std::ofstream(path) << stored;
	reopen(1);
	EXPECT_EQ(counts("meta"), (std::vector<uint64_t>{ 0, 0, 1, 0 }));
	EXPECT_TRUE(publish_error("meta").has_value());
}

TEST_F(FileSystemAdapterTest, MetaQueueDeliversExistingMessagesAndLeavesMetadataInPlace)
{
	const auto root = temp_dir_->path_obj() / "fs/meta";
	const auto delayed = root / "delayed";
	auto message = make_envelope("meta");
	// The adapter accepts IDs with the same prefix as the metadata file names.
	message.message_id = "msg_local_1";
	message.key = "msg:meta:" + message.message_id;
	message.available_at_ms += 60000;
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(message)));
	const auto path = delayed / (message.message_id + ".json");
	auto stored = nlohmann::json::parse(std::ifstream(path));
	stored["availableAt"] = 0;
	std::ofstream(path) << stored;
	const auto orphan = delayed / "msg_other_missing.json";
	const auto metadata = R"({"messageKey":"msg:other:missing","queue":"other","availableAt":0,"attempt":0})";
	std::ofstream(orphan) << metadata;

	reopen();
	const auto [processed, error] = adapter_->process_delayed_messages();
	EXPECT_EQ(error, std::nullopt);
	EXPECT_EQ(processed, 1);
	EXPECT_TRUE(fs::exists(orphan));
	EXPECT_FALSE(fs::exists(delayed / "msg_meta_msg_local_1.json"));
	EXPECT_EQ(counts("meta"), (std::vector<uint64_t>{ 1, 0, 0, 0 }));
	const auto result = adapter_->lease_next("meta", "worker", 30);
	ASSERT_TRUE(result.lease.has_value()) << result.error.value_or("");
	EXPECT_EQ(result.lease->message_key, message.key);
	ASSERT_TRUE(std::get<0>(adapter_->ack(*result.lease)));
	EXPECT_EQ(counts("meta"), (std::vector<uint64_t>{ 0, 0, 0, 0 }));
}

TEST_F(FileSystemAdapterTest, CustomMetaQueuePurgesExpiredAndRecoversUnleasedMessages)
{
	auto config = make_fs_config(temp_dir_->path());
	const std::string queue = "auxdata";
	config.filesystem.meta_dir = queue;
	adapter_->close();
	ASSERT_TRUE(std::get<0>(adapter_->open(config)));
	const auto held = make_envelope(queue);
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(held)));
	const auto lease = adapter_->lease_next(queue, "worker", 300);
	ASSERT_TRUE(lease.lease.has_value());
	const auto lost = make_envelope(queue);
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(lost)));
	ASSERT_TRUE(adapter_->lease_next(queue, "worker", 300).leased);
	const auto root = temp_dir_->path_obj() / "fs" / queue;
	ASSERT_TRUE(fs::remove(root / "leases" / lease_path(lost).filename()));
	auto expired = make_envelope(queue);
	expired.expired_at_ms = 1;
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(expired)));
	auto later = make_envelope(queue);
	later.expired_at_ms = 1;
	later.available_at_ms += 60000;
	ASSERT_TRUE(std::get<0>(adapter_->enqueue(later)));
	ASSERT_FALSE(publish_error("control", 60000).has_value());

	adapter_->close();
	ASSERT_TRUE(std::get<0>(adapter_->open(config)));
	const auto [purged, error] = adapter_->purge_expired_messages();
	EXPECT_EQ(error, std::nullopt);
	EXPECT_EQ(purged, 2);
	EXPECT_EQ(counts(queue), (std::vector<uint64_t>{ 1, 1, 0, 0 }));
	EXPECT_EQ(counts("control"), (std::vector<uint64_t>{ 0, 0, 1, 0 }));
	ASSERT_TRUE(std::get<0>(adapter_->ack(*lease.lease)));
	const auto redelivered = adapter_->lease_next(queue, "worker", 30);
	ASSERT_TRUE(redelivered.lease.has_value());
	EXPECT_EQ(redelivered.lease->message_key, lost.key);
	EXPECT_TRUE(std::get<0>(adapter_->ack(*redelivered.lease)));
}

TEST_F(FileSystemAdapterTest, SharedLeaseFolderSeparatesMessagesAndLeaseRecords)
{
	for (const std::string state : { "inbox", "processing", "dlq", "archive" })
	{
		SCOPED_TRACE(state);
		auto config = make_fs_config(temp_dir_->path());
		auto& dirs = config.filesystem;
		dirs.root += "-" + state;
		dirs.max_messages_per_queue = 1;
		for (auto* folder : { &dirs.inbox_dir, &dirs.processing_dir, &dirs.dlq_dir, &dirs.archive_dir })
		{
			if (*folder == state)
			{
				*folder = "leases/";
			}
		}
		adapter_->close();
		ASSERT_TRUE(std::get<0>(adapter_->open(config)));
		ASSERT_FALSE(publish_error("other").has_value());
		const auto other = adapter_->lease_next("other", "reader", 300);
		ASSERT_TRUE(other.lease.has_value());
		EXPECT_EQ(counts("meta"), (std::vector<uint64_t>{ 0, 0, 0, 0 }));
		ASSERT_FALSE(publish_error("meta").has_value());
		EXPECT_EQ(std::get<1>(adapter_->get_expired_inflight_messages()), std::nullopt);
		const auto item = adapter_->lease_next("meta", "reader", 300);
		ASSERT_TRUE(item.lease.has_value()) << item.error.value_or("");
		EXPECT_EQ(counts("meta"), (std::vector<uint64_t>{ 0, 1, 0, 0 }));
		EXPECT_EQ(std::get<1>(adapter_->get_expired_inflight_messages()), std::nullopt);
		ASSERT_TRUE(std::get<0>(adapter_->nack(*item.lease, "reject", false)));
		const auto [dead, error] = adapter_->list_dlq_messages("meta", 10);
		EXPECT_EQ(error, std::nullopt);
		ASSERT_EQ(dead.size(), 1u);
		EXPECT_EQ(dead.front().message_key, item.lease->message_key);
		EXPECT_EQ(std::get<1>(adapter_->get_expired_inflight_messages()), std::nullopt);
		ASSERT_TRUE(std::get<0>(adapter_->reprocess_dlq_message(dead.front().message_key)));
		const auto retry = adapter_->lease_next("meta", "reader", 300);
		ASSERT_TRUE(retry.lease.has_value());
		ASSERT_TRUE(std::get<0>(adapter_->ack(*retry.lease)));
		EXPECT_EQ(std::get<1>(adapter_->get_expired_inflight_messages()), std::nullopt);
		ASSERT_TRUE(std::get<0>(adapter_->ack(*other.lease)));
	}
}

TEST_F(FileSystemAdapterTest, NestedMetaDirectoryKeepsPoliciesOutOfTheQueue)
{
	for (const std::string state : { "inbox", "processing", "delayed", "dlq" })
	{
		SCOPED_TRACE(state);
		auto config = make_fs_config(temp_dir_->path());
		config.filesystem.root += "-" + state;
		config.filesystem.meta_dir = "jobs/" + state;
		adapter_->close();
		ASSERT_TRUE(std::get<0>(adapter_->open(config)));
		QueuePolicy policy;
		policy.visibility_timeout_sec = 47;
		ASSERT_TRUE(std::get<0>(adapter_->save_policy("other", policy)));
		ASSERT_FALSE(publish_error("jobs").has_value());
		EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 1, 0, 0, 0 }));
		EXPECT_EQ(std::get<0>(adapter_->process_delayed_messages()), 0);
		adapter_->close();
		ASSERT_TRUE(std::get<0>(adapter_->open(config)));
		const auto [loaded, error] = adapter_->load_policy("other");
		EXPECT_EQ(error, std::nullopt);
		ASSERT_TRUE(loaded.has_value());
		EXPECT_EQ(loaded->visibility_timeout_sec, 47);
		const auto item = adapter_->lease_next("jobs", "reader", 30);
		ASSERT_TRUE(item.lease.has_value()) << item.error.value_or("");
		ASSERT_TRUE(std::get<0>(adapter_->ack(*item.lease)));
		EXPECT_EQ(counts("jobs"), (std::vector<uint64_t>{ 0, 0, 0, 0 }));
	}
}
