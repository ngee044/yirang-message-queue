#include "File.h"
#include "FileLock.h"

#include "TestHelpers.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <expected>
#include <filesystem>
#include <ios>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

#ifndef _WIN32
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

using namespace Utilities;

namespace
{
	class FileTest : public ::testing::Test
	{
	protected:
		void SetUp(void) override
		{
			init_test_logger();
			dir_ = std::make_unique<TempDir>("file_test_");
		}

		auto path_for(const std::string& name) -> std::string { return dir_->path() + "/" + name; }

		std::unique_ptr<TempDir> dir_;
	};
}

TEST_F(FileTest, WriteThenReadRoundTrip)
{
	const std::vector<uint8_t> data{ 10, 20, 30, 40, 50 };
	const auto path = path_for("roundtrip.bin");

	File out;
	auto open_result = out.open(path, std::ios::out | std::ios::binary | std::ios::trunc);
	ASSERT_TRUE(open_result.has_value()) << (open_result ? "" : open_result.error());
	auto write_result = out.write_bytes(data);
	EXPECT_TRUE(write_result.has_value()) << (write_result ? "" : write_result.error());
	out.close();

	File in;
	auto in_result = in.open(path, std::ios::in | std::ios::binary);
	ASSERT_TRUE(in_result.has_value()) << (in_result ? "" : in_result.error());
	auto read_result = in.read_bytes();
	ASSERT_TRUE(read_result.has_value()) << (read_result ? "" : read_result.error());
	EXPECT_EQ(read_result.value(), data);
	in.close();
}

// File::open now assigns openmode_, so the read/write guards are live (INC fix).

TEST_F(FileTest, WriteToReadOnlyHandleFails)
{
	const auto path = path_for("readonly.bin");
	{
		File seed;
		ASSERT_TRUE(seed.open(path, std::ios::out | std::ios::binary | std::ios::trunc).has_value());
		seed.write_bytes(std::vector<uint8_t>{ 1 });
		seed.close();
	}

	File in;
	ASSERT_TRUE(in.open(path, std::ios::in | std::ios::binary).has_value());
	auto write_result = in.write_bytes(std::vector<uint8_t>{ 2, 3 });
	EXPECT_FALSE(write_result.has_value()) << "write to an in-mode handle must be rejected";
	in.close();
}

TEST_F(FileTest, ReadFromWriteOnlyHandleFails)
{
	const auto path = path_for("writeonly.bin");

	File out;
	ASSERT_TRUE(out.open(path, std::ios::out | std::ios::binary | std::ios::trunc).has_value());
	auto read_result = out.read_bytes();
	EXPECT_FALSE(read_result.has_value()) << "read from an out-mode handle must be rejected";
	out.close();
}

// The standard library throws on the failures below. An uncaught one ended the programs, so File must report them.

TEST_F(FileTest, OpenReportsPathsThatCannotBeUsed)
{
	std::filesystem::create_symlink("loop", path_for("loop"));
	std::ofstream(path_for("file")) << "not a folder";

	for (const std::string name : { "loop", "file/folder/new.log" })
	{
		File out;
		EXPECT_FALSE(out.open(path_for(name), std::ios::out).has_value()) << name;
	}
}

TEST_F(FileTest, ReadErrorIsReported)
{
	if (!std::filesystem::exists(unreadable_file))
	{
		GTEST_SKIP() << "This system has no file that fails when it is read";
	}

	File in;
	ASSERT_TRUE(in.open(unreadable_file.string(), std::ios::in | std::ios::binary).has_value());
	EXPECT_FALSE(in.read_bytes().has_value());
}

#ifndef _WIN32
TEST_F(FileTest, OpenDoesNotNeedTheLocaleOfTheEnvironment)
{
	const char* value = std::getenv("LC_ALL");
	const std::string kept = value == nullptr ? "" : value; // An empty value counts as unset.
	ASSERT_EQ(setenv("LC_ALL", "not-installed", 1), 0);

	File out;
	EXPECT_NO_THROW(EXPECT_TRUE(out.open(path_for("file"), std::ios::out).has_value()));

	setenv("LC_ALL", kept.c_str(), 1);
}
#endif

// Defect D-02: write_file_durable must write exact content and, crucially, report a
// failure instead of silently leaving a partial file (the class of bug where a full-disk
// write was swallowed as success and a truncated file was promoted over a good one).

TEST_F(FileTest, WriteFileDurableRoundTrip)
{
	const auto path = path_for("durable.json");
	const std::string content = R"({"k":"v","n":42})";

	auto write_result = write_file_durable(path, content);
	ASSERT_TRUE(write_result.has_value()) << (write_result ? "" : write_result.error());

	std::ifstream in(path, std::ios::binary);
	ASSERT_TRUE(in.is_open());
	const std::string read_back((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
	EXPECT_EQ(read_back, content);
}

TEST_F(FileTest, WriteFileDurableReportsFailureInsteadOfSilentSuccess)
{
	// Parent directory does not exist, so the write cannot complete. The contract is that
	// this is REPORTED as a failure rather than swallowed.
	const auto bad_path = path_for("missing_subdir/durable.json");

	auto write_result = write_file_durable(bad_path, "payload");
	EXPECT_FALSE(write_result.has_value()) << "a write that cannot complete must not report success";
}

TEST_F(FileTest, WriteFileDurableDoesNotFollowALink)
{
	const auto target = path_for("target");
	ASSERT_TRUE(write_file_durable(target, "old").has_value());
	// A file left by a killed process must not block the next write.
	ASSERT_TRUE(write_file_durable(target, "keep").has_value());

	for (const std::string name : { "target", "missing" })
	{
		const auto link = path_for("link-to-" + name);
		std::filesystem::create_symlink(path_for(name), link);
		EXPECT_FALSE(write_file_durable(link, "changed").has_value()) << name;
	}

	std::string content;
	std::getline(std::ifstream(target), content);
	EXPECT_EQ(content, "keep");
	EXPECT_FALSE(std::filesystem::exists(path_for("missing")));
}

#ifndef _WIN32
TEST_F(FileTest, WriteFileDurableDoesNotWriteToAFifo)
{
	const auto path = path_for("fifo");
	ASSERT_EQ(::mkfifo(path.c_str(), 0600), 0);

	// With a reader the FIFO can be opened. Without this check first, the second write would wait for one forever.
	const int reader = ::open(path.c_str(), O_RDONLY | O_NONBLOCK);
	ASSERT_GE(reader, 0);
	const auto with_reader = write_file_durable(path, "content");
	char byte = 0;
	const auto received = ::read(reader, &byte, 1);
	::close(reader);
	ASSERT_FALSE(with_reader.has_value());
	ASSERT_EQ(received, 0);

	EXPECT_FALSE(write_file_durable(path, "content").has_value());
	EXPECT_TRUE(std::filesystem::is_fifo(path));
}
#endif

// The daemon keeps a second one from starting with these locks. A lock belongs to an open file, so two objects in one
// process stand for two daemons.
#ifndef _WIN32
TEST_F(FileTest, FileLockIsRefusedUntilItIsReleased)
{
	const auto path = path_for("new/folder/.lock");
	auto first = std::make_unique<FileLock>();
	ASSERT_EQ(first->try_lock(path), true);
	EXPECT_EQ(std::filesystem::status(path).permissions(),
		std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);

	FileLock second;
	EXPECT_EQ(second.try_lock(path), false);
	FileLock other;
	EXPECT_EQ(other.try_lock(path_for("other.lock")), true);

	first.reset();
	EXPECT_EQ(second.try_lock(path), true);
}

TEST_F(FileTest, FileLockReportsPathsThatCannotBeLocked)
{
	std::ofstream(path_for("file")) << "not a folder";
	std::filesystem::create_symlink(path_for("missing"), path_for("link"));

	for (const std::string name : { "file/.lock", "link" })
	{
		FileLock lock;
		EXPECT_FALSE(lock.try_lock(path_for(name)).has_value()) << name;
	}
	EXPECT_FALSE(std::filesystem::exists(path_for("missing")));

	// Whether a FIFO can be locked depends on the system, but trying it must not wait for a writer.
	ASSERT_EQ(::mkfifo(path_for("fifo").c_str(), 0600), 0);
	FileLock lock;
	(void)lock.try_lock(path_for("fifo"));
}
#endif

TEST_F(FileTest, FsyncFileReturnsFalseForMissingFileTrueForReal)
{
	const auto path = path_for("fsync_target.json");
	EXPECT_FALSE(fsync_file(path)) << "fsync of a non-existent file must return false";

	ASSERT_TRUE(write_file_durable(path, "x").has_value());
	EXPECT_TRUE(fsync_file(path)) << "fsync of an existing file must succeed";
}
