#include "FileLock.h"

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <format>

#if defined(__unix__) || defined(__APPLE__)
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

#ifndef O_NOFOLLOW
#define O_NOFOLLOW 0
#endif
#endif

namespace Utilities
{
	FileLock::FileLock(void) : fd_(-1) {}

	FileLock::~FileLock(void)
	{
#if defined(__unix__) || defined(__APPLE__)
		// The file stays. If it were deleted, a process that has just opened it and one that creates it anew
		// would both get a lock.
		if (fd_ >= 0)
		{
			::close(fd_);
		}
#endif
	}

	auto FileLock::try_lock(const std::string& path) -> std::expected<bool, std::string>
	{
#if defined(__unix__) || defined(__APPLE__)
		std::error_code ec;
		std::filesystem::create_directories(std::filesystem::path(path).parent_path(), ec);

		// flock() needs no more than read access, so another account that can open the file could hold the lock.
		// Nothing is written, but NFS on Linux grants an exclusive lock only on a file that is open for writing.
		// POSIX leaves open whether opening a FIFO like this waits for another process. O_NONBLOCK rules that out.
		int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
		if (fd < 0)
		{
			return std::unexpected(std::format("open failed for '{}': {}", path, std::strerror(errno)));
		}

		if (::flock(fd, LOCK_EX | LOCK_NB) != 0)
		{
			int saved = errno;
			::close(fd);
			if (saved == EWOULDBLOCK)
			{
				return false;
			}
			return std::unexpected(std::format("flock failed for '{}': {}", path, std::strerror(saved)));
		}

		fd_ = fd;
		return true;
#else
		(void)path;
		return std::unexpected("file locks are not supported on this system");
#endif
	}
}
