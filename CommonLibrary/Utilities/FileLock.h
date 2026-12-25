#pragma once

#include <expected>
#include <string>

namespace Utilities
{
	// Holds an exclusive lock on a file while it exists. The kernel releases the lock when the process ends, even if it is killed.
	class FileLock
	{
	public:
		FileLock(void);
		~FileLock(void);

		FileLock(const FileLock&) = delete;
		FileLock& operator=(const FileLock&) = delete;

		// Returns false if the file is locked already, by this process or another one, and an error if it cannot be
		// locked at all. Creates the file and its folder. An object that holds a lock must not take a second one.
		auto try_lock(const std::string& path) -> std::expected<bool, std::string>;

	private:
		int fd_;
	};
}
