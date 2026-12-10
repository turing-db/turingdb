#include "FileUtils.h"

#include <unistd.h>
#include <fcntl.h>
#include <fstream>
#include <sys/stat.h>
#include <regex>
#include <string.h>
#include <stdlib.h>
#include <errno.h>

#include "StringUtils.h"

namespace {

constexpr size_t MAX_SYMLINK_DEPTH = 40;

bool writeAll(int fd, const char* data, size_t size) {
    while (size > 0) {
        const ssize_t bytesWritten = write(fd, data, size);
        const bool interrupted = bytesWritten < 0 && errno == EINTR;
        if (interrupted) {
            continue;
        } else if (bytesWritten <= 0) {
            return false;
        }

        data += bytesWritten;
        size -= static_cast<size_t>(bytesWritten);
    }

    return true;
}

bool resolveSymlinks(const FileUtils::Path& path, FileUtils::Path& target) {
    target = path;
    for (size_t depth = 0; depth < MAX_SYMLINK_DEPTH; depth++) {
        std::error_code error;
        const bool isSymlink = std::filesystem::is_symlink(target, error);
        if (!isSymlink) {
            return true;
        }

        const FileUtils::Path link = std::filesystem::read_symlink(target, error);
        if (error) {
            return false;
        }

        target = target.parent_path() / link;
    }

    return false;
}

void syncDirectory(const FileUtils::Path& directory) {
    const FileUtils::Path openedDirectory = directory.empty() ? FileUtils::Path(".") : directory;
    const int fd = open(openedDirectory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        return;
    }

    fsync(fd);
    close(fd);
}

}

bool FileUtils::exists(const FileUtils::Path& path) {
    std::error_code error;
    const bool res = std::filesystem::exists(path, error);
    return error ? false : res;
}

bool FileUtils::createDirectory(const FileUtils::Path& path) {
    std::error_code createDirError;
    std::filesystem::create_directories(path, createDirError);
    return !(bool)createDirError;
}

bool FileUtils::removeDirectory(const FileUtils::Path& path) {
    std::error_code removeDirError;
    std::filesystem::remove_all(path, removeDirError);
    return !(bool)removeDirError;
}

bool FileUtils::removeFile(const FileUtils::Path& path) {
    std::error_code removeError;
    std::filesystem::remove(path, removeError);
    return !(bool)removeError;
}

bool FileUtils::copy(const FileUtils::Path& from, const FileUtils::Path& to) {
    try {
        std::filesystem::copy(from, to);
        return true;
    } catch (const std::filesystem::filesystem_error& e) {
        return false;
    }
}

bool FileUtils::isDirectory(const Path& path) {
    std::error_code error;
    const bool res = std::filesystem::is_directory(path, error);
    return error ? false : res;
}

FileUtils::Path FileUtils::cwd() {
    std::error_code error;
    const auto path = std::filesystem::current_path(error);
    return error ? Path() : path;
}

bool FileUtils::writeFile(const Path& path, const std::string& content) {
    Path target;
    if (!resolveSymlinks(path, target)) {
        return false;
    }

    const char* targetPath = target.c_str();
    struct stat targetStatus {};
    const bool targetExists = stat(targetPath, &targetStatus) == 0;
    const bool targetMissing = !targetExists && errno == ENOENT;
    const bool targetReplaceable = targetMissing
                                || (targetExists
                                    && S_ISREG(targetStatus.st_mode)
                                    && faccessat(AT_FDCWD, targetPath, W_OK, AT_EACCESS) == 0);
    if (!targetReplaceable) {
        return false;
    }

    std::string temporaryPath = target.string() + ".XXXXXX";
    const int fd = mkostemp(temporaryPath.data(), O_CLOEXEC);
    if (fd < 0) {
        return false;
    }

    const char* temporaryName = temporaryPath.c_str();
    if (targetExists) {
        fchmod(fd, targetStatus.st_mode & 0777);
    }

    const bool written = writeAll(fd, content.data(), content.size()) && fsync(fd) == 0;
    const bool closed = close(fd) == 0;
    const bool renamed = written && closed && rename(temporaryName, targetPath) == 0;
    if (!renamed) {
        unlink(temporaryName);
        return false;
    }

    syncDirectory(target.parent_path());

    return true;
}

FileUtils::Path FileUtils::abspath(const Path& relativePath) {
    std::error_code error;
    const auto path = std::filesystem::absolute(relativePath, error);
    return error ? Path() : path;
}

FileUtils::Path FileUtils::getFilename(const Path& path) {
    if (path.empty()) {
        return Path();
    }

    return path.filename();
}

int FileUtils::openForRead(const Path& path) {
    return open(path.string().c_str(), O_RDONLY);
}

int FileUtils::openForWrite(const Path& path) {
    return open(path.string().c_str(),
                O_WRONLY | O_TRUNC | O_CREAT,
                S_IRUSR | S_IWUSR);
}

bool FileUtils::isFile(const Path& path) {
    std::error_code error;
    const bool res = std::filesystem::is_regular_file(path, error);
    return error ? false : res;
}

bool FileUtils::readContent(const Path& path, std::string& data) {
    if (!isFile(path)) {
        return false;
    }

    std::ifstream file(path, std::ios::in);

    if (!file.is_open())
        return false;

    // Read contents
    data = {std::istreambuf_iterator<char>(file),
            std::istreambuf_iterator<char>()};

    return true;
}

bool FileUtils::listFiles(const Path& dir, std::vector<Path>& paths) {
    try {
        if (!FileUtils::exists(dir)) {
            return false;
        }

        if (!FileUtils::isDirectory(dir)) {
            return false;
        }

        for (const auto& entry : std::filesystem::directory_iterator(dir)) {
            paths.push_back(entry);
        }
    } catch (std::filesystem::filesystem_error& e) {
        return false;
    }

    return true;
}

uint64_t FileUtils::fileSize(const Path& path) {
    return std::filesystem::file_size(path);
}

void FileUtils::getExtension(const Path& path, std::string& result) {
    result = path.extension();
}

void FileUtils::getNameWithoutExtension(const Path& path, std::string& result) {
    result = path.stem();
}

bool FileUtils::makeExecutable(const Path& path) {
    std::error_code error;

    const auto execPerms = std::filesystem::perms::owner_exec
                         | std::filesystem::perms::group_exec
                         | std::filesystem::perms::others_exec;

    std::filesystem::permissions(path, execPerms, std::filesystem::perm_options::add, error);
    return !error;
}

bool FileUtils::isAbsolute(const Path& path) {
    try {
        return path.is_absolute();
    } catch (std::filesystem::filesystem_error& e) {
        return false;
    }
}

bool FileUtils::isOpenedDescriptor(int fd) {
    struct stat statBuf;
    const int res = fstat(fd, &statBuf);
    return (res != EBADF && res != EIO);
}

bool FileUtils::isExecutable(const Path& path) {
    if (!isFile(path)) {
        return false;
    }

    std::error_code error;
    const auto perms = std::filesystem::status(path, error).permissions();

    return (perms & std::filesystem::perms::owner_exec) != std::filesystem::perms::none ||
           (perms & std::filesystem::perms::group_exec) != std::filesystem::perms::none ||
           (perms & std::filesystem::perms::others_exec) != std::filesystem::perms::none;
}

void FileUtils::findExecutableInPath(std::string_view exe, std::string& result) {
    result.clear();

    if (exe.empty()) {
        return;
    }

    const char* pathEnv = std::getenv("PATH");
    if (!pathEnv) {
        return;
    }

    const std::string_view pathView(pathEnv);
    std::vector<std::string_view> pathElements;
    StringUtils::splitString(pathView, ':', pathElements);

    for (const auto& dir : pathElements) {
        if (dir.empty() || dir[0] != '/') {
            continue;
        }

        const Path execPath = Path(dir)/exe;
        if (isExecutable(execPath)) {
            result = execPath.string();
            return;
        }
    }
}

void FileUtils::expandPath(const std::string& path, std::string& result) {
    const std::regex envVarRegex("\\$\\{([^}]+)\\}|\\$([a-zA-Z0-9_]+)");

    std::smatch match;
    auto searchStart = path.cbegin();
    result = path;
    while (std::regex_search(searchStart, path.cend(), match, envVarRegex)) {
        // Get variable name, either in group 1 or in group 2
        const auto& varName = match[1].matched ? match[1].str() : match[2].str();

        // Get environment variable
        const char* envValue = getenv(varName.c_str());
        if (envValue) {
            // Replace the variable with its value
            const auto startPos = match.position(0) + (searchStart - path.cbegin());
            result.replace(startPos, match.length(0), envValue);

            // Update the search start position
            searchStart = path.cbegin() + startPos + strlen(envValue);
        } else {
            // Variable not found, leave it unchanged
            searchStart = path.cbegin() + match.position(0) + match.length(0);
        }
    }
}
