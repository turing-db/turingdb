#include "File.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include "FileTransfer.h"

using namespace fs;

File::~File() {
    if (_fd != -1) {
        ::close(_fd);
    }
}

Result<File> File::fromFd(const Path& path, int fd) {
    File file;
    file._fd = fd;

    if (const Result<void> res = file.refreshInfo(); !res) {
        return res.get_unexpected();
    }

    return std::move(file);
}

Result<File> File::createAndOpen(const Path& path) {
    const int access = O_RDWR | O_CREAT | O_APPEND;
    const int permissions = S_IRUSR | S_IWUSR;

    const int fd = ::open(path.c_str(), access, permissions);

    if (fd < 0) {
        return Error::result(ErrorType::OPEN_FILE, errno);
    }

    const auto info = path.getFileInfo();

    if (!info) {
        return BadResult(info.error());
    }

    File file;
    file._fd = fd;
    file._info = info.value();

    return std::move(file);
}

Result<File> File::open(const Path& path) {
    const int access = O_RDWR;
    const int permissions = S_IRUSR | S_IWUSR;

    const int fd = ::open(path.c_str(), access, permissions);

    if (fd < 0) {
        return Error::result(ErrorType::OPEN_FILE, errno);
    }

    const auto info = path.getFileInfo();

    if (!info) {
        return BadResult(info.error());
    }

    File file;
    file._fd = fd;
    file._info = info.value();

    return std::move(file);
}

Result<FileRegion> File::map(size_t size, size_t offset) {
    const int prot = PROT_READ | PROT_WRITE;
    static const size_t pageSize = sysconf(_SC_PAGE_SIZE);
    const size_t alignment = (offset / pageSize) * pageSize;
    const size_t alignmentOffset = (offset % pageSize);

    void* map = (char*)::mmap(nullptr, size + alignmentOffset, prot, MAP_SHARED, _fd, alignment);

    if (map == MAP_FAILED) {
        const int err = errno;
        ::close(_fd);
        return Error::result(ErrorType::MAP, err);
    }

    return FileRegion {static_cast<char*>(map), size, alignmentOffset};
}

Result<void> File::seek(size_t offset) {
    if (::lseek(_fd, offset, SEEK_SET) < 0) {
        return Error::result(ErrorType::COULD_NOT_SEEK, errno);
    }

    return {};
}

Result<void> File::seekEnd(off_t offset) const {
    if (::lseek(_fd, offset, SEEK_END) < 0) {
        return Error::result(ErrorType::COULD_NOT_SEEK, errno);
    }

    return {};
}

Result<void> File::read(void* buf, size_t size) const {
    size_t bytesRead = 0;

    if (const int error = readAll(_fd, static_cast<uint8_t*>(buf), size, bytesRead); error != 0) {
        return Error::result(ErrorType::READ_FILE, error);
    }

    return {};
}

Result<void> File::write(void* data, size_t size) {
    if (const int error = writeAll(_fd, static_cast<const uint8_t*>(data), size); error != 0) {
        return Error::result(ErrorType::WRITE_FILE, error);
    }

    return refreshInfo();
}

Result<void> File::clearContent() {
    const int res = ::ftruncate(_fd, 0);

    if (res < 0) {
        return Error::result(ErrorType::CLEAR_FILE, errno);
    }

    if (auto seekRes = seek(0); !seekRes) {
        return seekRes;
    }

    return refreshInfo();
}

Result<void> File::refreshInfo() {
    const Result<FileInfo> info = FileInfo::of(_fd);
    if (!info) {
        return info.get_unexpected();
    }

    _info = info.value();

    return {};
}

Result<void> File::close() {
    if (::close(_fd) != 0) {
        return Error::result(ErrorType::CLOSE_FILE, errno);
    }

    _fd = -1;

    return {};
}

