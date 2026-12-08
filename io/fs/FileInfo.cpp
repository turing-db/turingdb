#include "FileInfo.h"

#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

using namespace fs;

FileInfo FileInfo::fromStat(const struct ::stat& status) {
    const uid_t euid = geteuid();
    const gid_t egid = getegid();

    uint8_t access = 0;

    if (euid == status.st_uid) {
        if ((status.st_mode & S_IRUSR) != 0) {
            access |= (uint8_t)AccessRights::Read;
        }

        if ((status.st_mode & S_IWUSR) != 0) {
            access |= (uint8_t)AccessRights::Write;
        }
    } else if (egid == status.st_gid) {
        if ((status.st_mode & S_IRGRP) != 0) {
            access |= (uint8_t)AccessRights::Read;
        }

        if ((status.st_mode & S_IWGRP) != 0) {
            access |= (uint8_t)AccessRights::Write;
        }
    } else {
        if ((status.st_mode & S_IROTH) != 0) {
            access |= (uint8_t)AccessRights::Read;
        }

        if ((status.st_mode & S_IWOTH) != 0) {
            access |= (uint8_t)AccessRights::Write;
        }
    }

    FileType type = FileType::File;
    if (S_ISREG(status.st_mode)) {
        type = FileType::File;
    } else if (S_ISDIR(status.st_mode)) {
        type = FileType::Directory;
    } else {
        type = FileType::Unknown;
    }

    const size_t size = type == FileType::File
                          ? status.st_size
                          : 0;

    return FileInfo {
        ._size = size,
        ._type = type,
        ._access = static_cast<AccessRights>(access),
    };
}

Result<FileInfo> FileInfo::of(int fd) {
    struct ::stat status;
    memset(&status, 0, sizeof(status));
    if (::fstat(fd, &status) != 0) {
        return Error::result(ErrorType::NOT_EXISTS, errno);
    }

    return fromStat(status);
}
