#include "Path.h"

#include <string.h>
#include <sys/stat.h>
#include <dirent.h>
#include <unistd.h>
#include <filesystem>

#include <spdlog/spdlog.h>

using namespace fs;

Path::Path(const std::string& path)
    : _path(path)
{
    if (!_path.empty() && _path.back() == '/') {
        _path.pop_back();
    }
}

Path::Path(std::string&& path)
    : _path(std::move(path))
{
    if (!_path.empty() && _path.back() == '/') {
        _path.pop_back();
    }
}

Result<FileInfo> Path::getFileInfo() const {
    struct ::stat s;
    memset(&s, 0, sizeof(s));
    if (::stat(_path.c_str(), &s) != 0) {
        return Error::result(ErrorType::NOT_EXISTS, errno);
    }

    return FileInfo::fromStat(s);
}

Result<void> Path::toAbsolute() {
    try {
        if (isRelative()) {
            const auto curDir = getCurrentDir();
            if (!curDir) {
                return BadResult<Error>(curDir.error());
            }

            _path = (curDir.value()/_path).get();
        }

        _path = std::filesystem::weakly_canonical(_path).string();
    } catch (const std::filesystem::filesystem_error& e) {
        return Error::result(ErrorType::CANNOT_GET_CANONICAL_PATH, e.code().value());
    }

    return {};
}

bool Path::isRelative() const {
    return std::filesystem::path(_path).is_relative();
}

bool Path::isSubDirectory(const Path& root) const {
    try {
        const auto canonicalRoot = std::filesystem::weakly_canonical(root.c_str());
        const auto canonicalSub = std::filesystem::weakly_canonical(_path);
        const auto relative = canonicalSub.lexically_relative(canonicalRoot);

        return !relative.empty() && relative.begin()->string() != "..";
    } catch (const std::filesystem::filesystem_error& e) {
        return false;
    }
}

Path Path::parent() const {
    return Path(std::filesystem::path(_path).parent_path().string());
}

Result<std::vector<Path>> Path::listDir() const {
    auto info = getFileInfo();

    if (!info) {
        return BadResult(info.error());
    }

    if (info->_type != FileType::Directory) {
        return Error::result(ErrorType::NOT_DIRECTORY);
    }

    DIR* d = ::opendir(_path.c_str());

    if (!d) {
        return Error::result(ErrorType::OPEN_DIRECTORY, errno);
    }

    std::vector<Path> paths;
    while (const auto* dir = ::readdir(d)) {
        const size_t len = strlen(dir->d_name);
        if (dir->d_name[0] == '.') {
            if (len == 1) {
                continue;
            }

            if (len == 2 && dir->d_name[1] == '.') {
                continue;
            }
        }

        paths.push_back((*this / dir->d_name));
    }

    if (::closedir(d) == -1) {
        return Error::result(ErrorType::CLOSE_DIRECTORY);
    }

    return std::move(paths);
}

std::string_view Path::filename() const {
    const auto pos = _path.find_last_of('/');

    if (pos == std::string::npos) {
        return _path;
    }

    return std::string_view {_path}.substr(pos + 1);
}

std::string_view Path::basename() const {
    const std::string_view fname = filename();
    const auto pos = _path.find_last_of('.');

    if (pos == std::string::npos) {
        return fname;
    }

    return std::string_view {_path}.substr(0, pos);
}

std::string_view Path::extension() const {
    const auto pos = _path.find_last_of('.');

    if (pos == std::string::npos) {
        return "";
    }

    return std::string_view {_path}.substr(pos);
}

Result<void> Path::mkdir() const {
    if (exists()) {
        return Error::result(ErrorType::ALREADY_EXISTS);
    }

    try {
        std::filesystem::create_directories(_path);
    } catch (const std::filesystem::filesystem_error& e) {
        return Error::result(ErrorType::CANNOT_MKDIR, e.code().value());
    }

    return {};
}

Result<void> Path::rm() const {
    std::error_code err;
    std::filesystem::remove_all(_path, err);
    if (err) {
        return Error::result(ErrorType::CANNOT_REMOVE, err.value());
    }

    return {};
}

Result<Path> Path::getCurrentDir() {
    try {
        return Path(std::filesystem::current_path().string());
    } catch (const std::filesystem::filesystem_error& e) {
        return Error::result(ErrorType::CANNOT_GET_CURRENT_DIR, e.code().value());
    }
}
