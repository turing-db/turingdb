#include <gtest/gtest.h>

#include <signal.h>
#include <sys/resource.h>
#include <sys/stat.h>

#include <algorithm>
#include <filesystem>
#include <string>
#include <vector>

#include "FileUtils.h"
#include "TuringTest.h"

using namespace turing::test;

namespace {

using SignalHandler = void (*)(int);

// RLIMIT_FSIZE makes a write past the limit come back short, then fail with EFBIG,
// as a full disk does.
class FileSizeLimit {
public:
    explicit FileSizeLimit(rlim_t limit)
    {
        getrlimit(RLIMIT_FSIZE, &_previousLimit);
        _previousHandler = signal(SIGXFSZ, SIG_IGN);

        const struct rlimit newLimit {limit, _previousLimit.rlim_max};
        setrlimit(RLIMIT_FSIZE, &newLimit);
    }

    ~FileSizeLimit() {
        setrlimit(RLIMIT_FSIZE, &_previousLimit);
        signal(SIGXFSZ, _previousHandler);
    }

    FileSizeLimit(const FileSizeLimit&) = delete;
    FileSizeLimit& operator=(const FileSizeLimit&) = delete;

private:
    struct rlimit _previousLimit {};
    SignalHandler _previousHandler {nullptr};
};

void listNames(const FileUtils::Path& directory, std::vector<std::string>& names) {
    names.clear();
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        names.push_back(entry.path().filename().string());
    }

    std::sort(names.begin(), names.end());
}

void expectContent(const FileUtils::Path& path, const std::string& expected) {
    std::string content;
    ASSERT_TRUE(FileUtils::readContent(path, content)) << path;
    EXPECT_EQ(content, expected);
}

}

class FileUtilsAtomicWriteTest : public TuringTest {
public:
    void initialize() override {
        _directory = FileUtils::abspath(FileUtils::Path(_outDir) / "files");
        ASSERT_TRUE(FileUtils::createDirectory(_directory));
    }

protected:
    FileUtils::Path _directory;
};

TEST_F(FileUtilsAtomicWriteTest, overwritesALongerFileWithExactlyTheNewContent) {
    const FileUtils::Path target = _directory / "statistics.json";
    ASSERT_TRUE(FileUtils::writeFile(target, std::string(65536, 'x')));

    ASSERT_TRUE(FileUtils::writeFile(target, "{\"format\": \"new\"}\n"));

    expectContent(target, "{\"format\": \"new\"}\n");

    std::vector<std::string> names;
    listNames(_directory, names);
    const std::vector<std::string> expected {"statistics.json"};
    EXPECT_EQ(names, expected);
}

TEST_F(FileUtilsAtomicWriteTest, writesALargeContentCompletely) {
    const FileUtils::Path target = _directory / "large.bin";
    std::string content(8 * 1024 * 1024 + 7, '\0');
    for (size_t index = 0; index < content.size(); index++) {
        content[index] = static_cast<char>('a' + index % 26);
    }

    ASSERT_TRUE(FileUtils::writeFile(target, content));

    EXPECT_EQ(FileUtils::fileSize(target), content.size());
    expectContent(target, content);
}

TEST_F(FileUtilsAtomicWriteTest, createsANewFileReadableAndWritableByItsOwnerOnly) {
    const FileUtils::Path target = _directory / "fresh.json";
    ASSERT_TRUE(FileUtils::writeFile(target, "{}\n"));

    struct stat status {};
    ASSERT_EQ(stat(target.c_str(), &status), 0);
    EXPECT_EQ(status.st_mode & 0777, static_cast<mode_t>(S_IRUSR | S_IWUSR));
    expectContent(target, "{}\n");
}

TEST_F(FileUtilsAtomicWriteTest, aWriteThatRunsOutOfSpaceLeavesTheOldFileUnchanged) {
    const FileUtils::Path target = _directory / "people.jsonl";
    const std::string original = "{\"important\":\"import source\"}\n";
    ASSERT_TRUE(FileUtils::writeFile(target, original));

    const std::string replacement(4096, 'y');
    bool written = true;
    {
        const FileSizeLimit limit(64);
        written = FileUtils::writeFile(target, replacement);
    }

    EXPECT_FALSE(written);
    expectContent(target, original);

    std::vector<std::string> names;
    listNames(_directory, names);
    const std::vector<std::string> expected {"people.jsonl"};
    EXPECT_EQ(names, expected);
}

TEST_F(FileUtilsAtomicWriteTest, aWriteThatRunsOutOfSpaceCreatesNoFile) {
    const FileUtils::Path target = _directory / "statistics.json";

    const std::string content(4096, 'y');
    bool written = true;
    {
        const FileSizeLimit limit(64);
        written = FileUtils::writeFile(target, content);
    }

    EXPECT_FALSE(written);

    std::vector<std::string> names;
    listNames(_directory, names);
    EXPECT_TRUE(names.empty()) << names.front();
}

TEST_F(FileUtilsAtomicWriteTest, aWriteOverADirectoryFailsAndLeavesNoFileBehind) {
    const FileUtils::Path target = _directory / "statistics.json";
    ASSERT_TRUE(FileUtils::createDirectory(target));

    EXPECT_FALSE(FileUtils::writeFile(target, "{}\n"));

    EXPECT_TRUE(FileUtils::isDirectory(target));

    std::vector<std::string> names;
    listNames(_directory, names);
    const std::vector<std::string> expected {"statistics.json"};
    EXPECT_EQ(names, expected);

    listNames(target, names);
    EXPECT_TRUE(names.empty()) << names.front();
}

TEST_F(FileUtilsAtomicWriteTest, aWriteIntoAMissingDirectoryFailsAndCreatesNothing) {
    const FileUtils::Path missing = _directory / "missing";

    EXPECT_FALSE(FileUtils::writeFile(missing / "statistics.json", "{}\n"));

    EXPECT_FALSE(FileUtils::exists(missing));

    std::vector<std::string> names;
    listNames(_directory, names);
    EXPECT_TRUE(names.empty()) << names.front();
}

TEST_F(FileUtilsAtomicWriteTest, anOverwriteKeepsTheModeOfTheExistingFile) {
    const FileUtils::Path target = _directory / "script.sh";
    ASSERT_TRUE(FileUtils::writeFile(target, "#!/bin/sh\n"));
    ASSERT_EQ(chmod(target.c_str(), 0754), 0);

    ASSERT_TRUE(FileUtils::writeFile(target, "#!/bin/sh\nexit 0\n"));

    struct stat status {};
    ASSERT_EQ(stat(target.c_str(), &status), 0);
    EXPECT_EQ(status.st_mode & 0777, static_cast<mode_t>(0754));
    expectContent(target, "#!/bin/sh\nexit 0\n");
}

TEST_F(FileUtilsAtomicWriteTest, aWriteThroughASymlinkReplacesTheFileItPointsTo) {
    const FileUtils::Path real = _directory / "real.json";
    const FileUtils::Path link = _directory / "link.json";
    ASSERT_TRUE(FileUtils::writeFile(real, std::string(4096, 'x')));
    std::filesystem::create_symlink("real.json", link);

    ASSERT_TRUE(FileUtils::writeFile(link, "{}\n"));

    EXPECT_TRUE(std::filesystem::is_symlink(link));
    expectContent(real, "{}\n");

    std::vector<std::string> names;
    listNames(_directory, names);
    const std::vector<std::string> expected {"link.json", "real.json"};
    EXPECT_EQ(names, expected);
}
