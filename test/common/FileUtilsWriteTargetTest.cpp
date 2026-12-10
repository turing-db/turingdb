#include <gtest/gtest.h>

#include <sys/stat.h>
#include <unistd.h>

#include <filesystem>
#include <string>

#include "FileUtils.h"
#include "TuringTest.h"

using namespace turing::test;

class FileUtilsWriteTargetTest : public TuringTest {
public:
    void initialize() override {
        _directory = FileUtils::abspath(FileUtils::Path(_outDir) / "files");
        ASSERT_TRUE(FileUtils::createDirectory(_directory));
    }

protected:
    FileUtils::Path _directory;
};

TEST_F(FileUtilsWriteTargetTest, aWriteOverAReadOnlyFileFailsAndKeepsIt) {
    if (geteuid() == 0) {
        GTEST_SKIP() << "root writes a read-only file";
    }

    const FileUtils::Path target = _directory / "people.jsonl";
    const std::string original = "{\"important\":\"import source\"}\n";
    ASSERT_TRUE(FileUtils::writeFile(target, original));
    ASSERT_EQ(chmod(target.c_str(), 0444), 0);

    EXPECT_FALSE(FileUtils::writeFile(target, "{}\n"));

    std::string content;
    ASSERT_TRUE(FileUtils::readContent(target, content));
    EXPECT_EQ(content, original);

    size_t entries = 0;
    for (const auto& entry : std::filesystem::directory_iterator(_directory)) {
        EXPECT_EQ(entry.path().filename(), "people.jsonl");
        entries++;
    }
    EXPECT_EQ(entries, 1u);
}

TEST_F(FileUtilsWriteTargetTest, aWriteThroughADanglingSymlinkCreatesTheFileItPointsTo) {
    const FileUtils::Path real = _directory / "real.json";
    const FileUtils::Path link = _directory / "link.json";
    std::filesystem::create_symlink("real.json", link);

    ASSERT_TRUE(FileUtils::writeFile(link, "{}\n"));

    EXPECT_TRUE(std::filesystem::is_symlink(link));

    std::string content;
    ASSERT_TRUE(FileUtils::readContent(real, content));
    EXPECT_EQ(content, "{}\n");
}

TEST_F(FileUtilsWriteTargetTest, aWriteThroughAMissingDirectoryAndDotDotFails) {
    const FileUtils::Path target = _directory / "missing" / ".." / "statistics.json";

    EXPECT_FALSE(FileUtils::writeFile(target, "{}\n"));

    EXPECT_FALSE(FileUtils::exists(_directory / "statistics.json"));
}

TEST_F(FileUtilsWriteTargetTest, aWriteOverAFifoFailsAndKeepsIt) {
    const FileUtils::Path target = _directory / "statistics.pipe";
    ASSERT_EQ(mkfifo(target.c_str(), 0600), 0);

    EXPECT_FALSE(FileUtils::writeFile(target, "{}\n"));

    EXPECT_EQ(std::filesystem::status(target).type(), std::filesystem::file_type::fifo);

    size_t entries = 0;
    for (const auto& entry : std::filesystem::directory_iterator(_directory)) {
        EXPECT_EQ(entry.path().filename(), "statistics.pipe");
        entries++;
    }
    EXPECT_EQ(entries, 1u);
}
