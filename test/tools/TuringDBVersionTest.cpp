#include <gtest/gtest.h>

#include <stdio.h>
#include <sys/wait.h>

#include <string>

#include <nlohmann/json.hpp>

#include "BuildInfo.h"
#include "dump/DumpConfig.h"

using namespace db;

namespace {

int runTuringDB(const std::string& arguments, std::string& output) {
    const std::string command = std::string(TURINGDB_BINARY) + " " + arguments + " 2>/dev/null";

    FILE* pipe = popen(command.c_str(), "r");
    if (!pipe) {
        return -1;
    }

    char buffer[4096];
    size_t readCount = 0;
    while ((readCount = fread(buffer, 1, sizeof(buffer), pipe)) > 0) {
        output.append(buffer, readCount);
    }

    const int status = pclose(pipe);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

}

TEST(TuringDBVersionTest, versionPrintsCommit) {
    std::string output;
    ASSERT_EQ(runTuringDB("--version", output), EXIT_SUCCESS);

    const std::string expectedPrefix = std::string("TuringDB - ") + HEAD_COMMIT_STRING + " - ";
    EXPECT_TRUE(output.starts_with(expectedPrefix)) << output;
}

TEST(TuringDBVersionTest, versionJsonPrintsDumpWindow) {
    std::string output;
    ASSERT_EQ(runTuringDB("--version --json", output), EXIT_SUCCESS);

    const nlohmann::json version = nlohmann::json::parse(output);
    EXPECT_EQ(version.at("commit"), HEAD_COMMIT_STRING);

    const nlohmann::json& window = version.at("dump_window");
    EXPECT_EQ(window.at("oldest"), DumpConfig::UP_TO_DATE_VERSION);
    EXPECT_EQ(window.at("newest"), DumpConfig::VERSION);
    EXPECT_LE(DumpConfig::UP_TO_DATE_VERSION, DumpConfig::VERSION);
}

TEST(TuringDBVersionTest, jsonBeforeVersion) {
    std::string versionFirst;
    ASSERT_EQ(runTuringDB("--version --json", versionFirst), EXIT_SUCCESS);

    std::string jsonFirst;
    ASSERT_EQ(runTuringDB("--json --version", jsonFirst), EXIT_SUCCESS);

    EXPECT_EQ(versionFirst, jsonFirst);
}

TEST(TuringDBVersionTest, jsonWithoutVersionFails) {
    std::string output;
    EXPECT_EQ(runTuringDB("--json", output), EXIT_FAILURE);
    EXPECT_TRUE(output.empty()) << output;
}
