#pragma once

#include <stdlib.h>

#include <iomanip>
#include <sstream>

#include <gtest/gtest.h>
#include <spdlog/fmt/bundled/core.h>

#include "IRListSettings.h"
#include "IRRecordSettings.h"
#include "JobSystem.h"
#include "TuringTime.h"

namespace turing::test {

using TuringMainConfig = void (*)();

class TuringEventListener : public testing::TestEventListener {
public:
    ~TuringEventListener() override = default;
    TuringEventListener() = default;
    TuringEventListener(const TuringEventListener&) = default;
    TuringEventListener(TuringEventListener&&) = default;
    TuringEventListener& operator=(const TuringEventListener&) = default;
    TuringEventListener& operator=(TuringEventListener&&) = default;

    void OnTestProgramStart(const testing::UnitTest&) override {
        _t0 = Clock::now();

        auto now_sys = std::chrono::system_clock::now();
        _today = std::chrono::system_clock::to_time_t(now_sys);

        std::stringstream buffer;
        buffer << std::put_time(std::localtime(&_today), "%a %b %d %H:%M:%S %Y");

        fmt::print("- Test program started: {}\n", buffer.view());
    }

    void OnTestProgramEnd(const testing::UnitTest&) override {
        const auto t1 = Clock::now();
        fmt::print("- Test program elapsed time: {} s\n", duration<Seconds>(_t0, t1));
    }

    void OnTestIterationStart(const testing::UnitTest&, int) override {}
    void OnEnvironmentsSetUpStart(const testing::UnitTest&) override {}
    void OnEnvironmentsSetUpEnd(const testing::UnitTest&) override {}
    void OnTestSuiteStart(const testing::TestSuite&) override {}
    void OnTestStart(const testing::TestInfo&) override {}
    void OnTestDisabled(const testing::TestInfo&) override {}
    void OnTestPartResult(const testing::TestPartResult&) override {}
    void OnTestEnd(const testing::TestInfo&) override {}
    void OnTestSuiteEnd(const testing::TestSuite&) override {}
    void OnTestCaseEnd(const testing::TestCase&) override {}
    void OnEnvironmentsTearDownStart(const testing::UnitTest&) override {}
    void OnEnvironmentsTearDownEnd(const testing::UnitTest&) override {}
    void OnTestIterationEnd(const testing::UnitTest&, int) override {}

private:
    TimePoint _t0;
    std::time_t _today {0};
};


inline int turingTestMain(int argc, char** argv, TuringMainConfig config = nullptr) {
    testing::GTEST_FLAG(print_time) = true;
    testing::GTEST_FLAG(shuffle) = true;

    db::JobSystem::setDefaultThreadCount(1);

    // A run of the suite with this set to 0 makes every collect of records gather their maps
    if (const char* const keepsRecords = getenv("TURING_TEST_KEEP_COLLECTED_RECORDS")) {
        db::IRRecordSettings::setKeepsCollectedRecords(strtoull(keepsRecords, nullptr, 10) != 0);
    }

    // A run of the suite with this set to 1 joins every two lists a '+' adds by handle
    if (const char* const joinsEveryList = getenv("TURING_TEST_JOIN_EVERY_LIST")) {
        db::IRListSettings::setJoinsEveryList(strtoull(joinsEveryList, nullptr, 10) != 0);
    }

    if (config) {
        config();
    }

    ::testing::InitGoogleTest(&argc, argv);

    testing::TestEventListeners& listeners = testing::UnitTest::GetInstance()->listeners();
    TuringEventListener* listener = new TuringEventListener;
    listeners.Append(listener);

    return RUN_ALL_TESTS();
}

}
