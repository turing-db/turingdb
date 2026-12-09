#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "AllocationCounter.h"
#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A computation over constants that may raise is computed in the first step a row reaches
// it, and kept for the rest of the run: a run over 200 chunks allocates as much as one over
// 100. Computed once per row or once per step, each chunk would allocate again.
class RaisingConstantOncePerRunTest : public WriteQueryTest {
protected:
    static constexpr size_t CHUNK_SIZE = 64;

    void initialize() override {
        WriteQueryTest::initialize();
        _interpreter->setChunkSize(CHUNK_SIZE);
    }

    // The query with ROWS replaced by @param rowCount, run once to warm up and once counted
    void countAllocations(const std::string& query, size_t rowCount, Rows& rows, size_t& allocationCount) {
        std::string text = query;
        text.replace(text.find("ROWS"), 4, std::to_string(rowCount));

        RowSink warmUp;
        const QueryStatus warmUpStatus = runQuery(text, &warmUp);
        ASSERT_TRUE(warmUpStatus.isOk()) << warmUpStatus.getError();

        RowSink sink;
        const AllocationCounter allocations;
        const QueryStatus status = runQuery(text, &sink);
        allocationCount = allocations.getCount();

        ASSERT_TRUE(status.isOk()) << status.getError();
        sink.sortedRows(rows);
    }

    void expectNoAllocationPerChunk(const std::string& query, const Rows& expected) {
        Rows fewerRows;
        size_t fewerAllocations = 0;
        countAllocations(query, 100 * CHUNK_SIZE, fewerRows, fewerAllocations);

        Rows moreRows;
        size_t moreAllocations = 0;
        countAllocations(query, 200 * CHUNK_SIZE, moreRows, moreAllocations);

        EXPECT_EQ(fewerRows, expected);
        EXPECT_EQ(moreRows, expected);
        EXPECT_EQ(moreAllocations, fewerAllocations) << "100 chunks: " << fewerAllocations << " allocations, 200 chunks: " << moreAllocations;
    }
};

TEST_F(RaisingConstantOncePerRunTest, computesARangeOverAComputedBoundOncePerQuery) {
    expectNoAllocationPerChunk("WITH toInteger('1000') AS n UNWIND range(1, ROWS) AS i WITH i, n WHERE i IN range(1, n) RETURN count(*)",
                               {{"1000"}});
}

TEST_F(RaisingConstantOncePerRunTest, computesARangeOverAnOuterRowOncePerOuterRow) {
    expectNoAllocationPerChunk("UNWIND [1000, 2000] AS n "
                               "CALL { WITH n UNWIND range(1, ROWS) AS i WITH i WHERE i IN range(1, n) RETURN count(*) AS c } "
                               "RETURN n, c",
                               {{"1000", "1000"}, {"2000", "2000"}});
}

TEST_F(RaisingConstantOncePerRunTest, computesWhatIsComputedFromItOncePerOuterRow) {
    expectNoAllocationPerChunk("UNWIND [10, 20, 30] AS n "
                               "CALL { WITH n UNWIND range(1, ROWS) AS i WITH i WHERE i IN range(1, n * 2) RETURN count(*) AS c } "
                               "RETURN n, c",
                               {{"10", "20"}, {"20", "40"}, {"30", "60"}});
}

TEST_F(RaisingConstantOncePerRunTest, computesTheSizeOfARangeOncePerQuery) {
    expectNoAllocationPerChunk("WITH toInteger('100') AS n UNWIND range(1, ROWS) AS i WITH i, n WHERE i <= size(range(1, n)) RETURN count(*)",
                               {{"100"}});
}
