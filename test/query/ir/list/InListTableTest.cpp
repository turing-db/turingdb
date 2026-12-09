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

// IN against a list that holds one value for every row looks values up in one hash table of
// it, built where the list is computed: a run over 200 chunks allocates as much as one over
// 100. A table built for each chunk would allocate once more per chunk.
class InListTableTest : public WriteQueryTest {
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

TEST_F(InListTableTest, buildsOneTableForAListComputedOnce) {
    expectNoAllocationPerChunk("UNWIND range(1, ROWS) AS i WITH i WHERE i IN range(1, 1000) RETURN count(*)", {{"1000"}});
}

TEST_F(InListTableTest, buildsOneTableForEachRowOfAListBoundPerRow) {
    expectNoAllocationPerChunk("UNWIND [range(1, 1000), range(1, 2000)] AS list "
                               "CALL { WITH list UNWIND range(1, ROWS) AS i WITH i WHERE i IN list RETURN count(*) AS c } "
                               "RETURN size(list), c",
                               {{"1000", "1000"}, {"2000", "2000"}});
}

TEST_F(InListTableTest, buildsOneTableForAListBoundByWith) {
    expectNoAllocationPerChunk("WITH range(1, 1000) AS list UNWIND range(1, ROWS) AS i WITH i, list WHERE i IN list RETURN count(*)",
                               {{"1000"}});
}
