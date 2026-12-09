#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// An OPTIONAL MATCH hands its rows on in the order of its input rows only where an op past it
// reads that order. A count, a min, a max or a sum of integers answers the same for any order,
// so under one the rows leave as the pattern matched them, then the rows it missed.
class OptionalMatchAnyOrderTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("CREATE (:L {v: 2, w: 0.1}), (:L {v: 4, w: 0.2}), (:L {v: 4, w: 0.3}), (:L {v: 6, w: 1e16}), "
                   "(:L {v: 8, w: 1.0}), (:L {v: 10, w: -1e16})");
    }

    void explain(std::string_view dialect, std::string_view query, std::string& dump) {
        StringRowSink sink;
        const QueryStatus status = runQuery("EXPLAIN (" + std::string(dialect) + ") " + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == dialect) {
                dump = row.back();
            }
        }
    }

    void expectAnyOrder(std::string_view query, bool anyOrder) {
        for (const std::string_view dialect : {"db", "nl"}) {
            SCOPED_TRACE(dialect);

            std::string dump;
            explain(dialect, query, dump);
            ASSERT_NE(dump.find("optional_"), std::string::npos) << dump;
            EXPECT_EQ(dump.find("any_order") != std::string::npos, anyOrder) << dump;
        }
    }

    void expectRowsAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }
    }
};

TEST_F(OptionalMatchAnyOrderTest, drainsInAnyOrderUnderACount) {
    const std::string_view query = "UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) RETURN count(i), count(n)";

    expectAnyOrder(query, true);
    expectRowsAtEveryChunkSize(query, {{"11", "6"}});
}

TEST_F(OptionalMatchAnyOrderTest, drainsInAnyOrderUnderACountOfTheMissedRows) {
    const std::string_view query = "UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) WITH i, n WHERE n IS NULL RETURN count(i)";

    expectAnyOrder(query, true);
    expectRowsAtEveryChunkSize(query, {{"5"}});
}

TEST_F(OptionalMatchAnyOrderTest, drainsInAnyOrderUnderASumOfIntegersAMinAndAMax) {
    const std::string_view query = "UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) RETURN sum(i), min(i), max(n.v)";

    expectAnyOrder(query, true);
    expectRowsAtEveryChunkSize(query, {{"59", "1", "10"}});
}

TEST_F(OptionalMatchAnyOrderTest, keepsTheOrderOfTheRowsItReturns) {
    expectAnyOrder("UNWIND range(1, 4) AS i OPTIONAL MATCH (n:L {v: i}) RETURN i, n.v", false);
}

TEST_F(OptionalMatchAnyOrderTest, keepsTheOrderACollectLists) {
    expectAnyOrder("UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) RETURN collect(i)", false);
}

TEST_F(OptionalMatchAnyOrderTest, keepsTheOrderALimitCuts) {
    expectAnyOrder("UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) WITH i, n LIMIT 3 RETURN count(n)", false);
}

// The groups leave in the order their first rows came
TEST_F(OptionalMatchAnyOrderTest, keepsTheOrderOfTheGroups) {
    expectAnyOrder("UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) RETURN n.v, count(i)", false);
}

// A sum of doubles rounds differently in another order
TEST_F(OptionalMatchAnyOrderTest, keepsTheOrderAFloatSumAdds) {
    expectAnyOrder("UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) RETURN sum(n.w)", false);
    expectAnyOrder("UNWIND range(1, 10) AS i OPTIONAL MATCH (n:L {v: i}) RETURN avg(i)", false);
}
