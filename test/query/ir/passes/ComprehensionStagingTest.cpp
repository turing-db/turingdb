#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// TUR-544. A list comprehension stayed ahead of every other conjunct of a WHERE, so one over
// 100,000 elements ran on all 8 people before a property test kept 2 of them: its result had
// no type, so the size or the index read off it might raise, and the filter its WHERE spells
// in its body is no row computation.
class ComprehensionStagingTest : public CallV3Test {
protected:
    void expectTheAgeTestedFirst(const std::string& query) {
        StringRowSink explained;
        runQuery("EXPLAIN (db) " + query, explained);

        const Rows& explainedRows = explained.getRows();
        ASSERT_EQ(explainedRows.size(), 1u);

        const std::string& program = explainedRows.front().back();
        const size_t firstFilter = program.find("db.filter(");
        const size_t comprehension = program.find("db.list_comprehension(");
        ASSERT_NE(firstFilter, std::string::npos) << program;
        ASSERT_NE(comprehension, std::string::npos) << program;
        EXPECT_LT(firstFilter, comprehension) << program;

        StringRowSink sink;
        runQuery(query, sink);

        Rows rows;
        sink.sortedRows(rows);

        const Rows expected {{"Adam"}, {"Remy"}};
        EXPECT_EQ(rows, expected);
    }
};

TEST_F(ComprehensionStagingTest, testsTheAgeBeforeTheSizeOfAComprehensionWithAWhere) {
    expectTheAgeTestedFirst("MATCH (n:Person) WHERE size([y IN range(1, 100000) WHERE y > id(n)]) > 5 "
                            "AND n.age > 30 RETURN n.name");
}

TEST_F(ComprehensionStagingTest, testsTheAgeBeforeTheSizeOfAComprehensionWithoutAWhere) {
    expectTheAgeTestedFirst("MATCH (n:Person) WHERE size([y IN range(1, 100000) | y > id(n)]) > 5 "
                            "AND n.age > 30 RETURN n.name");
}

TEST_F(ComprehensionStagingTest, testsTheAgeBeforeAnIndexIntoAComprehension) {
    expectTheAgeTestedFirst("MATCH (n:Person) WHERE [y IN range(1, 100000) WHERE y > id(n)][0] > 0 "
                            "AND n.age > 30 RETURN n.name");
}

TEST_F(ComprehensionStagingTest, testsTheAgeBeforeTheSizeOfASliceOfAComprehension) {
    expectTheAgeTestedFirst("MATCH (n:Person) WHERE size([y IN range(1, 100000) WHERE y > id(n)][0..3]) > 2 "
                            "AND n.age > 30 RETURN n.name");
}

TEST_F(ComprehensionStagingTest, testsTheAgeBeforeAComprehensionWrittenAfterAWith) {
    expectTheAgeTestedFirst("MATCH (n:Person) WHERE n.age > 30 WITH n "
                            "WHERE size([y IN range(1, 100000) WHERE y > id(n)]) > 5 RETURN n.name");
}
