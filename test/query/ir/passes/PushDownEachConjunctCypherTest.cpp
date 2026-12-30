#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// A comparison chain is one filter whose mask is a conjunction: each link is applied after the
// op binding what it reads, and the rows are those of the chain applied at the end
class PushDownEachConjunctCypherTest : public CallV3Test {
protected:
    void explain(std::string_view query, std::string& program) {
        StringRowSink explained;
        runQuery("EXPLAIN (db) " + std::string(query), explained);

        const Rows& explainedRows = explained.getRows();
        ASSERT_EQ(explainedRows.size(), 1u) << query;
        program = explainedRows.front().back();
    }

    void expectRows(std::string_view query, const Rows& expected) {
        StringRowSink sink;
        runQuery(query, sink);

        Rows rows;
        sink.sortedRows(rows);

        EXPECT_EQ(rows, expected) << query;
    }

    // Whether @param first is written in @param program before @param second
    static void expectBefore(const std::string& program, std::string_view first, std::string_view second) {
        const size_t firstPosition = program.find(first);
        const size_t secondPosition = program.find(second);
        ASSERT_NE(firstPosition, std::string::npos) << program;
        ASSERT_NE(secondPosition, std::string::npos) << program;

        EXPECT_LT(firstPosition, secondPosition) << program;
    }
};

// Remy and Adam are the only people with an age, 32, and each knows the other well
TEST_F(PushDownEachConjunctCypherTest, testsTheFirstLinkBeforeTheHop) {
    const std::string query = "MATCH (a:Person)-[:KNOWS_WELL]->(b:Person) WHERE 30 < a.age <= b.age RETURN a.name, b.name";

    std::string program;
    explain(query, program);
    expectBefore(program, "db.lt", "KNOWS_WELL");

    expectRows(query, {{"Adam", "Remy"}, {"Remy", "Adam"}});
}

TEST_F(PushDownEachConjunctCypherTest, testsTheFirstLinkOfAProjectedChainBeforeTheHop) {
    const std::string query = "MATCH (a:Person)-[:KNOWS_WELL]->(b:Person) WITH a, b WHERE 30 < a.age <= b.age RETURN a.name, b.name";

    std::string program;
    explain(query, program);
    expectBefore(program, "db.lt", "KNOWS_WELL");

    expectRows(query, {{"Adam", "Remy"}, {"Remy", "Adam"}});
}

// Adam is interested in Bio and Cooking, Remy in Ghosts, Computers and Eighties
TEST_F(PushDownEachConjunctCypherTest, testsEachLinkBeforeTheNextHop) {
    const std::string query = "MATCH (a:Person)-[:KNOWS_WELL]->(b:Person)-[:INTERESTED_IN]->(i:Interest) "
                              "WHERE 30 < a.age <= b.age RETURN a.name, b.name, i.name";

    std::string program;
    explain(query, program);
    expectBefore(program, "db.lt", "KNOWS_WELL");
    expectBefore(program, "db.lte", "INTERESTED_IN");

    expectRows(query, {{"Adam", "Remy", "Computers"},
                       {"Adam", "Remy", "Eighties"},
                       {"Adam", "Remy", "Ghosts"},
                       {"Remy", "Adam", "Bio"},
                       {"Remy", "Adam", "Cooking"}});
}

// A link no row holds a value for drops the row wherever it is tested
TEST_F(PushDownEachConjunctCypherTest, dropsTheRowsALinkOverANullDrops) {
    expectRows("MATCH (a:Person)-[:INTERESTED_IN]->(i:Interest) WHERE 30 < a.age <= i.age RETURN a.name, i.name", {});
    expectRows("MATCH (a:Person)-[:KNOWS_WELL]->(b:Person) WHERE 40 < a.age <= b.age RETURN a.name, b.name", {});
}
