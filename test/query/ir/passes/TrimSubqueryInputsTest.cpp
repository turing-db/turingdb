#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <string>
#include <string_view>

#include "QueryStatus.h"

#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// An EXISTS, COUNT or COLLECT takes every column in flight in, and keeps only the ones its
// body reads: the hops ahead of it then stop carrying the others
class TrimSubqueryInputsTest : public WriteQueryTest {
protected:
    void explainDB(std::string_view query, std::string& dump) {
        StringRowSink sink;
        const QueryStatus status = runQuery("EXPLAIN (db) " + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == "db") {
                dump = row.back();
            }
        }
    }

    // The operands of the first op of that name, as the text between its parentheses
    static std::string operandsOf(const std::string& dump, std::string_view opName) {
        const size_t opStart = dump.find(std::string(opName) + "(");
        if (opStart == std::string::npos) {
            return {};
        }

        const size_t open = opStart + opName.size() + 1;
        const size_t close = dump.find(')', open);

        return dump.substr(open, close - open);
    }

    static size_t operandCount(const std::string& operands) {
        if (operands.empty()) {
            return 0;
        }

        return static_cast<size_t>(std::count(operands.begin(), operands.end(), ',')) + 1;
    }
};

TEST_F(TrimSubqueryInputsTest, takesInOnlyTheColumnsAnExistsReads) {
    const std::string query = "MATCH (a:Person)-[r]->(b)-[s]->(c) "
                              "WHERE EXISTS { (b)-[:INTERESTED_IN]->(:Interest) } "
                              "RETURN a.name, c.name";

    std::string dump;
    explainDB(query, dump);

    EXPECT_EQ(operandCount(operandsOf(dump, "db.exists_subquery")), 1) << dump;
}

TEST_F(TrimSubqueryInputsTest, takesInOnlyTheColumnsACountReads) {
    std::string dump;
    explainDB("MATCH (a:Person)-[r]->(b)-[s]->(c) "
              "RETURN a.name, c.name, COUNT { (b)-[:INTERESTED_IN]->(:Interest) } AS n",
              dump);

    EXPECT_EQ(operandCount(operandsOf(dump, "db.count_subquery")), 1) << dump;
}

TEST_F(TrimSubqueryInputsTest, takesInOnlyTheColumnsACollectReads) {
    std::string dump;
    explainDB("MATCH (a:Person)-[r]->(b)-[s]->(c) "
              "RETURN a.name, c.name, COLLECT { MATCH (b)-[:INTERESTED_IN]->(i) RETURN i.name } AS names",
              dump);

    EXPECT_EQ(operandCount(operandsOf(dump, "db.collect_subquery")), 1) << dump;
}

// A body reading no column of the rows still answers once for each of them
TEST_F(TrimSubqueryInputsTest, keepsOneColumnToAnswerEachRowBy) {
    std::string dump;
    explainDB("MATCH (a:Person)-[r]->(b) RETURN a.name, b.name, COUNT { MATCH (i:Interest) } AS n", dump);

    EXPECT_EQ(operandCount(operandsOf(dump, "db.count_subquery")), 1) << dump;

    expectRows("MATCH (a:Person)-[r:KNOWS_WELL]->(b) RETURN a.name, b.name, COUNT { MATCH (i:Interest) } AS n",
               {{"Remy", "Adam", "10"}, {"Adam", "Remy", "10"}});
}

TEST_F(TrimSubqueryInputsTest, answersForTheRowsItWasHanded) {
    expectRows("MATCH (a:Person)-[:KNOWS_WELL]->(b)-[:INTERESTED_IN]->(c) "
               "WHERE EXISTS { (b)-[:INTERESTED_IN]->(:Interest {name: 'Bio'}) } "
               "RETURN a.name, b.name, c.name, COUNT { (a)-[:INTERESTED_IN]->() } AS n",
               {{"Remy", "Adam", "Bio", "3"}, {"Remy", "Adam", "Cooking", "3"}});
}
