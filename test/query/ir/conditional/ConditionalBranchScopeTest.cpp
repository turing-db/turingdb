#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "IRTestRows.h"
#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// What a branch of a WHEN does to its rows stays in the branch: a WHERE of one branch
// filters the rows that take it, in the NEXT form as in the CALL form
class ConditionalBranchScopeTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 7, 65536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check();
        }
    }

    // The same WHEN over @param rows as a NEXT segment and as the body of a CALL importing
    // @param imports, returning @param returned
    void expectBothForms(const std::string& rows,
                         const std::string& imports,
                         const std::string& when,
                         const std::string& returned,
                         const Rows& expected) {
        expectRows(rows + " RETURN " + imports + " NEXT " + when + " NEXT RETURN " + returned, expected);
        expectRows(rows + " CALL (" + imports + ") { " + when + " } RETURN " + returned, expected);
    }

    void explain(std::string_view stage, std::string_view query, std::string& program) {
        StringRowSink sink;
        const std::string explained = "EXPLAIN (" + std::string(stage) + ") " + std::string(query);
        const QueryStatus status = runQuery(explained, &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        ASSERT_EQ(sink.getRows().size(), 1);

        program = sink.getRows().front().back();
    }
};

// Remy, Adam, Maxime and Luc are French; of them Maxime has no PhD. Of the 4 others, the
// filter of the first branch would keep Martina alone. Only Remy and Adam have an age.
TEST_F(ConditionalBranchScopeTest, filtersTheRowsOfTheBranchHoldingTheFilter) {
    atEveryChunkSize([this] {
        expectBothForms("MATCH (p:Person)",
                        "p",
                        "WHEN p.isFrench THEN { WITH p WHERE p.hasPhD RETURN p.name AS n } "
                        "ELSE { RETURN p.name + '!' AS n }",
                        "n",
                        {{"Remy"}, {"Adam"}, {"Luc"}, {"Martina!"}, {"Suhas!"}, {"Cyrus!"}, {"Doruk!"}});

        expectBothForms("MATCH (p:Person) WITH p ORDER BY p.name",
                        "p",
                        "WHEN p.name <> 'Maxime' THEN { WITH p WHERE p.age = 32 RETURN p.name AS n } "
                        "ELSE { RETURN p.name + '!' AS n }",
                        "n",
                        {{"Adam"}, {"Remy"}, {"Maxime!"}});
    });
}

// Each of the first 2 branches keeps 1 of its 8 pairs, and the last one its 6 * 8
TEST_F(ConditionalBranchScopeTest, filtersEachBranchOnItsOwnPredicate) {
    atEveryChunkSize([this] {
        expectBothForms("MATCH (p:Person), (q:Person)",
                        "p, q",
                        "WHEN p.name = 'Remy' THEN { WITH p, q WHERE q.name = 'Adam' RETURN p.name AS n, q.name AS m } "
                        "WHEN p.name = 'Adam' THEN { WITH p, q WHERE q.name = 'Luc' RETURN p.name AS n, q.name AS m } "
                        "ELSE { RETURN 'other' AS n, q.name AS m }",
                        "n, count(m)",
                        {{"Remy", "1"}, {"Adam", "1"}, {"other", "48"}});
    });
}

// Remy knows Adam well, and the predicate on p is of the hop's branch alone
TEST_F(ConditionalBranchScopeTest, keepsAPredicateOnAnInputInTheBranchThatMatches) {
    atEveryChunkSize([this] {
        expectBothForms("MATCH (p:Person) UNWIND [1, 2] AS x",
                        "p, x",
                        "WHEN x = 1 THEN { MATCH (p)-[:KNOWS_WELL]->(k) WHERE p.name = 'Remy' RETURN k.name AS n } "
                        "ELSE { RETURN p.name + '!' AS n }",
                        "n",
                        {{"Adam"},
                         {"Remy!"}, {"Adam!"}, {"Maxime!"}, {"Luc!"},
                         {"Martina!"}, {"Suhas!"}, {"Cyrus!"}, {"Doruk!"}});
    });
}

// The node a branch looks up by its name is the branch's own scan: the others keep their rows
TEST_F(ConditionalBranchScopeTest, keepsALookupByPropertyInTheBranchThatMatches) {
    atEveryChunkSize([this] {
        expectBothForms("MATCH (p:Person)",
                        "p",
                        "WHEN p.isFrench THEN { MATCH (q:Person {name: 'Adam'}) WHERE p.name = 'Remy' RETURN q.name AS n } "
                        "WHEN p.hasPhD THEN { MATCH (p)-[:INTERESTED_IN]->(i:Interest {name: 'Cooking'}) RETURN i.name AS n } "
                        "ELSE { RETURN p.name AS n }",
                        "n",
                        {{"Adam"}, {"Cooking"}, {"Suhas"}, {"Cyrus"}, {"Doruk"}});
    });
}

TEST_F(ConditionalBranchScopeTest, handsTheRowsInFlightInAsArguments) {
    const std::string query =
        "MATCH (p:Person) RETURN p "
        "NEXT "
        "WHEN p.isFrench THEN { WITH p WHERE p.hasPhD RETURN p.name AS n } "
        "ELSE { RETURN p.name + '!' AS n }";

    std::string codegen;
    explain("codegen", query, codegen);

    EXPECT_NE(codegen.find("db.conditional(%"), std::string::npos) << codegen;
    EXPECT_NE(codegen.find("carries_scope"), std::string::npos) << codegen;

    // The filter is where the branch put it: below the op, not beside the scan
    std::string optimised;
    explain("db", query, optimised);

    const size_t conditional = optimised.find("db.conditional(");
    const size_t filter = optimised.find("db.filter");
    ASSERT_NE(conditional, std::string::npos) << optimised;
    ASSERT_NE(filter, std::string::npos) << optimised;
    EXPECT_LT(conditional, filter) << optimised;
}
