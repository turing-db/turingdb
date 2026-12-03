#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>
#include <vector>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "IRTestRows.h"
#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A WHEN body whose branches each keep every row paired with the input row it came from
// runs once over the rows in flight: each branch over the rows its predicate picks
class ConditionalCarriedRowsTest : public WriteQueryTest {
protected:
    void explain(std::string_view query, StringRowSink& sink) {
        const QueryStatus status = runQuery(query, &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
    }

    static std::string_view dumpOf(const StringRowSink& sink, std::string_view stage) {
        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == stage) {
                return row.back();
            }
        }

        return {};
    }

    static bool contains(std::string_view text, std::string_view part) {
        return text.find(part) != std::string_view::npos;
    }

    static size_t countOf(std::string_view text, std::string_view part) {
        size_t count = 0;
        for (size_t position = text.find(part); position != std::string_view::npos; position = text.find(part, position + 1)) {
            count++;
        }

        return count;
    }
};

static constexpr std::string_view INTERESTS_OF_THE_FRENCH =
    "MATCH (p:Person) "
    "CALL (p) { "
    "WHEN p.isFrench THEN { MATCH (p)-[:INTERESTED_IN]->(i) RETURN i.name AS thing } "
    "ELSE { RETURN 'none' AS thing } "
    "} "
    "RETURN p.name, thing";

TEST_F(ConditionalCarriedRowsTest, runsBranchesThatCarryTheirRowsOverEveryRow) {
    StringRowSink sink;
    explain(std::string("EXPLAIN (codegen, nl) ") + std::string(INTERESTS_OF_THE_FRENCH), sink);

    const std::string_view codegen = dumpOf(sink, "codegen");
    EXPECT_EQ(countOf(codegen, "carries_scope"), 2) << codegen;
    EXPECT_FALSE(contains(codegen, "db.row_constant")) << codegen;

    const std::string_view nlProgram = dumpOf(sink, "nl");
    EXPECT_FALSE(contains(nlProgram, "nl.each_row")) << nlProgram;
}

TEST_F(ConditionalCarriedRowsTest, pairsEachRowWithWhatItsBranchMadeOfIt) {
    expectRows(INTERESTS_OF_THE_FRENCH,
               {{"Remy", "Ghosts"}, {"Remy", "Computers"}, {"Remy", "Eighties"},
                {"Adam", "Bio"}, {"Adam", "Cooking"},
                {"Maxime", "Bio"}, {"Maxime", "Padel"},
                {"Luc", "Animals"}, {"Luc", "Computers"},
                {"Martina", "none"}, {"Suhas", "none"}, {"Cyrus", "none"}, {"Doruk", "none"}});
}

// The rows leave in the order of the people they came from, whichever branch each took, at
// every chunk size
TEST_F(ConditionalCarriedRowsTest, handsTheRowsOnInInputOrder) {
    const std::string query =
        "MATCH (p:Person) WITH p ORDER BY p.name "
        "CALL (p) { "
        "WHEN p.isFrench THEN { MATCH (p)-[:INTERESTED_IN]->(i) RETURN i.name AS thing } "
        "ELSE { RETURN 'none' AS thing } "
        "} "
        "RETURN p.name, thing";

    const std::string nextQuery =
        "MATCH (p:Person) WITH p ORDER BY p.name RETURN p "
        "NEXT "
        "WHEN p.isFrench THEN { RETURN p.name AS name, 'french' AS thing } "
        "ELSE { RETURN p.name AS name, 'none' AS thing }";

    for (const size_t chunkSize : {1, 7, 65536}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        RowSink sink;
        const QueryStatus status = runQuery(query, &sink);
        ASSERT_TRUE(status.isOk()) << status.getError();

        std::vector<std::string> people;
        for (const Row& row : sink.rows()) {
            if (people.empty() || people.back() != row.front()) {
                people.push_back(row.front());
            }
        }

        const std::vector<std::string> expectedPeople {"Adam", "Cyrus", "Doruk", "Luc", "Martina", "Maxime", "Remy", "Suhas"};
        EXPECT_EQ(people, expectedPeople);

        expectRowsInOrder(nextQuery,
                          {{"Adam", "french"}, {"Cyrus", "none"}, {"Doruk", "none"}, {"Luc", "french"},
                           {"Martina", "none"}, {"Maxime", "french"}, {"Remy", "french"}, {"Suhas", "none"}});
    }
}

// Only Remy and Adam have an age: the predicate is null for the 6 others, who take the ELSE
TEST_F(ConditionalCarriedRowsTest, sendsTheRowsOfANullPredicateOn) {
    expectRows("MATCH (p:Person) "
               "CALL (p) { "
               "WHEN p.age > 30 THEN { MATCH (p)-[:INTERESTED_IN]->(i) WHERE i.name STARTS WITH 'C' RETURN i.name AS thing } "
               "WHEN p.isFrench THEN { RETURN 'french' AS thing } "
               "ELSE { RETURN p.name + '?' AS thing } "
               "} "
               "RETURN p.name, thing",
               {{"Remy", "Computers"}, {"Adam", "Cooking"},
                {"Maxime", "french"}, {"Luc", "french"},
                {"Martina", "Martina?"}, {"Suhas", "Suhas?"}, {"Cyrus", "Cyrus?"}, {"Doruk", "Doruk?"}});
}

// A branch counting per input row cannot run over every row at once
TEST_F(ConditionalCarriedRowsTest, runsABodyWithAnAggregatingBranchOneRowAtATime) {
    StringRowSink sink;
    explain("EXPLAIN (codegen, nl) "
            "MATCH (p:Person) "
            "CALL (p) { "
            "WHEN p.isFrench THEN { MATCH (p)-[:INTERESTED_IN]->(i) RETURN count(i) AS n } "
            "ELSE { RETURN 0 AS n } "
            "} "
            "RETURN p.name, n",
            sink);

    const std::string_view codegen = dumpOf(sink, "codegen");
    EXPECT_FALSE(contains(codegen, "carries_scope")) << codegen;

    const std::string_view nlProgram = dumpOf(sink, "nl");
    EXPECT_TRUE(contains(nlProgram, "nl.each_row")) << nlProgram;
}

TEST_F(ConditionalCarriedRowsTest, runsTheWhenOfANextSegmentOverTheWholeTable) {
    const std::string query =
        "MATCH (p:Person) RETURN p, p.isFrench AS french "
        "NEXT "
        "WHEN french THEN { MATCH (p)-[:INTERESTED_IN]->(i) RETURN p.name AS name, i.name AS thing } "
        "ELSE { RETURN p.name AS name, 'none' AS thing }";

    StringRowSink sink;
    explain("EXPLAIN (codegen, nl) " + query, sink);

    // The branches read the rows in flight, and what they return replaces them: no CALL
    // hands the rows back
    const std::string_view codegen = dumpOf(sink, "codegen");
    EXPECT_TRUE(contains(codegen, "db.conditional(%")) << codegen;
    EXPECT_TRUE(contains(codegen, ") carries_scope(")) << codegen;
    EXPECT_FALSE(contains(codegen, "db.call_subquery")) << codegen;
    EXPECT_FALSE(contains(codegen, "`hidden_")) << codegen;

    const std::string_view nlProgram = dumpOf(sink, "nl");
    EXPECT_FALSE(contains(nlProgram, "nl.each_row")) << nlProgram;

    for (const size_t chunkSize : {1, 2, 3, 5, 64}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRows(query,
                   {{"Remy", "Ghosts"}, {"Remy", "Computers"}, {"Remy", "Eighties"},
                    {"Adam", "Bio"}, {"Adam", "Cooking"},
                    {"Maxime", "Bio"}, {"Maxime", "Padel"},
                    {"Luc", "Animals"}, {"Luc", "Computers"},
                    {"Martina", "none"}, {"Suhas", "none"}, {"Cyrus", "none"}, {"Doruk", "none"}});
    }
}

// A row no branch is taken for leaves the table, and a branch that matches nothing for a
// row leaves none of it either
TEST_F(ConditionalCarriedRowsTest, dropsTheRowsNoBranchKeeps) {
    expectRows("MATCH (p:Person) RETURN p "
               "NEXT "
               "WHEN p.isFrench THEN { MATCH (p)-[:KNOWS_WELL]->(k) RETURN p.name AS name, k.name AS friend }",
               {{"Remy", "Adam"}, {"Adam", "Remy"}});
}

TEST_F(ConditionalCarriedRowsTest, padsTheRowsOfAnOptionalCallNoBranchKeeps) {
    expectRows("MATCH (p:Person) "
               "OPTIONAL CALL (p) { "
               "WHEN p.isFrench THEN { MATCH (p)-[:KNOWS_WELL]->(k) RETURN k.name AS friend } "
               "ELSE { MATCH (p)-[:INTERESTED_IN]->(i) WHERE i.name = 'Gym' RETURN i.name AS friend } "
               "} "
               "RETURN p.name, friend",
               {{"Remy", "Adam"}, {"Adam", "Remy"}, {"Maxime", "null"}, {"Luc", "null"},
                {"Martina", "null"}, {"Suhas", "Gym"}, {"Cyrus", "Gym"}, {"Doruk", "Gym"}});
}

// The rows each branch hands back are the input rows as that branch left them, so a column
// the body does not return still lines up with the ones it does
TEST_F(ConditionalCarriedRowsTest, handsBackTheInputsAsEachBranchLeftThem) {
    expectRows("MATCH (p:Person)-[:INTERESTED_IN]->(i:Interest) "
               "CALL (p) { "
               "WHEN p.isFrench THEN { MATCH (p)-[:KNOWS_WELL]->(k) RETURN k.name AS friend } "
               "ELSE { RETURN null AS friend } "
               "} "
               "WITH p, i, friend WHERE i.name IN ['Ghosts', 'Bio', 'Gym'] "
               "RETURN p.name, i.name, friend",
               {{"Remy", "Ghosts", "Adam"}, {"Adam", "Bio", "Remy"},
                {"Suhas", "Gym", "null"}, {"Cyrus", "Gym", "null"}, {"Doruk", "Gym", "null"}});
}
