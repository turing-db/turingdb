#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// IN against a list a run of rows shares - a constant, or one list carried along the rows -
// looks each value up in a hash of the list. It answers what a scan of the list answers.
class InRepeatedListTest : public WriteQueryTest {
protected:
    void expectRowsAtEveryChunkSize(const std::string& query, const Rows& expected) {
        for (const size_t chunkSize : {1, 2, 3, 64}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRows(query, expected);
        }
    }

    // The query run once with the list it names as LIST, which a run of rows shares, and once
    // with a copy of it built for each row, which IN scans: the copy reads the row's variable
    void expectScannedAnswers(const std::string& query, const std::string& variable) {
        const std::string shared = withList(query, "list");
        const std::string copied = withList(query, "[element IN list WHERE " + variable + " IS NULL OR " + variable + " IS NOT NULL | element]");

        for (const size_t chunkSize : {1, 2, 3, 64}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            RowSink scanned;
            const QueryStatus scannedStatus = runQuery(copied, &scanned);
            ASSERT_TRUE(scannedStatus.isOk()) << scannedStatus.getError();

            RowSink hashed;
            const QueryStatus hashedStatus = runQuery(shared, &hashed);
            ASSERT_TRUE(hashedStatus.isOk()) << hashedStatus.getError();

            Rows scannedRows;
            scanned.sortedRows(scannedRows);

            Rows hashedRows;
            hashed.sortedRows(hashedRows);

            EXPECT_FALSE(hashedRows.empty());
            EXPECT_EQ(hashedRows, scannedRows);
        }
    }

    static std::string withList(const std::string& query, const std::string& list) {
        std::string result = query;
        result.replace(result.find("LIST"), 4, list);
        return result;
    }
};

TEST_F(InRepeatedListTest, findsIntegersInAConstantList) {
    expectRowsAtEveryChunkSize("UNWIND [0, 3, 12, 25] AS x RETURN x, x IN range(1, 20) AS found",
                               {{"0", "false"}, {"3", "true"}, {"12", "true"}, {"25", "false"}});
}

TEST_F(InRepeatedListTest, answersNullForAValueNotFoundBesideANull) {
    expectRowsAtEveryChunkSize("UNWIND [3, 25] AS x RETURN x, x IN [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, null] AS found",
                               {{"3", "true"}, {"25", "null"}});
}

TEST_F(InRepeatedListTest, answersNullForANullValue) {
    expectRowsAtEveryChunkSize("UNWIND [1, null, 2] AS x RETURN x, x IN range(1, 20) AS found",
                               {{"1", "true"}, {"null", "null"}, {"2", "true"}});
}

TEST_F(InRepeatedListTest, findsANumberOfTheOtherKind) {
    expectRowsAtEveryChunkSize("UNWIND [2.0, 2.5, 20.0] AS x RETURN x, x IN range(1, 20) AS found",
                               {{"2.000000", "true"}, {"2.500000", "false"}, {"20.000000", "true"}});

    expectRowsAtEveryChunkSize("UNWIND [3, 11] AS x RETURN x, x IN [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0] AS found",
                               {{"3", "true"}, {"11", "false"}});
}

TEST_F(InRepeatedListTest, findsStringsAmongValuesOfOtherKinds) {
    expectRowsAtEveryChunkSize("UNWIND ['Remy', 'Zed', '1'] AS s "
                               "RETURN s, s IN [1, 2, 3, 4, 5, 6, 7, 8, [1], {a: 1}, 'Remy'] AS found",
                               {{"Remy", "true"}, {"Zed", "false"}, {"1", "false"}});
}

TEST_F(InRepeatedListTest, findsStringsInAListCarriedAlongTheRows) {
    expectScannedAnswers("MATCH (p:Person) WITH collect(p.name) + ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', null] AS list "
                         "MATCH (n) RETURN n.name, n.name IN LIST AS found",
                         "n");
}

TEST_F(InRepeatedListTest, findsNodesInAListCarriedAlongTheRows) {
    expectScannedAnswers("MATCH (p:Person) WITH collect(p) + range(1000, 1010) AS list "
                         "MATCH (n) RETURN n.name, n IN LIST AS found",
                         "n");
}

TEST_F(InRepeatedListTest, findsNodesByTheIntegersOfTheirIDs) {
    expectScannedAnswers("WITH range(0, 3) + range(1000, 1010) AS list MATCH (n) RETURN n.name, n IN LIST AS found", "n");
}

TEST_F(InRepeatedListTest, findsNumbersOfEitherKindInAListOfMixedValues) {
    expectScannedAnswers("WITH [1, 2.0, 3, 4.5, 5, 6, 7, 8, 9, null, 'x'] AS list "
                         "UNWIND [1, 2, 3, 4, 10] AS x RETURN x, x IN LIST AS found",
                         "x");

    expectScannedAnswers("WITH [1, 2.0, 3, 4.5, 5, 6, 7, 8, 9, null, 'x'] AS list "
                         "UNWIND [1.0, 2.0, 4.5, 9.5] AS x RETURN x, x IN LIST AS found",
                         "x");
}
