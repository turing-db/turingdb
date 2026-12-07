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

// A LIMIT never stops a loop whose rows a write takes before the LIMIT counts them: every
// row is written, at any chunk size, and the LIMIT cuts what is returned
class LimitBehindWriteTest : public WriteQueryTest {
protected:
    // Runs @param writeQuery, whose %L% is a label of this chunk size alone, expects the
    // rows it returns, then the count of @param countQuery
    void expectWritesEveryRow(std::string_view writeQuery, const Rows& returned, std::string_view countQuery, std::string_view count) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            const std::string label = "L" + std::to_string(_labelCount++);
            expectWriteRows(withLabel(writeQuery, label), returned);
            expectRows(withLabel(countQuery, label), {{std::string(count)}});
        }
    }

    void explainNL(std::string_view query, std::string& program) {
        StringRowSink sink;
        const QueryStatus status = runQuery(std::string("EXPLAIN (nl) ") + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        ASSERT_EQ(sink.getRows().size(), 1);

        program = sink.getRows().front().back();
    }

    static std::string withLabel(std::string_view query, std::string_view label) {
        std::string text {query};
        for (size_t position = text.find("%L%"); position != std::string::npos; position = text.find("%L%", position)) {
            text.replace(position, 3, label);
        }

        return text;
    }

    size_t _labelCount {0};
};

TEST_F(LimitBehindWriteTest, createsForEveryRow) {
    expectWritesEveryRow("UNWIND range(1, 30) AS x CREATE (:%L%) RETURN x LIMIT 1", {{"1"}},
                         "MATCH (n:%L%) RETURN count(n) AS c", "30");

    expectWritesEveryRow("UNWIND range(1, 30) AS x CREATE (:%L%) RETURN x SKIP 2 LIMIT 1", {{"3"}},
                         "MATCH (n:%L%) RETURN count(n) AS c", "30");

    expectWritesEveryRow("UNWIND range(1, 30) AS x CREATE (:%L%) WITH x LIMIT 4 RETURN count(*) AS c", {{"4"}},
                         "MATCH (n:%L%) RETURN count(n) AS c", "30");
}

TEST_F(LimitBehindWriteTest, mergesForEveryRow) {
    expectWritesEveryRow("UNWIND range(1, 30) AS x MERGE (n:%L% {v: x % 10}) RETURN x LIMIT 2", {{"1"}, {"2"}},
                         "MATCH (n:%L%) RETURN count(n) AS c", "10");
}

TEST_F(LimitBehindWriteTest, setsRemovesAndDeletesForEveryRow) {
    expectWritesEveryRow("UNWIND range(1, 30) AS x CREATE (n:%L% {v: x, flag: true}) WITH n SET n.done = true RETURN n.v AS v LIMIT 3",
                         {{"1"}, {"2"}, {"3"}},
                         "MATCH (n:%L%) WHERE n.done RETURN count(n) AS c", "30");

    for (const size_t chunkSize : {1, 7, 65'536}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(65'536);

        const std::string label = "R" + std::to_string(chunkSize);
        applyWrite("UNWIND range(1, 30) AS x CREATE (:" + label + " {v: x, flag: true})");

        _interpreter->setChunkSize(chunkSize);

        expectWriteRows("MATCH (n:" + label + ") SET n.done = true RETURN count(*) AS c LIMIT 1", {{"30"}});
        expectWriteRows("MATCH (n:" + label + ") WITH n ORDER BY n.v REMOVE n.flag RETURN n.v AS v LIMIT 2", {{"1"}, {"2"}});
        expectRows("MATCH (n:" + label + ") WHERE n.flag RETURN count(n) AS c", {{"0"}});

        expectWriteRows("MATCH (n:" + label + ") WITH n, n.v AS v DETACH DELETE n RETURN 1 AS one LIMIT 2", {{"1"}, {"1"}});
        expectRows("MATCH (n:" + label + ") RETURN count(n) AS c", {{"0"}});
    }
}

TEST_F(LimitBehindWriteTest, writesInABodyForEveryRow) {
    expectWritesEveryRow("UNWIND range(1, 30) AS x CALL (x) { CREATE (:%L% {v: x}) } RETURN x LIMIT 1", {{"1"}},
                         "MATCH (n:%L%) RETURN count(n) AS c", "30");

    expectWritesEveryRow("UNWIND range(1, 30) AS x CALL (x) { WHEN x % 2 = 0 THEN { CREATE (:%L% {v: x}) RETURN 1 AS y } "
                         "ELSE { RETURN 0 AS y } } RETURN y LIMIT 1",
                         {{"0"}},
                         "MATCH (n:%L%) RETURN count(n) AS c", "15");

    expectWritesEveryRow("UNWIND range(1, 30) AS x RETURN x NEXT WHEN x % 2 = 0 THEN { CREATE (:%L% {v: x}) RETURN 1 AS y } "
                         "ELSE { RETURN 0 AS y } NEXT RETURN y LIMIT 1",
                         {{"0"}},
                         "MATCH (n:%L%) RETURN count(n) AS c", "15");
}

// The cut sits in the body of a COUNT in a reduce, below the scan whose rows the write takes
TEST_F(LimitBehindWriteTest, writesForEveryRowAheadOfACutInANestedBody) {
    expectWritesEveryRow("MATCH (n:Person) CREATE (:%L%) WITH n "
                         "RETURN n.name, reduce(total = 0, x IN [1, 2] | total + COUNT { OPTIONAL MATCH (n)-->(m) RETURN m LIMIT 1 }) AS c",
                         {{"Remy", "2"}, {"Adam", "2"}, {"Maxime", "2"}, {"Luc", "2"}, {"Martina", "2"}, {"Suhas", "2"}, {"Cyrus", "2"}, {"Doruk", "2"}},
                         "MATCH (n:%L%) RETURN count(n) AS c", "8");
}

// A write behind the LIMIT takes the rows the LIMIT kept, and the loop still stops
TEST_F(LimitBehindWriteTest, stopsTheLoopFeedingAWriteBehindTheLimit) {
    expectWritesEveryRow("UNWIND range(1, 30) AS x WITH x LIMIT 4 CREATE (:%L% {v: x})", {},
                         "MATCH (n:%L%) RETURN count(n) AS c", "4");

    std::string program;
    explainNL("UNWIND range(1, 30) AS x WITH x LIMIT 4 CREATE (:Kept {v: x})", program);

    const size_t unwind = program.find("nl.unwind_range");
    ASSERT_NE(unwind, std::string::npos) << program;

    const size_t loop = program.find("nl.for", unwind);
    ASSERT_NE(loop, std::string::npos) << program;
    EXPECT_NE(program.substr(loop, program.find(':', loop) - loop).find("limit %"), std::string::npos) << program;
}
