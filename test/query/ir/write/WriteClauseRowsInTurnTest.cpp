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

// A query answers as if each clause ran one row at a time, a body once per incoming row, and
// a clause after every row of the clause before it, at any chunk size
class WriteClauseRowsInTurnTest : public WriteQueryTest {
protected:
    // Runs @param scenario once per chunk size, each over 20 (:L<s> {v}) nodes, a
    // (:Hub<s> {id: 1, n: 0, a: 0, state: 'free', flag: true}) and a (:Tmp<s>) of its own,
    // <s> being the text scenario is handed
    template <typename Scenario>
    void atEveryChunkSize(Scenario scenario) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);

            const std::string s = std::to_string(_fixtureCount++);

            _interpreter->setChunkSize(65'536);
            applyWrite("UNWIND range(1, 20) AS i CREATE (:L" + s + " {v: i})");
            applyWrite("CREATE (:Hub" + s + " {id: 1, n: 0, a: 0, state: 'free', flag: true}), (:Tmp" + s + ")");

            _interpreter->setChunkSize(chunkSize);
            scenario(s);
        }

        _interpreter->setChunkSize(65'536);
    }

    void explainNL(std::string_view query, std::string& program) {
        StringRowSink sink;
        const QueryStatus status = runQuery(std::string("EXPLAIN (nl) ") + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        ASSERT_EQ(sink.getRows().size(), 1);

        program = sink.getRows().front().back();
    }

    size_t _fixtureCount {0};
};

TEST_F(WriteClauseRowsInTurnTest, aRowOfASetReadsWhatTheRowsBeforeItWrote) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (n:L" + s + "), (h:Hub" + s + ") SET h.n = h.n + 1");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.n", {{"20"}});

        applyWrite("MATCH (n:L" + s + "), (h:Hub" + s + ") SET h += {a: h.a + 1}");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.a", {{"20"}});
    });
}

TEST_F(WriteClauseRowsInTurnTest, theMatchAheadOfAWriteReadsTheGraphAsItWasForEveryRow) {
    atEveryChunkSize([this](const std::string& s) {
        expectWriteRows("MATCH (n:L" + s + "), (h:Hub" + s + ") WHERE h.state = 'free' SET h.state = 'taken' RETURN count(*) AS c", {{"20"}});

        expectWriteRows("MATCH (n:L" + s + "), (h:Hub" + s + ") WHERE h.flag REMOVE h.flag RETURN count(*) AS c", {{"20"}});
        expectRows("MATCH (h:Hub" + s + ") RETURN h.flag", {{"null"}});

        expectWriteRows("MATCH (n:L" + s + "), (t:Tmp" + s + ") DETACH DELETE t RETURN count(*) AS c", {{"20"}});
        expectRows("MATCH (t:Tmp" + s + ") RETURN count(t)", {{"0"}});

        applyWrite("MATCH (h:Hub" + s + ") CREATE (h)-[:Own" + s + "]->(:Tmp" + s + ")");
        expectWriteRows("MATCH (n:L" + s + "), (h:Hub" + s + ")-[r:Own" + s + "]->(t) DELETE r RETURN count(*) AS c", {{"20"}});
        expectRows("MATCH (:Hub" + s + ")-[r:Own" + s + "]->() RETURN count(r)", {{"0"}});
    });
}

TEST_F(WriteClauseRowsInTurnTest, aRowOfAMergeActionReadsWhatTheRowsBeforeItWrote) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (n:L" + s + ") MERGE (h:Hub" + s + " {id: 1}) ON MATCH SET h.n = h.n + 1");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.n, count(*)", {{"20", "1"}});
    });
}

TEST_F(WriteClauseRowsInTurnTest, aLaterClauseReadsTheWriteOfEveryRow) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (n:L" + s + "), (h:Hub" + s + ") SET h.n = h.n + 1 CREATE (:After" + s + " {seen: h.n})");
        expectRows("MATCH (a:After" + s + ") RETURN a.seen, count(*)", {{"20", "20"}});

        expectWriteRows("MATCH (n:L" + s + "), (h:Hub" + s + ") SET h.last = n.v RETURN count(DISTINCT h.last) AS c", {{"1"}});

        applyWrite("MATCH (h:Hub" + s + ") UNWIND range(1, 20) AS i SET h.last = i");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.last", {{"20"}});

        applyWrite("MATCH (n:L" + s + "), (h:Hub" + s + ") SET h.a = h.a + 1 SET h.b = h.a");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.a, h.b", {{"20", "20"}});
    });
}

TEST_F(WriteClauseRowsInTurnTest, aClauseReadsNoWriteOfALaterClause) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (n:L" + s + "), (h:Hub" + s + ") CREATE (:Before" + s + " {seen: h.a}) SET h.a = h.a + 1");
        expectRows("MATCH (b:Before" + s + ") RETURN b.seen, count(*)", {{"0", "20"}});
        expectRows("MATCH (h:Hub" + s + ") RETURN h.a", {{"20"}});
    });
}

TEST_F(WriteClauseRowsInTurnTest, aBodyThatReadsWhatItWritesRunsOncePerRow) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (n:L" + s + "), (h:Hub" + s + ") CALL (n, h) { SET h.n = h.n + 1 }");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.n", {{"20"}});

        expectWriteRows("MATCH (n:L" + s + "), (h:Hub" + s + ") CALL (n, h) { SET h.last = n.v RETURN h.last AS t } RETURN count(DISTINCT t) AS c",
                        {{"20"}});

        applyWrite("MATCH (n:L" + s + "), (h:Hub" + s + ") CALL (n, h) { WHEN true THEN { SET h.a = h.a + 1 } }");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.a", {{"20"}});
    });
}

TEST_F(WriteClauseRowsInTurnTest, aBranchThatWritesWhatItsConditionReadsIsTakenByOneRow) {
    atEveryChunkSize([this](const std::string& s) {
        expectWriteRows("MATCH (n:L" + s + "), (h:Hub" + s + ") "
                        "CALL (n, h) { WHEN h.state = 'free' THEN { SET h.state = 'taken' RETURN 1 AS first } ELSE { RETURN 0 AS first } } "
                        "RETURN sum(first) AS firsts, count(*) AS c",
                        {{"1", "20"}});

        expectWriteRows("MATCH (n:L" + s + "), (h:Hub" + s + ") RETURN n, h "
                        "NEXT WHEN h.flag THEN { REMOVE h.flag RETURN 1 AS first } ELSE { RETURN 0 AS first } "
                        "NEXT RETURN sum(first) AS firsts, count(*) AS c",
                        {{"1", "20"}});
    });
}

TEST_F(WriteClauseRowsInTurnTest, rowsThatHoldDifferentNodesAreWrittenInOneBatch) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (n:L" + s + ") SET n.v = n.v + 1");
        applyWrite("MATCH (n:L" + s + ") CALL (n) { SET n.v = n.v + 1 }");
        expectRows("MATCH (n:L" + s + ") RETURN sum(n.v), min(n.v), max(n.v)", {{"250", "3", "22"}});
    });

    for (const std::string_view query : {"UNWIND range(1, 10) AS i CREATE (:Bulk {v: i})",
                                         "UNWIND range(1, 10) AS i MERGE (b:Bulk {id: i}) SET b.v = i",
                                         "UNWIND range(1, 10) AS i CALL (i) { CREATE (:Bulk {v: i}) }",
                                         "UNWIND range(1, 10) AS i CREATE (b:Bulk) SET b.v = i",
                                         "MATCH (p:Person) SET p.age = p.age + 1",
                                         "MATCH (p:Person) CALL (p) { SET p.age = p.age + 1 }",
                                         "MATCH (p:Person) CREATE (:Copy {name: p.name})",
                                         "MATCH (p:Person) DETACH DELETE p",
                                         "MATCH (p:Person), (i:Interest) WHERE p.name = i.name CREATE (p)-[:SAME_NAME]->(i)"}) {
        std::string program;
        explainNL(query, program);

        EXPECT_EQ(program.find("nl.each_row"), std::string::npos) << query << "\n" << program;
        EXPECT_EQ(program.find("nl.row_drain"), std::string::npos) << query << "\n" << program;
    }
}

TEST_F(WriteClauseRowsInTurnTest, rowsThatCanHoldOneNodeAreWrittenInTurn) {
    std::string program;
    explainNL("MATCH (p:Person), (i:Interest) SET i.name = i.name + '!'", program);

    EXPECT_NE(program.find("nl.each_row"), std::string::npos) << program;
    EXPECT_EQ(program.find(") whole"), std::string::npos) << program;
}

TEST_F(WriteClauseRowsInTurnTest, aWriteAnotherClauseCanObserveWaitsForEveryRow) {
    for (const std::string_view query : {"MATCH (p:Person), (i:Interest) WHERE i.name <> 'seen' SET i.name = 'seen'",
                                         "MATCH (p:Person) CREATE (:Person {name: p.name})",
                                         "MATCH (p:Person), (i:Interest) SET i.last = p.name RETURN DISTINCT i.last"}) {
        std::string program;
        explainNL(query, program);

        EXPECT_NE(program.find(") whole"), std::string::npos) << query << "\n" << program;
    }
}
