#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A WHEN run once per row, since a branch of it holds a LIMIT or an aggregation, takes each
// row through one branch when a later condition holds a subquery.
// A knows B and C and likes two topics, B knows C, C likes one topic, D has no edge
class ConditionalPerRowLaterSubqueryConditionTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("CREATE (a:Member {name: 'A'}), (b:Member {name: 'B'}), (c:Member {name: 'C'}), (d:Member {name: 'D'}), "
                   "(i1:Topic {name: 'I1'}), (i2:Topic {name: 'I2'}), "
                   "(a)-[:KNOWS]->(b), (a)-[:KNOWS]->(c), (b)-[:KNOWS]->(c), (a)-[:LIKES]->(i1), (a)-[:LIKES]->(i2), (c)-[:LIKES]->(i1)");
    }

    void expectRowsAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRows(query, expected);
        }
    }
};

TEST_F(ConditionalPerRowLaterSubqueryConditionTest, aCountConditionBehindABranchWithALimit) {
    expectRowsAtEveryChunkSize("MATCH (p:Member) "
                               "CALL (p) { "
                               "WHEN COUNT { MATCH (p)-[:KNOWS]->() } > 1 THEN { RETURN 'social' AS thing LIMIT 1 } "
                               "WHEN COUNT { MATCH (p)-[:KNOWS]->() } = 1 THEN { RETURN 'one' AS thing } "
                               "ELSE { RETURN 'none' AS thing } "
                               "} "
                               "RETURN p.name, thing",
                               {{"A", "social"}, {"B", "one"}, {"C", "none"}, {"D", "none"}});
}

TEST_F(ConditionalPerRowLaterSubqueryConditionTest, anExistsConditionBehindABranchThatAggregates) {
    expectRowsAtEveryChunkSize("MATCH (p:Member) "
                               "CALL (p) { "
                               "WHEN p.name = 'A' THEN { MATCH (x:Topic) RETURN count(x) AS thing } "
                               "WHEN EXISTS { MATCH (p)-[:KNOWS]->() } THEN { RETURN -1 AS thing } "
                               "ELSE { RETURN -2 AS thing } "
                               "} "
                               "RETURN p.name, thing",
                               {{"A", "2"}, {"B", "-1"}, {"C", "-2"}, {"D", "-2"}});
}

TEST_F(ConditionalPerRowLaterSubqueryConditionTest, anExistsConditionReadingNoRowColumn) {
    expectRowsAtEveryChunkSize("MATCH (p:Member) "
                               "CALL (p) { "
                               "WHEN p.name = 'A' THEN { RETURN 'first' AS thing LIMIT 1 } "
                               "WHEN EXISTS { MATCH (t:Topic) } THEN { RETURN 'second' AS thing } "
                               "ELSE { RETURN 'third' AS thing } "
                               "} "
                               "RETURN p.name, thing",
                               {{"A", "first"}, {"B", "second"}, {"C", "second"}, {"D", "second"}});
}

TEST_F(ConditionalPerRowLaterSubqueryConditionTest, aCollectAndAPatternComprehensionReadingNoRowColumn) {
    expectRowsAtEveryChunkSize("MATCH (p:Member) "
                               "CALL (p) { "
                               "WHEN p.name = 'A' THEN { RETURN 'first' AS thing LIMIT 1 } "
                               "WHEN size(COLLECT { MATCH (t:Topic) RETURN t.name }) = 2 THEN { RETURN 'second' AS thing } "
                               "ELSE { RETURN 'third' AS thing } "
                               "} "
                               "RETURN p.name, thing",
                               {{"A", "first"}, {"B", "second"}, {"C", "second"}, {"D", "second"}});

    expectRowsAtEveryChunkSize("MATCH (p:Member) "
                               "CALL (p) { "
                               "WHEN p.name = 'A' THEN { RETURN 'first' AS thing LIMIT 1 } "
                               "WHEN size([(m:Member)-[:LIKES]->(t:Topic) | t.name]) = 3 THEN { RETURN 'second' AS thing } "
                               "ELSE { RETURN 'third' AS thing } "
                               "} "
                               "RETURN p.name, thing",
                               {{"A", "first"}, {"B", "second"}, {"C", "second"}, {"D", "second"}});
}

TEST_F(ConditionalPerRowLaterSubqueryConditionTest, theBranchesOfANextSegment) {
    expectRowsAtEveryChunkSize("MATCH (p:Member) RETURN p "
                               "NEXT "
                               "WHEN EXISTS { MATCH (p)-[:LIKES]->() } THEN { RETURN p.name AS n, 'likes' AS thing LIMIT 1 } "
                               "WHEN EXISTS { MATCH (p)-[:KNOWS]->() } THEN { RETURN p.name AS n, 'knows' AS thing } "
                               "ELSE { RETURN p.name AS n, 'none' AS thing }",
                               {{"A", "likes"}, {"B", "knows"}, {"C", "likes"}, {"D", "none"}});
}
