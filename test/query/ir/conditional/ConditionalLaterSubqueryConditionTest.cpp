#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A knows B and C and likes two topics, B knows C, C likes one topic, D has no edge
class ConditionalLaterSubqueryConditionTest : public WriteQueryTest {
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

TEST_F(ConditionalLaterSubqueryConditionTest, takesEachRowThroughOneBranchOfACall) {
    expectRowsAtEveryChunkSize("MATCH (p:Member) "
                               "CALL (p) { "
                               "WHEN COUNT { MATCH (p)-[:KNOWS]->() } > 1 THEN { RETURN 'social' AS thing } "
                               "WHEN COUNT { MATCH (p)-[:KNOWS]->() } = 1 THEN { RETURN 'one' AS thing } "
                               "ELSE { RETURN 'none' AS thing } "
                               "} "
                               "RETURN p.name, thing",
                               {{"A", "social"}, {"B", "one"}, {"C", "none"}, {"D", "none"}});
}

TEST_F(ConditionalLaterSubqueryConditionTest, takesEachRowThroughOneBranchOfANextSegment) {
    expectRowsAtEveryChunkSize("MATCH (p:Member) RETURN p "
                               "NEXT "
                               "WHEN p.name = 'A' THEN { RETURN p.name AS n, 'social' AS thing } "
                               "WHEN COUNT { MATCH (p)-[:KNOWS]->() } = 1 THEN { RETURN p.name AS n, 'one' AS thing } "
                               "ELSE { RETURN p.name AS n, 'none' AS thing }",
                               {{"A", "social"}, {"B", "one"}, {"C", "none"}, {"D", "none"}});

    expectRowsAtEveryChunkSize("MATCH (p:Member) RETURN p "
                               "NEXT "
                               "WHEN EXISTS { MATCH (p)-[:LIKES]->() } THEN { RETURN p.name AS n, 'likes' AS thing } "
                               "WHEN EXISTS { MATCH (p)-[:KNOWS]->() } THEN { RETURN p.name AS n, 'knows' AS thing } "
                               "ELSE { RETURN p.name AS n, 'none' AS thing }",
                               {{"A", "likes"}, {"B", "knows"}, {"C", "likes"}, {"D", "none"}});
}
