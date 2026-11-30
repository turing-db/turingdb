#include <gtest/gtest.h>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A property key, a label and an edge type are token names, and Neo4j rejects an empty one:
// "'' is not a valid token name. Token names cannot be empty or contain any null-bytes."
class EmptyPropertyKeyWriteTest : public WriteQueryTest {
};

TEST_F(EmptyPropertyKeyWriteTest, rejectsAnEmptyPropertyKeyOfACreatedNode) {
    expectWriteError("CREATE (n:X {``: 1})", "is not a valid token name");
    expectWriteError("CREATE (n:X {a: 1, ``: 2}) RETURN n.a", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, rejectsAnEmptyPropertyKeyOfACreatedEdge) {
    expectWriteError("CREATE (:X)-[:R {``: 1}]->(:X)", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, rejectsAnEmptyPropertyKeyOfAMergedNode) {
    expectWriteError("MERGE (n:X {``: 1})", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, rejectsSettingAnEmptyPropertyKey) {
    expectWriteError("MATCH (n:Person {name: 'Remy'}) SET n.`` = 1", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, rejectsSettingThePropertiesOfAMapWithAnEmptyKey) {
    expectWriteError("MATCH (n:Person {name: 'Remy'}) SET n = {``: 1}", "is not a valid token name");
    expectWriteError("MATCH (n:Person {name: 'Remy'}) SET n += {``: 1}", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, rejectsSettingThePropertiesOfAComputedMapWithAnEmptyKey) {
    expectWriteError("WITH 1 AS x MATCH (n:Person {name: 'Remy'}) SET n += {``: x}", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, rejectsSettingThePropertiesOfAMapComputedPerRowWithAnEmptyKey) {
    expectWriteError("MATCH (n:Person {name: 'Remy'}) WITH n, {``: n.age} AS m SET n += m", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, rejectsWritingNullUnderAnEmptyPropertyKey) {
    expectWriteError("MATCH (n:Person {name: 'Remy'}) SET n.`` = null", "is not a valid token name");
    expectWriteError("MATCH (n:Person {name: 'Remy'}) SET n += {``: null}", "is not a valid token name");
    expectWriteError("CREATE (n:X {``: null})", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, rejectsAnEmptyLabelOrEdgeType) {
    expectWriteError("CREATE (:``)", "is not a valid token name");
    expectWriteError("CREATE (:X)-[:``]->(:X)", "is not a valid token name");
}

TEST_F(EmptyPropertyKeyWriteTest, writesAMapValueWithAnEmptyKey) {
    applyWrite("CREATE (n:X {attrs: {``: 1}, l: [{``: 2}]})");

    expectRows("MATCH (n:X) RETURN n.attrs[''] AS v, n.l[0][''] AS w", {{"1", "2"}});
}

TEST_F(EmptyPropertyKeyWriteTest, writesAPropertyKeyThatIsNotEmpty) {
    applyWrite("CREATE (n:X {` `: 1})");

    expectRows("MATCH (n:X) RETURN n.` ` AS v", {{"1"}});
}
