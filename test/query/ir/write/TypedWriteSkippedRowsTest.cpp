#include <gtest/gtest.h>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A SET of a typed integer column writes only some rows of its chunk: none where an
// OPTIONAL MATCH bound no entity, and only the matched ones under ON MATCH. A row it does
// not write is not converted to the property's type, so a value out of its range there
// raises nothing. A count types the property u UInt64. Neo4j writes 5 in each case.
class TypedWriteSkippedRowsTest : public WriteQueryTest {
};

TEST_F(TypedWriteSkippedRowsTest, convertsOnlyTheRowsAnOptionalMatchBinds) {
    applyWrite("MATCH (n:Person {name: 'Remy'}) WITH count(n) AS c CREATE (:T {k: 5, u: c})");
    applyWrite("UNWIND [-1, 5] AS x OPTIONAL MATCH (t:T {k: x}) SET t.u = x");
    expectRows("MATCH (t:T) RETURN t.u", {{"5"}});
}

TEST_F(TypedWriteSkippedRowsTest, convertsOnlyTheRowsOnMatchWrites) {
    applyWrite("MATCH (n:Person {name: 'Remy'}) WITH count(n) AS c CREATE (:T {k: 5, u: c})");
    applyWrite("UNWIND [-1, 5] AS x MERGE (t:T {k: x}) ON MATCH SET t.u = x");
    expectRows("MATCH (t:T) RETURN t.k, t.u", {{"5", "5"}, {"-1", "null"}});
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
