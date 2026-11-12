#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A count is an unsigned integer. Held in a type-erased cell it is tagged UInt, and a
// write of it follows the rules of an integer cell: into an Int64 property when it is
// in range, into a Double property always. openCypher has one INTEGER type, and Neo4j
// stores 1 and 1.0. A sum over a UInt64 property builds a count past the largest Int64.
class UnsignedCellWriteTest : public WriteQueryTest {
protected:
    void createUnsignedProperty(std::string_view values) {
        applyWrite(std::string("UNWIND ") + std::string(values) + " AS v "
                   "MATCH (n:Person {name: 'Remy'}) WITH v, count(n) AS c "
                   "CREATE (:U {u: c, v: v})");
        applyWrite("MATCH (x:U) SET x.u = [x.v, 'a'][0]");
    }
};

TEST_F(UnsignedCellWriteTest, setsAnUnwoundCountToAnInt64Property) {
    applyWrite("CREATE (:Thing {age: 1, score: 1.5})");
    applyWrite("MATCH (n:Thing) WITH n, count(n) AS c UNWIND [c, 'x'] AS v "
               "WITH n, v WHERE v <> 'x' SET n.age = v");
    expectRows("MATCH (n:Thing) RETURN n.age", {{"1"}});
}

TEST_F(UnsignedCellWriteTest, setsAnUnwoundCountToADoubleProperty) {
    applyWrite("CREATE (:Thing {age: 1, score: 1.5})");
    applyWrite("MATCH (n:Thing) WITH n, count(n) AS c UNWIND [c, 'x'] AS v "
               "WITH n, v WHERE v <> 'x' SET n.score = v");
    expectRows("MATCH (n:Thing) RETURN n.score", {{"1.000000"}});
}

TEST_F(UnsignedCellWriteTest, setsACountToAnInt64PropertyOfTheGraph) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c MATCH (p:Person {name: 'Remy'}) SET p.age = [c, 'a'][0]");
    expectRows("MATCH (p:Person) WHERE p.name IN ['Remy', 'Adam'] RETURN p.name, p.age",
               {{"Remy", "8"}, {"Adam", "32"}});
}

TEST_F(UnsignedCellWriteTest, setsTheLargestInt64ToAnInt64Property) {
    createUnsignedProperty("[9223372036854775807]");
    applyWrite("MATCH (x:U) WITH sum(x.u) AS s MATCH (p:Person {name: 'Remy'}) SET p.age = [s, 'a'][0]");
    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN p.age", {{"9223372036854775807"}});
}

TEST_F(UnsignedCellWriteTest, raisesOnACountPastTheLargestInt64NamingIt) {
    createUnsignedProperty("[9223372036854775807, 1]");
    expectWriteError("MATCH (x:U) WITH sum(x.u) AS s MATCH (p:Person {name: 'Remy'}) SET p.age = [s, 'a'][0]",
                     "9223372036854775808");
}

TEST_F(UnsignedCellWriteTest, raisesOnATypedCountPastTheLargestInt64NamingIt) {
    createUnsignedProperty("[9223372036854775807, 1]");
    expectWriteError("MATCH (x:U) WITH sum(x.u) AS s MATCH (p:Person {name: 'Remy'}) SET p.age = s",
                     "9223372036854775808");
}

TEST_F(UnsignedCellWriteTest, setsACountPastTheLargestInt64ToADoubleProperty) {
    createUnsignedProperty("[9223372036854775807, 1]");
    applyWrite("CREATE (:Thing {score: 1.5})");
    applyWrite("MATCH (x:U) WITH sum(x.u) AS s MATCH (n:Thing) SET n.score = [s, 'a'][0]");
    expectRows("MATCH (n:Thing) RETURN n.score, n.score > 0.0", {{"9223372036854775808.000000", "true"}});
}

TEST_F(UnsignedCellWriteTest, createsANodeWithACountForAnInt64Property) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c CREATE (:Person {name: 'New', age: [c, 'a'][0]})");
    expectRows("MATCH (p:Person {name: 'New'}) RETURN p.age", {{"8"}});
}

TEST_F(UnsignedCellWriteTest, mergesANodeWithACountForAnInt64Property) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c MERGE (:Person {name: 'New', age: [c, 'a'][0]})");
    expectRows("MATCH (p:Person {name: 'New'}) RETURN p.age", {{"8"}});
}

TEST_F(UnsignedCellWriteTest, mergesAMapHoldingACountIntoInt64AndDoubleProperties) {
    applyWrite("CREATE (:Thing {age: 1, score: 1.5})");
    applyWrite("MATCH (n:Person) WITH count(n) AS c UNWIND [{age: c, score: c}] AS m MATCH (t:Thing) SET t += m");
    expectRows("MATCH (t:Thing) RETURN t.age, t.score", {{"8", "8.000000"}});
}

TEST_F(UnsignedCellWriteTest, replacesThePropertiesWithAMapHoldingACount) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c UNWIND [{name: 'Remy', age: c}] AS m "
               "MATCH (p:Person {name: 'Remy'}) SET p = m");
    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN p.age", {{"8"}});
}

TEST_F(UnsignedCellWriteTest, typesANewPropertyDoubleFromACountBeforeADouble) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c UNWIND [c, 2.5] AS x CREATE (:W {q: x})");
    expectRows("MATCH (w:W) RETURN w.q", {{"8.000000"}, {"2.500000"}});
}

TEST_F(UnsignedCellWriteTest, typesANewPropertyDoubleFromACountAfterADouble) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c UNWIND [2.5, c] AS x CREATE (:W {q: x})");
    expectRows("MATCH (w:W) RETURN w.q", {{"2.500000"}, {"8.000000"}});
}

TEST_F(UnsignedCellWriteTest, typesANewPropertyDoubleFromMapsHoldingACountAndADouble) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c "
               "UNWIND [{name: 'Remy', q: c}, {name: 'Adam', q: 2.5}] AS m "
               "MATCH (p:Person {name: m.name}) SET p += m");
    expectRows("MATCH (p:Person) WHERE p.q IS NOT NULL RETURN p.name, p.q",
               {{"Remy", "8.000000"}, {"Adam", "2.500000"}});
}

TEST_F(UnsignedCellWriteTest, typesANewPropertyDoubleFromMapsHoldingADoubleAndACount) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c "
               "UNWIND [{name: 'Remy', q: 2.5}, {name: 'Adam', q: c}] AS m "
               "MATCH (p:Person {name: m.name}) SET p += m");
    expectRows("MATCH (p:Person) WHERE p.q IS NOT NULL RETURN p.name, p.q",
               {{"Remy", "2.500000"}, {"Adam", "8.000000"}});
}

TEST_F(UnsignedCellWriteTest, raisesOnAMapHoldingACountPastTheLargestInt64NamingIt) {
    createUnsignedProperty("[9223372036854775807, 1]");
    expectWriteError("MATCH (x:U) WITH sum(x.u) AS s UNWIND [{age: s}] AS m "
                     "MATCH (p:Person {name: 'Remy'}) SET p += m",
                     "9223372036854775808");
}

TEST_F(UnsignedCellWriteTest, setsACountToAnInt64EdgeProperty) {
    applyWrite("MATCH (a:Person {name: 'Remy'}), (b:Person {name: 'Adam'}) CREATE (a)-[:RATES {w: 1}]->(b)");
    applyWrite("MATCH (n:Person) WITH count(n) AS c MATCH ()-[r:RATES]->() SET r.w = [c, 'a'][0]");
    expectRows("MATCH ()-[r:RATES]->() RETURN r.w", {{"8"}});
}

TEST_F(UnsignedCellWriteTest, raisesOnATypedNegativeIntegerSetToAnUnsignedProperty) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c CREATE (:T {u: c})");
    expectWriteError("MATCH (t:T) SET t.u = -1",
                     "Cannot set a property of type 'UInt64' to the negative integer -1");
}

TEST_F(UnsignedCellWriteTest, writesACountAfterAnIntegerToANewProperty) {
    applyWrite("MATCH (n:Person) WITH count(n) AS c UNWIND [3, c] AS x CREATE (:W {q: x})");
    expectRows("MATCH (w:W) RETURN w.q", {{"3"}, {"8"}});
}

TEST_F(UnsignedCellWriteTest, raisesOnANegativeIntegerBeforeACount) {
    expectWriteError("MATCH (n:Person) WITH count(n) AS c UNWIND [-1, c] AS x CREATE (:W {q: x})",
                     "Cannot set a property of type 'UInt64' to the negative integer -1");
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
