#include <gtest/gtest.h>

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace turing::test;

class DoubleEqualityTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("MATCH (n:Interest {name: 'Ghosts'}) SET n.score = 1.5");
        applyWrite("MATCH (n:Interest {name: 'Cooking'}) SET n.score = 1.5");
        applyWrite("MATCH (n:Interest {name: 'Bio'}) SET n.score = 2.5");
        applyWrite("MATCH (n:Interest {name: 'Padel'}) SET n.score = 0.0");

        applyWrite("MATCH (n:Person {name: 'Remy'}) SET n.weight = 1.5");
        applyWrite("MATCH (n:Person {name: 'Adam'}) SET n.weight = 2.5");
        applyWrite("MATCH (n:Person {name: 'Luc'}) SET n.weight = -0.0");

        applyWrite("MATCH ()-[e]->() WHERE e.name = 'Remy -> Adam' SET e.cost = 1.5");
        applyWrite("MATCH ()-[e]->() WHERE e.name = 'Adam -> Remy' SET e.cost = 2.5");
    }
};

TEST_F(DoubleEqualityTest, comparesLiteralsByValue) {
    expectRows("RETURN 171.0 = 171.0, 171.0 <> 171.0, 171.0 = 1.0, 171.0 <> 1.0",
               {{"true", "false", "false", "true"}});
}

TEST_F(DoubleEqualityTest, comparesBoundValues) {
    expectRows("WITH 1.5 AS a, 1.5 AS b, 2.5 AS c RETURN a = b, a <> b, a = c, a <> c",
               {{"true", "false", "false", "true"}});
}

TEST_F(DoubleEqualityTest, equatesPositiveAndNegativeZero) {
    expectRows("RETURN 0.0 = -0.0, 0.0 <> -0.0, -0.0 = 0.0", {{"true", "false", "true"}});
}

TEST_F(DoubleEqualityTest, neverEquatesNaN) {
    expectRows("WITH sqrt(-1.0) AS nan RETURN nan = nan, nan <> nan, nan = 1.0, nan <> 1.0",
               {{"false", "true", "false", "true"}});
}

TEST_F(DoubleEqualityTest, filtersAnUnwoundDouble) {
    expectRows("UNWIND [171.0, 2.5] AS x WITH x WHERE x = 171.0 RETURN x", {{"171.000000"}});
    expectRows("UNWIND [171.0, 2.5] AS x WITH x WHERE x <> 171.0 RETURN x", {{"2.500000"}});
}

TEST_F(DoubleEqualityTest, filtersADoublePropertyOnALiteral) {
    expectRows("MATCH (n) WHERE n.score = 1.5 RETURN n.name", {{"Ghosts"}, {"Cooking"}});
    expectRows("MATCH (n:Interest) WHERE 1.5 = n.score RETURN n.name", {{"Ghosts"}, {"Cooking"}});
    expectRows("MATCH (n:Interest) WHERE n.score = 3.5 RETURN n.name", {});
    expectRows("MATCH (n:Interest) WHERE n.score <> 1.5 RETURN n.name", {{"Bio"}, {"Padel"}});
}

TEST_F(DoubleEqualityTest, filtersAZeroPropertyOnEitherZero) {
    expectRows("MATCH (n:Interest) WHERE n.score = 0.0 RETURN n.name", {{"Padel"}});
    expectRows("MATCH (n:Interest) WHERE n.score = -0.0 RETURN n.name", {{"Padel"}});
    expectRows("MATCH (n:Person) WHERE n.weight = 0.0 RETURN n.name", {{"Luc"}});
}

TEST_F(DoubleEqualityTest, matchesAnInlineDoubleProperty) {
    expectRows("MATCH (n {score: 1.5}) RETURN n.name", {{"Ghosts"}, {"Cooking"}});
    expectRows("MATCH (n:Interest {score: 3.5}) RETURN n.name", {});
    expectRows("MATCH (n:Interest {score: -0.0}) RETURN n.name", {{"Padel"}});
}

TEST_F(DoubleEqualityTest, filtersADoubleEdgeProperty) {
    expectRows("MATCH ()-[e]->() WHERE e.cost = 1.5 RETURN e.name", {{"Remy -> Adam"}});
    expectRows("MATCH ()-[e]->() WHERE e.cost <> 1.5 RETURN e.name", {{"Adam -> Remy"}});
    expectRows("MATCH ()-[e {cost: 2.5}]->() RETURN e.name", {{"Adam -> Remy"}});
}

TEST_F(DoubleEqualityTest, projectsTheComparisonOfAProperty) {
    expectRows("MATCH (n:Interest) WHERE n.name = 'Ghosts' RETURN n.score = 1.5, n.score <> 1.5, n.score = 2.5",
               {{"true", "false", "false"}});
    expectRows("MATCH (n:Interest) WHERE n.name = 'Computers' RETURN n.score = 1.5, n.score <> 1.5",
               {{"null", "null"}});
}

TEST_F(DoubleEqualityTest, joinsTwoDoubleProperties) {
    expectRows("MATCH (a:Person), (b:Interest) WHERE a.weight = b.score RETURN a.name, b.name",
               {{"Remy", "Ghosts"}, {"Remy", "Cooking"}, {"Adam", "Bio"}, {"Luc", "Padel"}});
    expectRows("MATCH (a:Person), (b:Interest) WHERE a.weight <> b.score RETURN count(*)", {{"8"}});
}

TEST_F(DoubleEqualityTest, keepsTheUnwoundDoubleItEquals) {
    expectRows("UNWIND [1.5, 0.0] AS x MATCH (n:Interest) WHERE n.score = x RETURN n.name, x",
               {{"Ghosts", "1.500000"}, {"Cooking", "1.500000"}, {"Padel", "0.000000"}});
    expectRows("UNWIND [-0.0] AS x MATCH (n:Interest) WHERE n.score = x RETURN n.name, x",
               {{"Padel", "-0.000000"}});
}

TEST_F(DoubleEqualityTest, comparesAnAggregate) {
    expectRows("MATCH (n:Interest) RETURN avg(n.score) = 1.375, sum(n.score) <> 5.5",
               {{"true", "false"}});
}

TEST_F(DoubleEqualityTest, matchesASimpleCaseOverDoubles) {
    expectRows("UNWIND [1.5, 2.5] AS d RETURN d, CASE d WHEN 1.5 THEN 'y' ELSE 'n' END",
               {{"1.500000", "y"}, {"2.500000", "n"}});
    expectRows("MATCH (n:Interest) WHERE n.score IS NOT NULL "
               "RETURN n.name, CASE n.score WHEN 1.5 THEN 'low' WHEN 2.5 THEN 'high' ELSE 'zero' END",
               {{"Ghosts", "low"}, {"Cooking", "low"}, {"Bio", "high"}, {"Padel", "zero"}});
}

TEST_F(DoubleEqualityTest, agreesWithIn) {
    expectRows("MATCH (n:Interest) WHERE n.score IN [1.5] RETURN n.name", {{"Ghosts"}, {"Cooking"}});
    expectRows("MATCH (n:Interest) WHERE n.score IN [-0.0] RETURN n.name", {{"Padel"}});
    expectRows("RETURN 0.0 IN [-0.0], 1.5 IN [2.5]", {{"true", "false"}});
}

TEST_F(DoubleEqualityTest, mergesOnADoubleProperty) {
    expectWriteRows("MERGE (n:Interest {score: 1.5}) RETURN n.name", {{"Ghosts"}, {"Cooking"}});
    expectRows("MATCH (n:Interest) RETURN count(n)", {{"10"}});

    expectWriteRows("MERGE (n:Interest {score: -0.0}) RETURN n.name", {{"Padel"}});
    expectRows("MATCH (n:Interest) RETURN count(n)", {{"10"}});

    expectWriteRows("MERGE (n:Interest {score: 3.5}) RETURN n.score", {{"3.500000"}});
    expectRows("MATCH (n:Interest) RETURN count(n)", {{"11"}});
}

TEST_F(DoubleEqualityTest, equatesZerosInsideListsMapsAndCells) {
    expectRows("RETURN [0.0] = [-0.0], {a: 0.0} = {a: -0.0}, [0.0, 'x'][0] = -0.0, [0.0, 'x'][0] = [-0.0, 'x'][0]",
               {{"true", "true", "true", "true"}});
}

TEST_F(DoubleEqualityTest, neverEquatesNaNInsideListsMapsAndCells) {
    expectRows("WITH sqrt(-1.0) AS nan "
               "RETURN [nan] = [nan], [nan] <> [nan], {a: nan} = {a: nan}, [nan, 'x'][0] = nan, [nan, 'x'][0] = [nan, 'x'][0]",
               {{"false", "true", "false", "false", "false"}});
}

TEST_F(DoubleEqualityTest, neverEquatesAStoredNaN) {
    applyWrite("MATCH (n:Interest {name: 'Animals'}) SET n.score = sqrt(-1.0)");

    expectRows("MATCH (n:Interest) WHERE n.score = n.score RETURN n.name",
               {{"Ghosts"}, {"Cooking"}, {"Bio"}, {"Padel"}});
    expectRows("MATCH (n:Interest) WHERE n.score <> n.score RETURN n.name", {{"Animals"}});
    expectRows("MATCH (n:Interest {score: sqrt(-1.0)}) RETURN n.name", {});
    expectRows("WITH sqrt(-1.0) AS x MATCH (n:Interest) WHERE n.score = x RETURN n.name", {});
    expectRows("MATCH (a:Interest) WITH a.score AS s MATCH (b:Interest) WHERE b.score = s RETURN s, b.name",
               {{"1.500000", "Ghosts"},
                {"1.500000", "Ghosts"},
                {"1.500000", "Cooking"},
                {"1.500000", "Cooking"},
                {"2.500000", "Bio"},
                {"0.000000", "Padel"}});
}

TEST_F(DoubleEqualityTest, keepsDistinctAndGroupingOverDoubles) {
    expectRows("UNWIND [1.5, 1.5, 2.5] AS x RETURN DISTINCT x", {{"1.500000"}, {"2.500000"}});
    expectRows("MATCH (n:Interest) RETURN n.score, count(n)",
               {{"1.500000", "2"}, {"2.500000", "1"}, {"0.000000", "1"}, {"null", "6"}});
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
