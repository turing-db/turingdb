#include <string>
#include <string_view>

#include <gtest/gtest.h>

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class StringPredicateOverANonStringTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("MATCH (p:Person {name: 'Remy'}) SET p.vec = (1.0, 0.0)");
    }

    void expectNullForEveryPredicate(std::string_view lhs, std::string_view rhs) {
        for (const std::string_view predicate : {"STARTS WITH", "ENDS WITH", "CONTAINS"}) {
            expectRows("RETURN " + std::string(lhs) + " " + std::string(predicate) + " " + std::string(rhs), {{"null"}});
        }
    }
};

TEST_F(StringPredicateOverANonStringTest, tckStartsWithOverNonStrings) {
    expectRows("WITH [1, 3.14, true, [], {}, null] AS operands UNWIND operands AS op1 UNWIND operands AS op2 "
               "WITH op1 STARTS WITH op2 AS v RETURN v, count(*)",
               {{"null", "36"}});
}

TEST_F(StringPredicateOverANonStringTest, tckEndsWithOverNonStrings) {
    expectRows("WITH [1, 3.14, true, [], {}, null] AS operands UNWIND operands AS op1 UNWIND operands AS op2 "
               "WITH op1 ENDS WITH op2 AS v RETURN v, count(*)",
               {{"null", "36"}});
}

TEST_F(StringPredicateOverANonStringTest, tckContainsOverNonStrings) {
    expectRows("WITH [1, 3.14, true, [], {}, null] AS operands UNWIND operands AS op1 UNWIND operands AS op2 "
               "WITH op1 CONTAINS op2 AS v RETURN v, count(*)",
               {{"null", "36"}});
}

TEST_F(StringPredicateOverANonStringTest, nullOperand) {
    expectRows("RETURN null STARTS WITH 'a'", {{"null"}});
    expectRows("RETURN 'a' ENDS WITH null", {{"null"}});
    expectRows("RETURN null CONTAINS null", {{"null"}});
    expectRows("WITH null AS x RETURN x CONTAINS 'a'", {{"null"}});
    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN p.nosuch STARTS WITH 'a', 'a' CONTAINS p.nosuch", {{"null", "null"}});
}

TEST_F(StringPredicateOverANonStringTest, scalarLiteralOnEitherSide) {
    expectNullForEveryPredicate("1", "'a'");
    expectNullForEveryPredicate("'1'", "1");
    expectNullForEveryPredicate("1.5", "'1'");
    expectNullForEveryPredicate("true", "'t'");
    expectNullForEveryPredicate("'true'", "true");
    expectNullForEveryPredicate("true", "true");
    expectNullForEveryPredicate("1", "1");
}

TEST_F(StringPredicateOverANonStringTest, listAndMapOperand) {
    expectNullForEveryPredicate("[1]", "'a'");
    expectNullForEveryPredicate("['a']", "'a'");
    expectNullForEveryPredicate("'a'", "['a']");
    expectNullForEveryPredicate("{k: 'a'}", "'a'");
    expectNullForEveryPredicate("'a'", "{}");
}

TEST_F(StringPredicateOverANonStringTest, temporalSpatialAndEmbeddingOperand) {
    expectNullForEveryPredicate("datetime('2024-01-01T00:00:00Z')", "'2024'");
    expectNullForEveryPredicate("duration(1)", "'P'");
    expectNullForEveryPredicate("point({x: 1.0, y: 2.0})", "'p'");
    expectNullForEveryPredicate("(1.0, 0.0)", "'1'");
    expectNullForEveryPredicate("'1'", "(1.0, 0.0)");
}

TEST_F(StringPredicateOverANonStringTest, entityAndPathOperand) {
    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN p STARTS WITH 'a', p ENDS WITH 'y', 'Remy' CONTAINS p",
               {{"null", "null", "null"}});
    expectRows("MATCH ()-[e:KNOWS_WELL]->() WITH e LIMIT 1 RETURN e STARTS WITH 'a', e CONTAINS 'a'", {{"null", "null"}});
    expectRows("MATCH path = (:Person {name: 'Remy'})-[:KNOWS_WELL]->() WITH path LIMIT 1 RETURN path ENDS WITH 'a'",
               {{"null"}});
}

TEST_F(StringPredicateOverANonStringTest, nonStringPropertyPerRow) {
    expectRows("MATCH (p:Person) RETURN p.name, p.isFrench CONTAINS 'a'",
               {{"Remy", "null"}, {"Adam", "null"}, {"Maxime", "null"}, {"Luc", "null"},
                {"Martina", "null"}, {"Suhas", "null"}, {"Cyrus", "null"}, {"Doruk", "null"}});
    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN p.vec STARTS WITH 'a', p.vec IS NORMALIZED", {{"null", "null"}});
}

TEST_F(StringPredicateOverANonStringTest, nullPredicateFiltersEveryRow) {
    expectRows("MATCH (p:Person) WHERE p.age STARTS WITH '3' RETURN p", {});
    expectRows("MATCH (p:Person) WHERE 1 CONTAINS 'a' RETURN count(p)", {{"0"}});
    expectRows("MATCH (p:Person) WHERE NOT (p.age ENDS WITH '2') RETURN count(p)", {{"0"}});
    expectRows("MATCH (p:Person) WHERE p.age IS NORMALIZED RETURN count(p)", {{"0"}});
    expectRows("MATCH (p:Person) WHERE NOT p.isFrench IS NOT NORMALIZED RETURN count(p)", {{"0"}});
}

TEST_F(StringPredicateOverANonStringTest, nullPropagatesThroughLogic) {
    expectRows("RETURN NOT (1 STARTS WITH 'a')", {{"null"}});
    expectRows("RETURN (1 CONTAINS 'a') IS NULL, (1 ENDS WITH 'a') IS NOT NULL", {{"true", "false"}});
    expectRows("RETURN (1 STARTS WITH 'a') OR true, (1 STARTS WITH 'a') AND false", {{"true", "false"}});
}

TEST_F(StringPredicateOverANonStringTest, aggregateOperandStillBinds) {
    expectRows("MATCH (p:Person) RETURN count(p) STARTS WITH '1'", {{"null"}});
    expectRows("MATCH (p:Person) RETURN count(p) IS NORMALIZED", {{"null"}});
    expectRows("MATCH (p:Person) RETURN max(p.name) STARTS WITH 'S', count(p) CONTAINS '8'", {{"true", "null"}});
    expectRows("MATCH (p:Person) RETURN max(p.name) IS NORMALIZED", {{"true"}});
}

TEST_F(StringPredicateOverANonStringTest, stringOperandsStillAnswerABoolean) {
    expectRows("RETURN 'abc' STARTS WITH 'a', 'abc' ENDS WITH 'b', 'abc' CONTAINS 'bc'", {{"true", "false", "true"}});
    expectRows("UNWIND ['abc', 1, null, [1]] AS x RETURN x STARTS WITH 'a'", {{"true"}, {"null"}, {"null"}, {"null"}});
}

TEST_F(StringPredicateOverANonStringTest, isNormalizedOverEveryValueType) {
    expectRows("RETURN 1 IS NORMALIZED, 1.5 IS NFD NORMALIZED, true IS NFKC NORMALIZED, [1] IS NFKD NORMALIZED, "
               "{a: 'b'} IS NORMALIZED, null IS NORMALIZED",
               {{"null", "null", "null", "null", "null", "null"}});
    expectRows("RETURN datetime('2024-01-01T00:00:00Z') IS NORMALIZED, duration(1) IS NFD NORMALIZED, "
               "point({x: 1.0, y: 2.0}) IS NFKC NORMALIZED, (1.0, 0.0) IS NFKD NORMALIZED",
               {{"null", "null", "null", "null"}});
    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN p IS NORMALIZED, p.age IS NFD NORMALIZED, p.vec IS NORMALIZED",
               {{"null", "null", "null"}});
    expectRows("MATCH ()-[e:KNOWS_WELL]->() WITH e LIMIT 1 RETURN e IS NORMALIZED", {{"null"}});
    expectRows("MATCH path = (:Person {name: 'Remy'})-[:KNOWS_WELL]->() WITH path LIMIT 1 RETURN path IS NORMALIZED",
               {{"null"}});
    expectRows("UNWIND [1, 'a'] AS x RETURN x IS NORMALIZED, x IS NOT NORMALIZED", {{"null", "null"}, {"true", "false"}});
}

TEST_F(StringPredicateOverANonStringTest, isNotNormalizedOverEveryValueType) {
    expectRows("RETURN 1 IS NOT NORMALIZED, 1.5 IS NOT NFD NORMALIZED, true IS NOT NFKC NORMALIZED, [1] IS NOT NFKD NORMALIZED, "
               "{a: 'b'} IS NOT NORMALIZED, null IS NOT NORMALIZED",
               {{"null", "null", "null", "null", "null", "null"}});
    expectRows("RETURN datetime('2024-01-01T00:00:00Z') IS NOT NORMALIZED, duration(1) IS NOT NFD NORMALIZED, "
               "point({x: 1.0, y: 2.0}) IS NOT NFKC NORMALIZED, (1.0, 0.0) IS NOT NFKD NORMALIZED",
               {{"null", "null", "null", "null"}});
    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN p IS NOT NORMALIZED, p.vec IS NOT NFC NORMALIZED", {{"null", "null"}});
}

TEST_F(StringPredicateOverANonStringTest, stringFunctionsStillRejectANonString) {
    expectError("RETURN normalize(1)", "Invalid arguments for function 'normalize': argument 1 cannot be 'Integer'");
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
