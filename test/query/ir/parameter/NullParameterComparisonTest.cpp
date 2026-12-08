#include <gtest/gtest.h>

#include <vector>

#include "ParameterMap.h"
#include "ParameterValue.h"

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

class NullParameterComparisonTest : public CallV3Test {
};

TEST_F(NullParameterComparisonTest, aComparisonWithANullParameterMatchesNoRow) {
    ParameterMap parameters;
    parameters.set("name", ParameterValue());

    StringRowSink sink;
    runQuery("MATCH (n:Person) WHERE n.name = $name RETURN n.name", parameters, sink);

    EXPECT_TRUE(sink.getRows().empty());
}

TEST_F(NullParameterComparisonTest, aComparisonWithANullParameterIsNull) {
    ParameterMap parameters;
    parameters.set("n", ParameterValue());

    StringRowSink sink;
    runQuery("RETURN $n = 1, $n <> 'a', 1 < $n", parameters, sink);

    const std::vector<StringRowSink::Row> expected {{"null", "null", "null"}};
    EXPECT_EQ(sink.getRows(), expected);
}

TEST_F(NullParameterComparisonTest, anOrderingWithANullParameterFiltersEveryRow) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink sink;
    runQuery("MATCH (n) WHERE n.age > $p RETURN n.name", parameters, sink);

    EXPECT_TRUE(sink.getRows().empty());
}

TEST_F(NullParameterComparisonTest, anEqualityWithANullParameterFiltersEveryRow) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink sink;
    runQuery("MATCH (n) WHERE n.age = $p RETURN n.name", parameters, sink);

    EXPECT_TRUE(sink.getRows().empty());
}

TEST_F(NullParameterComparisonTest, theNegationOfANullComparisonFiltersEveryRow) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink sink;
    runQuery("MATCH (n) WHERE NOT (n.age > $p) RETURN n.name", parameters, sink);

    EXPECT_TRUE(sink.getRows().empty());
}

TEST_F(NullParameterComparisonTest, aNullComparisonOrATrueConditionKeepsTheRow) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink sink;
    runQuery("MATCH (n) WHERE n.age > $p OR n.name = 'Remy' RETURN n.name", parameters, sink);

    const std::vector<StringRowSink::Row> expected {{"Remy"}};
    EXPECT_EQ(sink.getRows(), expected);
}

TEST_F(NullParameterComparisonTest, aNullParameterIsNullInAFilter) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink isNull;
    runQuery("MATCH (n) WHERE $p IS NULL RETURN count(n)", parameters, isNull);

    const std::vector<StringRowSink::Row> everyNode {{"18"}};
    EXPECT_EQ(isNull.getRows(), everyNode);

    StringRowSink isNotNull;
    runQuery("MATCH (n) WHERE $p IS NOT NULL RETURN count(n)", parameters, isNotNull);

    const std::vector<StringRowSink::Row> noNode {{"0"}};
    EXPECT_EQ(isNotNull.getRows(), noNode);
}

TEST_F(NullParameterComparisonTest, aNullParameterIsNull) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink sink;
    runQuery("RETURN $p IS NULL, $p IS NOT NULL", parameters, sink);

    const std::vector<StringRowSink::Row> expected {{"true", "false"}};
    EXPECT_EQ(sink.getRows(), expected);
}

TEST_F(NullParameterComparisonTest, aNonNullParameterFiltersByItsValue) {
    ParameterMap parameters;
    parameters.insert("p").setInt64(30);

    StringRowSink greater;
    runQuery("MATCH (n) WHERE n.age > $p RETURN n.name ORDER BY n.name", parameters, greater);

    const std::vector<StringRowSink::Row> olderThanThirty {{"Adam"}, {"Remy"}};
    EXPECT_EQ(greater.getRows(), olderThanThirty);

    StringRowSink isNull;
    runQuery("MATCH (n) WHERE $p IS NULL RETURN count(n)", parameters, isNull);

    const std::vector<StringRowSink::Row> noNode {{"0"}};
    EXPECT_EQ(isNull.getRows(), noNode);
}

TEST_F(NullParameterComparisonTest, anInequalityWithANullParameterFiltersEveryRow) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink sink;
    runQuery("MATCH (n) WHERE n.age <> $p RETURN n.name", parameters, sink);

    EXPECT_TRUE(sink.getRows().empty());
}

TEST_F(NullParameterComparisonTest, aNullComparisonAndATrueConditionFiltersEveryRow) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink sink;
    runQuery("MATCH (n) WHERE n.age > $p AND n.name = 'Remy' RETURN n.name", parameters, sink);

    EXPECT_TRUE(sink.getRows().empty());
}

TEST_F(NullParameterComparisonTest, aNullParameterFiltersEveryHopTarget) {
    ParameterMap parameters;
    parameters.set("p", ParameterValue());

    StringRowSink sink;
    runQuery("MATCH (n)-->(m) WHERE m.age > $p RETURN count(m)", parameters, sink);

    const std::vector<StringRowSink::Row> noTarget {{"0"}};
    EXPECT_EQ(sink.getRows(), noTarget);
}
