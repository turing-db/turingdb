#include <gtest/gtest.h>

#include <string_view>
#include <vector>

#include "ParameterMap.h"
#include "ParameterValue.h"

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

class CreatePropertyMapParameterTest : public CallV3Test {
protected:
    static constexpr std::string_view MATCH_REJECTION =
        "Parameter maps cannot be used in `MATCH` patterns (use a literal map instead, e.g. `{id: $props.id}`)";
    static constexpr std::string_view MERGE_REJECTION =
        "Parameter maps cannot be used in `MERGE` patterns (use a literal map instead, e.g. `{id: $props.id}`)";

    static void bindAOneBX(ParameterMap& parameters) {
        ParameterValue::Map& props = parameters.insert("props").setMap();
        props["a"].setInt64(1);
        props["b"].setString("x");
    }
};

TEST_F(CreatePropertyMapParameterTest, aNamedNodeTakesTheEntriesOfTheMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    StringRowSink sink;
    runWrite("CREATE (n:P $props) RETURN n.a, n.b", parameters, sink);

    const std::vector<StringRowSink::Row> expected {{"1", "x"}};
    EXPECT_EQ(sink.getRows(), expected);

    StringRowSink stored;
    runQuery("MATCH (n:P) RETURN n.a, n.b", stored);
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, aNamedEdgeTakesTheEntriesOfTheMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    StringRowSink sink;
    runWrite("CREATE (:P)-[r:T $props]->(:P) RETURN r.a, r.b", parameters, sink);

    const std::vector<StringRowSink::Row> expected {{"1", "x"}};
    EXPECT_EQ(sink.getRows(), expected);

    StringRowSink stored;
    runQuery("MATCH (:P)-[r:T]->(:P) RETURN r.a, r.b", stored);
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, anUnnamedNodeTakesTheEntriesOfTheMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runWrite("CREATE (:P $props)", parameters);

    StringRowSink stored;
    runQuery("MATCH (n:P) RETURN n.a, n.b", stored);

    const std::vector<StringRowSink::Row> expected {{"1", "x"}};
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, anUnnamedEdgeTakesTheEntriesOfTheMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runWrite("CREATE (:P)-[:T $props]->(:P)", parameters);

    StringRowSink stored;
    runQuery("MATCH (:P)-[r:T]->(:P) RETURN r.a, r.b", stored);

    const std::vector<StringRowSink::Row> expected {{"1", "x"}};
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, everyEntityOfOnePatternTakesItsOwnMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);
    ParameterValue::Map& edge = parameters.insert("edge").setMap();
    edge["w"].setInt64(5);

    runWrite("CREATE (:P $props)-[:T $edge]->(:Q {c: 3})", parameters);

    StringRowSink stored;
    runQuery("MATCH (a:P)-[r:T]->(b:Q) RETURN a.a, a.b, r.w, b.c", stored);

    const std::vector<StringRowSink::Row> expected {{"1", "x", "5", "3"}};
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, everyKindOfValueIsWritten) {
    ParameterMap parameters;
    ParameterValue::Map& props = parameters.insert("props").setMap();
    props["d"].setDouble(2.5);
    props["f"].setBool(true);

    ParameterValue::List& list = props["l"].setList();
    list.emplace_back().setInt64(1);
    list.emplace_back().setString("a");

    props["m"].setMap()["k"].setInt64(1);

    runWrite("CREATE (:P $props)-[:T $props]->(:P)", parameters);

    StringRowSink nodes;
    runQuery("MATCH (n:P)-->() RETURN n.d, n.f, n.l, n.m", nodes);

    const std::vector<StringRowSink::Row> expected {{"2.5", "true", "1, a", "{k: 1}"}};
    EXPECT_EQ(nodes.getRows(), expected);

    StringRowSink edges;
    runQuery("MATCH ()-[r:T]->() RETURN r.d, r.f, r.l, r.m", edges);
    EXPECT_EQ(edges.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, eachMatchedRowCreatesItsOwnEdge) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runWrite("MATCH (a:Person) CREATE (a)-[:T $props]->(:P $props)", parameters);

    StringRowSink stored;
    runQuery("MATCH (:Person)-[r:T]->(m:P) RETURN count(r), sum(r.a), count(m), sum(m.a)", stored);

    const std::vector<StringRowSink::Row> expected {{"8", "8", "8", "8"}};
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, anEmptyMapCreatesTheEntityWithNoProperty) {
    ParameterMap parameters;
    parameters.insert("props").setMap();

    runWrite("CREATE (:P $props)-[:T $props]->(:P)", parameters);

    StringRowSink stored;
    runQuery("MATCH (n:P)-[r:T]->() RETURN count(n), n.name IS NULL, r.name IS NULL", stored);

    const std::vector<StringRowSink::Row> expected {{"1", "true", "true"}};
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, aNodeWithNoLabelIsRefused) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runWriteExpectingError("CREATE ($props)", parameters, "Node pattern must have at least one label");
    runWriteExpectingError("CREATE (n $props)", parameters, "Node pattern must have at least one label");
}

TEST_F(CreatePropertyMapParameterTest, aBoundNodeTakesNoMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runWriteExpectingError("MATCH (n:Person) CREATE (n $props)", parameters, "Variable already defined");
    runWriteExpectingError("MATCH (n:Person) CREATE (n {a: 1})", parameters, "Variable already defined");
    runWriteExpectingError("MATCH (n:Person) MERGE (n $props)-[:T]->(:P)", parameters, MERGE_REJECTION);
    runWriteExpectingError("MATCH (n:Person) MERGE (n {a: 1})-[:T]->(:P)", parameters, "Variable already defined");
}

TEST_F(CreatePropertyMapParameterTest, anEdgeWithNoTypeIsRefused) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runWriteExpectingError("CREATE (:P)-[$props]->(:P)", parameters, "Edge pattern must have at least one edge type");
}

TEST_F(CreatePropertyMapParameterTest, eachRowCreatesItsOwnNode) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runWrite("UNWIND range(1, 3) AS i CREATE (n:P $props)", parameters);

    StringRowSink stored;
    runQuery("MATCH (n:P) RETURN count(n), sum(n.a)", stored);

    const std::vector<StringRowSink::Row> expected {{"3", "3"}};
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, aLaterClauseReadsTheWrittenEntries) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    StringRowSink sink;
    runWrite("CREATE (a:P $props) CREATE (b:Q {c: a.a + 1}) RETURN b.c", parameters, sink);

    const std::vector<StringRowSink::Row> expected {{"2"}};
    EXPECT_EQ(sink.getRows(), expected);

    StringRowSink set;
    runWrite("CREATE (n:R $props) SET n.c = n.a + 10 RETURN n.c", parameters, set);

    const std::vector<StringRowSink::Row> expectedSet {{"11"}};
    EXPECT_EQ(set.getRows(), expectedSet);
}

TEST_F(CreatePropertyMapParameterTest, aNullEntryWritesNoProperty) {
    ParameterMap parameters;
    ParameterValue::Map& props = parameters.insert("props").setMap();
    props["a"].setInt64(1);
    props["b"].setNull();

    runWrite("CREATE (n:P $props)", parameters);

    StringRowSink stored;
    runQuery("MATCH (n:P) RETURN n.a, n.b IS NULL", stored);

    const std::vector<StringRowSink::Row> expected {{"1", "true"}};
    EXPECT_EQ(stored.getRows(), expected);
}

TEST_F(CreatePropertyMapParameterTest, aNullMapCreatesTheEntityWithNoProperty) {
    ParameterMap parameters;
    parameters.insert("props").setNull();

    StringRowSink sink;
    runWrite("CREATE (n:P $props) RETURN n.name IS NULL", parameters, sink);

    const std::vector<StringRowSink::Row> expected {{"true"}};
    EXPECT_EQ(sink.getRows(), expected);

    StringRowSink stored;
    runQuery("MATCH (n:P) RETURN count(n)", stored);

    const std::vector<StringRowSink::Row> expectedCount {{"1"}};
    EXPECT_EQ(stored.getRows(), expectedCount);

    runWrite("CREATE (:Q)-[r:T $props]->(:Q)", parameters);

    StringRowSink edges;
    runQuery("MATCH (:Q)-[r:T]->(:Q) RETURN count(r), r.name IS NULL", edges);

    const std::vector<StringRowSink::Row> expectedEdges {{"1", "true"}};
    EXPECT_EQ(edges.getRows(), expectedEdges);
}

TEST_F(CreatePropertyMapParameterTest, anEntryOfAnotherTypeThanItsPropertyIsRefused) {
    ParameterMap parameters;
    parameters.insert("props").setMap()["name"].setInt64(3);

    runWriteExpectingError("CREATE (n:P $props)", parameters, "are incompatible");
    runWriteExpectingError("CREATE (:P)-[r:T $props]->(:P)", parameters, "are incompatible");
}

TEST_F(CreatePropertyMapParameterTest, aParameterThatIsNotAMapIsRefused) {
    ParameterMap integer;
    integer.insert("props").setInt64(3);

    runWriteExpectingError("CREATE (n:P $props)", integer, "takes a map");
    runWriteExpectingError("CREATE (:P)-[r:T $props]->(:P)", integer, "takes a map");

    ParameterMap list;
    list.insert("props").setList().emplace_back().setInt64(1);

    runWriteExpectingError("CREATE (n:P $props)", list, "takes a map");
    runWriteExpectingError("CREATE (:P)-[r:T $props]->(:P)", list, "takes a map");
}

TEST_F(CreatePropertyMapParameterTest, aReadPatternRefusesAParameterMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runQueryExpectingError("MATCH (n:P $props) RETURN n", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH ($props) RETURN 1", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n)-[r $props]->(m) RETURN r", parameters, MATCH_REJECTION);
    runQueryExpectingError("OPTIONAL MATCH (n:P $props) RETURN n", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n) WHERE EXISTS { (n)-->(m $props) } RETURN n", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n) WHERE (n)-->(:Person $props) RETURN n", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n) RETURN [(n)-->(m $props) | m.name]", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n) WHERE (n:Person $props)-->() RETURN n", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n) WHERE (n $props)-->() RETURN n", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n) WHERE ($props)-->() RETURN n", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n) RETURN COUNT { (n)-->(m $props) }", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n) RETURN COLLECT { MATCH (n)-->(m $props) RETURN m }", parameters, MATCH_REJECTION);
    runQueryExpectingError("MATCH (n)-[r:T* $props]->(m) RETURN m", parameters, MATCH_REJECTION);
}

TEST_F(CreatePropertyMapParameterTest, aMergePatternRefusesAParameterMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runWriteExpectingError("MERGE (n:P $props)", parameters, MERGE_REJECTION);
    runWriteExpectingError("MERGE (a:P)-[r:T $props]->(b:P)", parameters, MERGE_REJECTION);
    runWriteExpectingError("MERGE (n $props)", parameters, MERGE_REJECTION);
    runWriteExpectingError("MERGE ($props)", parameters, MERGE_REJECTION);
}

TEST_F(CreatePropertyMapParameterTest, anIndexPatternRefusesAParameterMap) {
    ParameterMap parameters;
    bindAOneBX(parameters);

    runQueryExpectingError("CREATE INDEX myindex FOR (n $props) ON n.age",
                           parameters,
                           "Constrained node indexes are not yet supported.");
    runQueryExpectingError("CREATE INDEX myindex FOR [e $props] ON e.name",
                           parameters,
                           "Constrained edge indexes are not yet supported.");
}

TEST_F(CreatePropertyMapParameterTest, aParameterInsideAMapLiteralStillMatches) {
    ParameterMap parameters;
    parameters.insert("props").setMap()["name"].setString("Remy");

    StringRowSink sink;
    runQuery("MATCH (n:Person {name: $props.name}) RETURN n.age", parameters, sink);

    const std::vector<StringRowSink::Row> expected {{"32"}};
    EXPECT_EQ(sink.getRows(), expected);
}
