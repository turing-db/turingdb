#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "ExpectedASTTest.h"
#include "ParseOutcome.h"

using namespace db;
using namespace turing::test;

class PropertyMapParameterParseTest : public ExpectedASTTest {
protected:
    static void expectParses(std::string_view query) {
        std::string report;
        renderParseError(query, report);

        EXPECT_EQ(report, "") << query;
    }
};

TEST_F(PropertyMapParameterParseTest, readsAParameterAsTheMapOfANode) {
    expectParses("CREATE (n:P $props)");
    expectParses("CREATE (:P $props)");
    expectParses("CREATE (n $props)");
    expectParses("CREATE ($props)");
    expectParses("CREATE (a:P $props)-[:T]->(b:P $other)");
}

TEST_F(PropertyMapParameterParseTest, readsAParameterAsTheMapOfARelationship) {
    expectParses("CREATE (:P)-[r:T $props]->(:P)");
    expectParses("CREATE (:P)-[:T $props]->(:P)");
    expectParses("CREATE (:P)-[r $props]->(:P)");
    expectParses("CREATE (:P)-[$props]->(:P)");
}

TEST_F(PropertyMapParameterParseTest, readsAParameterMapInEveryPatternThatTheAnalyzerRefuses) {
    expectParses("MATCH (n:P $props) RETURN n");
    expectParses("MATCH ($props) RETURN 1");
    expectParses("MATCH (n)-[r:T $props]->(m) RETURN r");
    expectParses("OPTIONAL MATCH (n:P $props) RETURN n");
    expectParses("MERGE (n:P $props)");
    expectParses("MATCH (n) WHERE EXISTS { (n)-->(m $props) } RETURN n");
    expectParses("MATCH (n) WHERE (n)-->(:P $props) RETURN n");
    expectParses("MATCH (n) WHERE (n:P $props)-->() RETURN n");
    expectParses("MATCH (n) WHERE (n $props)-->() RETURN n");
    expectParses("MATCH (n)-[r:T* $props]->(m) RETURN m");
    expectParses("MATCH (n) RETURN [(n)-->(m $props) | m]");
    expectParses("CREATE INDEX i FOR (n $props) ON n.x");
}

TEST_F(PropertyMapParameterParseTest, keepsAParenthesizedParameterAsAnExpression) {
    expectParse("RETURN ($p)", {query({}, returning({parenthesized(parameter("p"))}))});

    expectParse("MATCH (n) WHERE ($p) RETURN n",
                {query({match({._pattern = pattern({path({node({._symbol = "n"})})}, where(parenthesized(parameter("p"))))})},
                       returning({symbol("n")}))});
}
