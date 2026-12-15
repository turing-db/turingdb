#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// A pattern can leave from a node a row computation made: an element of a list, a value of a
// map. That node is no node of the pattern a walk reaches from another end, so the pattern is
// not re-rooted: re-rooted at its far end, the walk bound the computed node anew and then read
// the scan it was computed from, which no step binds.
class RerootComputedNodeTest : public CallV3Test {
protected:
    void expectTheRowsOf(std::string_view query, std::string_view direct) {
        StringRowSink computedSink;
        StringRowSink directSink;
        runQuery(query, computedSink);
        runQuery(direct, directSink);

        EXPECT_FALSE(directSink.getRows().empty()) << direct;
        EXPECT_EQ(computedSink.getRows(), directSink.getRows()) << query;
    }
};

TEST_F(RerootComputedNodeTest, walksOutFromAnElementOfAList) {
    expectTheRowsOf("MATCH (n:Person) WITH n, [n.name, n.age] AS l, [n][0] AS who WITH l, who "
                    "MATCH (who)-->(f:Person) RETURN l[0], f.name ORDER BY l[0], f.name",
                    "MATCH (n:Person)-->(f:Person) RETURN n.name, f.name ORDER BY n.name, f.name");
}

TEST_F(RerootComputedNodeTest, walksOutFromAnElementOfAListThroughTwoHops) {
    expectTheRowsOf("MATCH (n:Person) WITH n, [n][0] AS who MATCH (who)-->(f:Person)-->(i:Interest) "
                    "RETURN n.name, f.name, i.name ORDER BY n.name, f.name, i.name",
                    "MATCH (n:Person)-->(f:Person)-->(i:Interest) RETURN n.name, f.name, i.name ORDER BY n.name, f.name, i.name");
}

TEST_F(RerootComputedNodeTest, walksOutFromAValueOfAMap) {
    expectTheRowsOf("MATCH (n:Person) WITH n, {name: n.name, who: n} AS m WITH m, m.who AS who "
                    "MATCH (who)-->(f:Person) RETURN m.name, f.name ORDER BY m.name, f.name",
                    "MATCH (n:Person)-->(f:Person) RETURN n.name, f.name ORDER BY n.name, f.name");
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
