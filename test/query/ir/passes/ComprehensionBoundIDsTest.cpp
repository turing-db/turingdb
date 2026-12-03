#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

using Rows = std::vector<StringRowSink::Row>;

// A list comprehension holds a list whose element type lowering resolves, so the IDs it
// binds to a scan may be doubles, which a node equals by no ID: n IN [1.0] keeps no node,
// while id(n) IN [1.0] keeps Adam.
class ComprehensionBoundIDsTest : public CallV3Test {
protected:
    void expectRows(const std::string& query, const Rows& expected) {
        StringRowSink sink;
        runQuery(query, sink);

        Rows rows;
        sink.sortedRows(rows);

        EXPECT_EQ(rows, expected) << query;
    }
};

TEST_F(ComprehensionBoundIDsTest, bindsNoNodeToADoubleTheComprehensionHolds) {
    expectRows("MATCH (n) WHERE n IN [1.0] RETURN n.name", {});
    expectRows("MATCH (n) WHERE n IN [x IN [1.0] | x] RETURN n.name", {});
}

TEST_F(ComprehensionBoundIDsTest, bindsTheIDOfADoubleTheComprehensionHolds) {
    expectRows("MATCH (n) WHERE id(n) IN [1.0] RETURN n.name", {{"Adam"}});
    expectRows("MATCH (n) WHERE id(n) IN [x IN [1.0] | x] RETURN n.name", {{"Adam"}});
}

TEST_F(ComprehensionBoundIDsTest, bindsTheIntegersTheComprehensionHolds) {
    expectRows("MATCH (n) WHERE id(n) IN [x IN [0, 1, 2.5, 'Remy'] | x] RETURN n.name", {{"Adam"}, {"Remy"}});
}
