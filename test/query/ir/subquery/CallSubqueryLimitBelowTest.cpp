#include <gtest/gtest.h>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A cut never stops the rows a write takes ahead of it: a unit subquery writes for every row
// it is handed, as a write standing in the same place does, whatever the cut then keeps
class CallSubqueryLimitBelowTest : public WriteQueryTest {
};

// The 8 Persons against themselves are 64 pairs; the cut takes 5, and the body wrote for
// all 64
TEST_F(CallSubqueryLimitBelowTest, aCutBelowAUnitBodyLeavesTheWalkThatFeedsItWhole) {
    expectWriteRows("MATCH (a:Person), (b:Person) CALL (a) { CREATE (:Audit) } RETURN 1 LIMIT 5",
                    {{"1"}, {"1"}, {"1"}, {"1"}, {"1"}});

    expectRows("MATCH (a:Audit) RETURN count(a)", {{"64"}});
}

TEST_F(CallSubqueryLimitBelowTest, answersAsTheSameWriteWithoutASubquery) {
    expectWriteRows("MATCH (a:Person), (b:Person) CREATE (:Audit) RETURN 1 LIMIT 5",
                    {{"1"}, {"1"}, {"1"}, {"1"}, {"1"}});

    expectRows("MATCH (a:Audit) RETURN count(a)", {{"64"}});
}
