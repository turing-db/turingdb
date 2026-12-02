#include <gtest/gtest.h>

#include <string_view>

#include "CallV3Test.h"
#include "IRTestRows.h"

using namespace turing::test;

class ReduceAccumulatorChangesTypeInABranchTest : public CallV3Test {
protected:
    void expectRows(std::string_view query, const Rows& expected) {
        RowSink sink;
        runQuery(query, sink);

        Rows rows;
        sink.sortedRows(rows);

        EXPECT_EQ(rows, expected) << query;
    }

    void expectError(std::string_view query, std::string_view reason) {
        runQueryExpectingError(query, reason);
    }
};

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, addsANumberToAStringAccumulatorACaseMadeAnInteger) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 1 THEN 18 ELSE acc + 1 END)", {{"19"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, concatenatesAStringToAStringAccumulatorACaseMadeAnInteger) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2, 3] | CASE WHEN x = 2 THEN 18 ELSE acc + 'b' END)", {{"18b"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, concatenatesAStringToAnIntegerAccumulatorACaseMadeAString) {
    expectRows("RETURN reduce(acc = 1, x IN [1, 2] | CASE WHEN x = 1 THEN 'z' ELSE acc + 'b' END)", {{"zb"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, addsInTheThenBranch) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2, 1] | CASE WHEN x = 1 THEN acc + 1 ELSE 18 END)", {{"19"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, addsInASimpleCase) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | CASE x WHEN 1 THEN 18 ELSE acc + 1 END)", {{"19"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, addsInsideACoalesce) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | coalesce(CASE WHEN x = 1 THEN 18 ELSE acc + 1 END, 0))", {{"19"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, appendsToAListAccumulatorACaseMade) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 1 THEN [7] ELSE acc + 1 END)", {{"[7, 1]"}});
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 1 THEN [7] ELSE acc + [1] END)", {{"[7, 1]"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, addsANumberToAStringAccumulatorACaseMadeADouble) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 1 THEN 1.5 ELSE acc + 1 END)", {{"2.500000"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, addsInAListTheBodyIndexes) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | [18, acc + 1][x - 1])", {{"19"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, addsToTheOuterAccumulatorInANestedReduce) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | "
               "CASE WHEN x = 1 THEN 18 ELSE reduce(inner = 0, y IN [1] | acc + y) END)",
               {{"19"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, addsInTheStepOfAnAllReduce) {
    expectRows("RETURN allReduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 1 THEN 18 ELSE acc + 1 END, acc <> 20)", {{"true"}});
    expectRows("RETURN allReduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 1 THEN 18 ELSE acc + 1 END, acc <> 19)", {{"false"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, resolvesThePlusOfEachRowFromTheValueItsAccumulatorHolds) {
    expectRows("UNWIND [1, 2, 3] AS k RETURN k, reduce(acc = 'a', x IN [1, 2] | CASE WHEN x = k THEN 18 ELSE acc + 1 END)",
               {{"1", "19"}, {"2", "18"}, {"3", "a11"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, startsFromAPropertyAndTakesAnotherPropertyInABranch) {
    expectRows("MATCH (n:Person {name: 'Remy'}) "
               "RETURN reduce(acc = n.name, x IN [1, 2] | CASE WHEN x = 1 THEN n.age ELSE acc + 1 END)",
               {{"33"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, keepsTheAccumulatorsThatAlreadyWork) {
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | acc + 1)", {{"a11"}});
    expectRows("RETURN reduce(acc = 0, x IN [1, 2] | CASE WHEN x = 1 THEN 'z' ELSE acc + 1 END)", {{"z1"}});
    expectRows("RETURN reduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 1 THEN acc + 'b' ELSE acc + 'c' END)", {{"abc"}});
    expectRows("RETURN reduce(acc = 0, x IN [1, 2, 3] | CASE WHEN x = 2 THEN acc ELSE acc + x END)", {{"4"}});
    expectRows("RETURN reduce(acc = 0, x IN [1, 2] | CASE WHEN x = 1 THEN [7] ELSE acc + 1 END)", {{"[7, 1]"}});
}

TEST_F(ReduceAccumulatorChangesTypeInABranchTest, raisesWhereTheAccumulatorCannotTakeTheOperator) {
    expectError("RETURN reduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 2 THEN 18 ELSE acc - 1 END)",
                "Operands are not valid and compatible types for '-': 'String' and 'Integer'");
    expectError("RETURN reduce(acc = 'a', x IN [1, 2] | CASE WHEN x = 1 THEN true ELSE acc + 1 END)",
                "Operands are not valid and compatible types for '+': 'Bool' and 'Integer'");
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
