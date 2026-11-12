#include <gtest/gtest.h>

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace turing::test;

class CellNaNMembershipTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("MATCH (n:Interest {name: 'Ghosts'}) SET n.score = 1.5");
        applyWrite("MATCH (n:Interest {name: 'Animals'}) SET n.score = sqrt(-1.0)");
    }
};

TEST_F(CellNaNMembershipTest, findsNoNaNInAList) {
    expectRows("WITH sqrt(-1.0) AS nan RETURN [nan, 'x'][0] IN [nan], [nan, 'x'][0] IN [1.5, nan], nan IN [nan]",
               {{"false", "false", "false"}});
}

TEST_F(CellNaNMembershipTest, findsAZeroOfEitherSign) {
    expectRows("RETURN [0.0, 'x'][0] IN [-0.0], [-0.0, 'x'][0] IN [0.0], [1.5, 'x'][0] IN [2.5]",
               {{"true", "true", "false"}});
}

TEST_F(CellNaNMembershipTest, indexesNoNaN) {
    expectRows("WITH sqrt(-1.0) AS nan RETURN coll.indexOf([nan, 'y'], [nan, 'x'][0]), coll.indexOf([nan], nan)",
               {{"-1", "-1"}});
}

TEST_F(CellNaNMembershipTest, keepsOnlyTheScoresAListHolds) {
    expectRows("MATCH (n:Interest) WITH n, [n.score, 'x'][0] AS c WHERE c IN [c, 'y'] RETURN n.name",
               {{"Ghosts"}});
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
