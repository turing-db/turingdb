#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// IN finds a node or an edge in a list by the integer of its ID. A double equal to that
// integer, earlier in the list, does not hide it, whether the list is hashed or scanned.
class InListIDBesideEqualDoubleTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 2, 7, 65536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check();
        }
    }
};

// Remy, Adam, Computers, Eighties and Bio are the nodes 0 to 4
TEST_F(InListIDBesideEqualDoubleTest, findsANodeBehindADoubleEqualToItsID) {
    const Rows firstFive = {{"Remy"}, {"Adam"}, {"Computers"}, {"Eighties"}, {"Bio"}};

    atEveryChunkSize([&] {
        expectRows("MATCH (n) WHERE n IN [0.0, 0, 1.0, 1, 2.0, 2, 3.0, 3, 4.0, 4] RETURN n.name", firstFive);
        expectRows("MATCH (n) WHERE n IN [0, 0.0, 1, 1.0, 2, 2.0, 3, 3.0, 4, 4.0] RETURN n.name", firstFive);

        expectRows("MATCH (n) WHERE n IN [0.0, 0, 1.0, 1, 2.0, 2, 3.0, 3] RETURN n.name",
                   {{"Remy"}, {"Adam"}, {"Computers"}, {"Eighties"}});
    });
}

// A double alone names no node, as when the list is scanned
TEST_F(InListIDBesideEqualDoubleTest, findsNoNodeInADoubleAlone) {
    atEveryChunkSize([this] {
        expectRows("MATCH (n) WHERE n IN [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0] RETURN n.name", {});
        expectRows("MATCH (n) WHERE n IN [0.0, 1.0, 2.0, 3.0, 4.0] RETURN n.name", {});
    });
}

TEST_F(InListIDBesideEqualDoubleTest, findsAnEdgeBehindADoubleEqualToItsID) {
    atEveryChunkSize([this] {
        expectRows("WITH [1.0, 1, 2.0, 2, 1000, 1001, 1002, 1003, 1004, 1005] AS list "
                   "MATCH (n)-[e]->(m) WHERE e IN list RETURN count(*)",
                   {{"2"}});

        expectRows("WITH [1.0, 1, 2.0, 2, 1000, 1001, 1002] AS list "
                   "MATCH (n)-[e]->(m) WHERE e IN list RETURN count(*)",
                   {{"2"}});
    });
}

// A number is found in either of the two forms the list holds it in
TEST_F(InListIDBesideEqualDoubleTest, findsANumberOfEitherKindBesideItsEqual) {
    atEveryChunkSize([this] {
        expectRows("UNWIND [1, 1.0, 2, 2.5, 7] AS x "
                   "RETURN x, x IN [1.0, 1, 2.0, 2, 3.0, 3, 4.0, 4, 5.0, 5] AS found",
                   {{"1", "true"}, {"1.000000", "true"}, {"2", "true"}, {"2.500000", "false"}, {"7", "false"}});
    });
}
