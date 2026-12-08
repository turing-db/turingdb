#include <gtest/gtest.h>

#include <stddef.h>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// Remy, Adam, Computers, Eighties and Bio are the nodes 0 to 4
class InListIDBesideEqualDoubleAndNullTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 2, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check();
        }
    }
};

TEST_F(InListIDBesideEqualDoubleAndNullTest, findsANodeBehindADoubleEqualToItsID) {
    atEveryChunkSize([this] {
        expectRows("MATCH (n) WHERE n IN [0.0, 0, 1.0, 1, 2.0, 2, 3.0, 3, 4.0, 4, null] RETURN n.name",
                   {{"Remy"}, {"Adam"}, {"Computers"}, {"Eighties"}, {"Bio"}});

        expectRows("MATCH (n) WHERE n IN [null, 0.0, 0, 1.0, 1, 2.0, 2, 3.0, 3] RETURN n.name",
                   {{"Remy"}, {"Adam"}, {"Computers"}, {"Eighties"}});
    });
}

TEST_F(InListIDBesideEqualDoubleAndNullTest, answersNullForANodeTheListDoesNotHold) {
    atEveryChunkSize([this] {
        expectRows("MATCH (n:Person) RETURN n.name, n IN [0.0, 0, 1.0, 1, 500.0, 500, 501, 502, 503, null] AS found",
                   {{"Remy", "true"}, {"Adam", "true"}, {"Maxime", "null"}, {"Luc", "null"},
                    {"Martina", "null"}, {"Suhas", "null"}, {"Cyrus", "null"}, {"Doruk", "null"}});
    });
}

TEST_F(InListIDBesideEqualDoubleAndNullTest, findsAnEdgeBehindADoubleEqualToItsID) {
    atEveryChunkSize([this] {
        expectRows("WITH [1.0, 1, 2.0, 2, 1000, 1001, 1002, 1003, 1004, null] AS list "
                   "MATCH (n)-[e]->(m) WHERE e IN list RETURN count(*)",
                   {{"2"}});
    });
}
