#include <gtest/gtest.h>

#include <stddef.h>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// SimpleGraph holds 8 people, of whom Remy and Adam alone have an age, 32 for both
class SubqueryAnswerBehindCutConstantTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check();
        }
    }
};

TEST_F(SubqueryAnswerBehindCutConstantTest, countsForEveryRowMatchedBehindTheCut) {
    atEveryChunkSize([this] {
        expectRows("WITH 1 AS a LIMIT 1 MATCH (n:Person) RETURN n.name, COUNT { MATCH (m:Person) } AS c",
                   {{"Remy", "8"}, {"Adam", "8"}, {"Maxime", "8"}, {"Luc", "8"}, {"Martina", "8"}, {"Suhas", "8"}, {"Cyrus", "8"}, {"Doruk", "8"}});

        expectRows("WITH 1 AS a LIMIT 1 MATCH (n:Person) WITH n, COUNT { MATCH (m:Person) } + 1 AS c LIMIT 3 RETURN c + 1 AS d",
                   {{"10"}, {"10"}, {"10"}});
    });
}

TEST_F(SubqueryAnswerBehindCutConstantTest, looksEveryRowUpInTheListCollectedBehindTheCut) {
    const Rows found = {{"Remy", "true"}, {"Adam", "true"}, {"Maxime", "null"}, {"Luc", "null"},
                        {"Martina", "null"}, {"Suhas", "null"}, {"Cyrus", "null"}, {"Doruk", "null"}};

    atEveryChunkSize([&] {
        expectRows("WITH 1 AS a LIMIT 1 MATCH (n:Person) "
                   "RETURN n.name, n.age IN (COLLECT { MATCH (m:Person) RETURN m.age }) AS r",
                   found);

        expectRows("WITH 1 AS a LIMIT 1 MATCH (n:Person) "
                   "RETURN n.name, n.age IN (COLLECT { MATCH (m:Person) RETURN m.age } + [77]) AS r",
                   found);
    });
}

TEST_F(SubqueryAnswerBehindCutConstantTest, yieldsNoRowBehindASkipOfTheOnlyRow) {
    atEveryChunkSize([this] {
        expectRows("WITH 1 AS a SKIP 1 WITH a + 1 AS b, COUNT { MATCH (m) } + 1 AS c LIMIT 5 RETURN b, c + 1 AS d", {});
    });
}
