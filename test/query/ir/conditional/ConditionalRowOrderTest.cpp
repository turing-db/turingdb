#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A WHEN hands its rows on in the order it took them in, whichever branch each one took and
// wherever the steps of the rows before it end
class ConditionalRowOrderTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 2, 7, 65536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check();
        }
    }

    static void parityRows(size_t first, size_t last, bool ascending, Rows& rows) {
        for (size_t offset = 0; offset <= last - first; offset++) {
            const size_t value = ascending ? first + offset : last - offset;
            rows.push_back({std::to_string(value), value % 2 == 0 ? "even" : "odd"});
        }
    }
};

TEST_F(ConditionalRowOrderTest, keepsTheOrderOfTheRowsOfACall) {
    Rows ascending;
    parityRows(1, 10, true, ascending);

    Rows descending;
    parityRows(1, 10, false, descending);

    atEveryChunkSize([&] {
        expectRowsInOrder("UNWIND range(1, 10) AS i "
                          "CALL (i) { WHEN i % 2 = 0 THEN { RETURN 'even' AS s } ELSE { RETURN 'odd' AS s } } "
                          "RETURN i, s",
                          ascending);

        expectRowsInOrder("UNWIND range(1, 10) AS i WITH i ORDER BY i DESC "
                          "CALL (i) { WHEN i % 2 = 0 THEN { RETURN 'even' AS s } ELSE { RETURN 'odd' AS s } } "
                          "RETURN i, s",
                          descending);
    });
}

TEST_F(ConditionalRowOrderTest, keepsTheOrderOfTheRowsOfANextSegment) {
    Rows ascending;
    parityRows(1, 10, true, ascending);

    atEveryChunkSize([&] {
        expectRowsInOrder("UNWIND range(1, 10) AS i RETURN i "
                          "NEXT "
                          "WHEN i % 2 = 0 THEN { RETURN i AS j, 'even' AS s } ELSE { RETURN i AS j, 'odd' AS s }",
                          ascending);
    });
}

// A row a branch makes several rows of keeps them together, in the order the branch made them
TEST_F(ConditionalRowOrderTest, keepsTheRowsABranchMakesOfOneRowTogether) {
    atEveryChunkSize([this] {
        expectRowsInOrder("UNWIND range(1, 7) AS i RETURN i "
                          "NEXT "
                          "WHEN i % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN i * 10 + u AS j } "
                          "WHEN i % 3 = 1 THEN { RETURN i AS j }",
                          {{"1"}, {"31"}, {"32"}, {"4"}, {"61"}, {"62"}, {"7"}});

        expectRowsInOrder("UNWIND range(1, 7) AS i "
                          "CALL (i) { "
                          "WHEN i % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN i * 10 + u AS j } "
                          "WHEN i % 3 = 1 THEN { RETURN i AS j } "
                          "ELSE { MATCH (p:Person) WHERE p.name IN ['Remy', 'Adam'] RETURN -i AS j } "
                          "} "
                          "RETURN j",
                          {{"1"}, {"-2"}, {"-2"}, {"31"}, {"32"}, {"4"}, {"-5"}, {"-5"}, {"61"}, {"62"}, {"7"}});
    });
}

// What reads the rows by position answers the same whatever the chunk
TEST_F(ConditionalRowOrderTest, cutsAndCollectsTheRowsInInputOrder) {
    atEveryChunkSize([this] {
        expectRowsInOrder("UNWIND range(1, 40) AS i "
                          "CALL (i) { WHEN i % 2 = 0 THEN { RETURN 'even' AS s } ELSE { RETURN 'odd' AS s } } "
                          "RETURN i, s LIMIT 3",
                          {{"1", "odd"}, {"2", "even"}, {"3", "odd"}});

        expectRows("UNWIND range(1, 40) AS i RETURN i "
                   "NEXT "
                   "WHEN i % 2 = 0 THEN { RETURN i AS j } ELSE { RETURN i AS j } "
                   "NEXT "
                   "RETURN collect(j)[..4] AS head, collect(j)[36..] AS tail, count(*) AS n",
                   {{"[1, 2, 3, 4]", "[37, 38, 39, 40]", "40"}});
    });
}

// 70,000 rows cross the 65,536 rows of a chunk
TEST_F(ConditionalRowOrderTest, keepsTheOrderAcrossAChunkBoundary) {
    expectRows("UNWIND range(1, 70000) AS i "
               "CALL (i) { WHEN i % 2 = 0 THEN { RETURN 'even' AS s } ELSE { RETURN 'odd' AS s } } "
               "WITH collect(i) AS xs "
               "RETURN xs[0], xs[32767], xs[32768], xs[65535], xs[65536], xs[69999]",
               {{"1", "32768", "32769", "65536", "65537", "70000"}});

    expectRows("UNWIND range(1, 70000) AS i RETURN i "
               "NEXT "
               "WHEN i % 2 = 0 THEN { RETURN i AS j } ELSE { RETURN i AS j } "
               "NEXT "
               "RETURN collect(j)[..4] AS head, collect(j)[32766..32771] AS middle, count(*) AS n",
               {{"[1, 2, 3, 4]", "[32767, 32768, 32769, 32770, 32771]", "70000"}});
}
