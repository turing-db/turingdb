#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class ConditionalRowOrderAcrossChunksTest : public WriteQueryTest {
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

TEST_F(ConditionalRowOrderAcrossChunksTest, skipsAndLimitsInInputOrder) {
    atEveryChunkSize([this] {
        expectRowsInOrder("UNWIND range(1, 70000) AS i "
                          "CALL (i) { WHEN i % 2 = 0 THEN { RETURN 'even' AS s } ELSE { RETURN 'odd' AS s } } "
                          "RETURN i, s SKIP 32768 LIMIT 3",
                          {{"32769", "odd"}, {"32770", "even"}, {"32771", "odd"}});

        expectRowsInOrder("UNWIND range(1, 70000) AS i RETURN i "
                          "NEXT WHEN i % 2 = 0 THEN { RETURN i AS j } ELSE { RETURN i AS j } "
                          "NEXT RETURN j SKIP 65535 LIMIT 3",
                          {{"65536"}, {"65537"}, {"65538"}});
    });
}

TEST_F(ConditionalRowOrderAcrossChunksTest, collectsEachGroupInInputOrder) {
    atEveryChunkSize([this] {
        expectRowsInOrder("UNWIND range(1, 70000) AS i RETURN i "
                          "NEXT WHEN i % 2 = 1 THEN { RETURN i AS j } ELSE { RETURN i AS j } "
                          "NEXT RETURN j / 2 AS pair, collect(j) AS members "
                          "NEXT WITH pair, members WHERE pair IN [32767, 32768, 32769] RETURN pair, members ORDER BY pair",
                          {{"32767", "[65534, 65535]"}, {"32768", "[65536, 65537]"}, {"32769", "[65538, 65539]"}});
    });
}

TEST_F(ConditionalRowOrderAcrossChunksTest, drainsAWhenThatDropsAndMultipliesRowsInInputOrder) {
    const std::string drained = "UNWIND range(1, 70000) AS i "
                                "CALL (i) { "
                                "WHEN i % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN i * 10 + u AS j } "
                                "WHEN i % 3 = 1 THEN { RETURN i AS j } "
                                "} ";

    atEveryChunkSize([&] {
        expectRows(drained + "WITH collect(j) AS xs RETURN xs[0], xs[1], xs[2], xs[3], xs[65535], xs[65536], xs[65537], size(xs)",
                   {{"1", "31", "32", "4", "65536", "655381", "655382", "70000"}});

        expectRowsInOrder(drained + "RETURN j SKIP 65534 LIMIT 4",
                          {{"655352"}, {"65536"}, {"655381"}, {"655382"}});
    });
}
