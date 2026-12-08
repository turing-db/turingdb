#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class GroupKeyStoredEqualValuesTest : public WriteQueryTest {
protected:
    void initialize() override {
        WriteQueryTest::initialize();

        applyWrite("CREATE (:Shape {kind: 'a', coords: [1, 2]}), (:Shape {kind: 'b', coords: [1.0, 2.0]}), "
                   "(:Shape {kind: 'c', coords: [1, 2]}), (:Shape {kind: 'd', meta: {w: 3}}), (:Shape {kind: 'e', meta: {w: 3.0}})");
    }

    void expectRowsAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRows(query, expected);
        }
    }
};

TEST_F(GroupKeyStoredEqualValuesTest, keepsAStoredListOfIntegersAndOneOfDoublesApart) {
    expectRowsAtEveryChunkSize("MATCH (n:Shape) WHERE n.coords IS NOT NULL "
                               "WITH n.kind AS kind, n.coords AS coords, count(*) AS c "
                               "RETURN kind, toString(coords[0]) AS first, coords[0] / 2 AS half",
                               {{"a", "1", "0"}, {"b", "1.0", "0.500000"}, {"c", "1", "0"}});
}

TEST_F(GroupKeyStoredEqualValuesTest, keepsAStoredMapOfAnIntegerAndOneOfADoubleApart) {
    expectRowsAtEveryChunkSize("MATCH (n:Shape) WHERE n.meta IS NOT NULL "
                               "WITH n.kind AS kind, n.meta AS meta, count(*) AS c "
                               "RETURN kind, toString(meta.w) AS w, meta.w / 2 AS half",
                               {{"d", "3", "1"}, {"e", "3.0", "1.500000"}});
}

TEST_F(GroupKeyStoredEqualValuesTest, keepsTheValuesApartThroughACollect) {
    expectRowsAtEveryChunkSize("MATCH (n:Shape) WHERE n.coords IS NOT NULL "
                               "WITH n.coords AS coords, n.kind AS kind, collect(n.kind) AS kinds "
                               "RETURN kind, toString(coords[1]) AS second",
                               {{"a", "2"}, {"b", "2.0"}, {"c", "2"}});
}
