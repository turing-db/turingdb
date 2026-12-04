#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"

#include "iterators/ChunkConfig.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A group's list holds its values in the order they reached the collect, however the groups
// interleave and however many rows a step holds
class CollectedGroupsTest : public WriteQueryTest {
protected:
    void expectRowsAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, ChunkConfig::CHUNK_SIZE}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }

        _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);
    }
};

TEST_F(CollectedGroupsTest, keepsTheOrderOfInterleavedGroups) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 12) AS i RETURN i % 3 AS g, collect(i) AS l ORDER BY g",
                               {{"0", "[3, 6, 9, 12]"},
                                {"1", "[1, 4, 7, 10]"},
                                {"2", "[2, 5, 8, 11]"}});
}

TEST_F(CollectedGroupsTest, givesAGroupOfNullsAnEmptyList) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 9) AS i WITH i % 3 AS g, CASE WHEN i % 3 = 0 THEN null ELSE i END AS v "
                               "RETURN g, collect(v) AS l ORDER BY g",
                               {{"0", "[]"},
                                {"1", "[1, 4, 7]"},
                                {"2", "[2, 5, 8]"}});
}

TEST_F(CollectedGroupsTest, collectsEveryValueWithNoKey) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 7) AS i RETURN collect(i) AS l",
                               {{"[1, 2, 3, 4, 5, 6, 7]"}});
}

TEST_F(CollectedGroupsTest, collectsNothingWithNoKeyOverNoRow) {
    expectRowsAtEveryChunkSize("MATCH (n:Person) WHERE n.age > 100 RETURN collect(n.name) AS l",
                               {{"[]"}});
}

TEST_F(CollectedGroupsTest, keepsTheFirstOfEachDistinctValue) {
    expectRowsAtEveryChunkSize("UNWIND [1, 2, 1, 3, 2, 1, 4] AS i RETURN i % 2 AS g, collect(DISTINCT i) AS l ORDER BY g",
                               {{"0", "[2, 4]"},
                                {"1", "[1, 3]"}});
}

TEST_F(CollectedGroupsTest, collectsValuesOfEveryType) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 6) AS i WITH i % 2 AS g, i "
                               "RETURN g, collect(CASE WHEN i % 3 = 0 THEN 'x' + toString(i) ELSE i END) AS cells, "
                               "collect([i, toString(i)]) AS lists, collect({i: i}) AS maps, collect(toString(i)) AS strings "
                               "ORDER BY g",
                               {{"0", "[2, 4, x6]", "[[2, 2], [4, 4], [6, 6]]", "[{i: 2}, {i: 4}, {i: 6}]", "[2, 4, 6]"},
                                {"1", "[1, x3, 5]", "[[1, 1], [3, 3], [5, 5]]", "[{i: 1}, {i: 3}, {i: 5}]", "[1, 3, 5]"}});
}

TEST_F(CollectedGroupsTest, collectsRepeatedTextsAndTextsBuiltPerStep) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 8) AS i WITH i % 2 AS g, CASE WHEN i < 5 THEN 'low' ELSE toString(i) + 'abc' END AS t "
                               "RETURN g, collect(t) AS l ORDER BY g",
                               {{"0", "[low, low, 6abc, 8abc]"},
                                {"1", "[low, low, 5abc, 7abc]"}});
}

TEST_F(CollectedGroupsTest, collectsEveryScalarKindIntoItsList) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 6) AS i WITH i % 3 AS g, i WHERE i <> 3 "
                               "RETURN g, collect(i) AS ints, collect(toFloat(i) / 2) AS doubles, collect(i > 3) AS bools, "
                               "collect(toString(i)) AS strings, collect(datetime('2024-01-0' + toString(i) + 'T00:00:00Z')) AS times, "
                               "collect(duration(i)) AS durations, collect(point({x: i, y: 0})) AS points ORDER BY g",
                               {{"0", "[6]", "[3.000000]", "[true]", "[6]", "[2024-01-06T00:00:00Z]", "[PT0.000006S]",
                                 "[point({x: 6.0, y: 0.0, crs: 'cartesian'})]"},
                                {"1", "[1, 4]", "[0.500000, 2.000000]", "[false, true]", "[1, 4]",
                                 "[2024-01-01T00:00:00Z, 2024-01-04T00:00:00Z]", "[PT0.000001S, PT0.000004S]",
                                 "[point({x: 1.0, y: 0.0, crs: 'cartesian'}), point({x: 4.0, y: 0.0, crs: 'cartesian'})]"},
                                {"2", "[2, 5]", "[1.000000, 2.500000]", "[false, true]", "[2, 5]",
                                 "[2024-01-02T00:00:00Z, 2024-01-05T00:00:00Z]", "[PT0.000002S, PT0.000005S]",
                                 "[point({x: 2.0, y: 0.0, crs: 'cartesian'}), point({x: 5.0, y: 0.0, crs: 'cartesian'})]"}});
}

TEST_F(CollectedGroupsTest, readsAListOfCellsThroughEveryListFunction) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 6) AS i WITH i % 2 AS g, CASE WHEN i % 3 = 0 THEN 'x' + toString(i) ELSE i END AS v "
                               "WITH g, collect(v) AS l "
                               "RETURN g, l, size(l), l[1], l[1..], reverse(l), l + l, 'x3' IN l, l = [1, 'x3', 5] ORDER BY g",
                               {{"0", "[2, 4, x6]", "3", "4", "[4, x6]", "[x6, 4, 2]", "[2, 4, x6, 2, 4, x6]", "false", "false"},
                                {"1", "[1, x3, 5]", "3", "x3", "[x3, 5]", "[5, x3, 1]", "[1, x3, 5, 1, x3, 5]", "true", "true"}});
}

TEST_F(CollectedGroupsTest, groupsAndUnwindsListsOfCells) {
    expectRowsAtEveryChunkSize("UNWIND range(1, 6) AS i WITH i % 2 AS g, CASE WHEN i <= 2 THEN 'a' WHEN i <= 4 THEN 1 ELSE 2.5 END AS v "
                               "WITH g, collect(v) AS l RETURN l, count(*) AS c",
                               {{"[a, 1, 2.500000]", "2"}});
    expectRowsAtEveryChunkSize("UNWIND range(1, 6) AS i WITH i % 2 AS g, CASE WHEN i <= 2 THEN 'a' WHEN i <= 4 THEN 1 ELSE 2.5 END AS v "
                               "WITH g, collect(v) AS l UNWIND l AS x RETURN g, x ORDER BY g",
                               {{"0", "a"}, {"0", "1"}, {"0", "2.500000"}, {"1", "a"}, {"1", "1"}, {"1", "2.500000"}});
}

TEST_F(CollectedGroupsTest, storesAListOfCellsAsAProperty) {
    for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, ChunkConfig::CHUNK_SIZE}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        const std::string chunk = std::to_string(chunkSize);
        applyWrite("UNWIND range(1, 6) AS i WITH i % 2 AS g, CASE WHEN i % 3 = 0 THEN 'x' + toString(i) ELSE i END AS v "
                   "WITH g, collect(v) AS l CREATE (:Bag {chunk: " + chunk + ", g: g, items: l})");
        expectRowsInOrder("MATCH (b:Bag {chunk: " + chunk + "}) RETURN b.g, b.items ORDER BY b.g",
                          {{"0", "[2, 4, x6]"}, {"1", "[1, x3, 5]"}});
    }

    _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);
}

TEST_F(CollectedGroupsTest, collectsTheNodesAndPathsOfEachGroup) {
    expectRowsAtEveryChunkSize("MATCH p = (n:Person)-[:INTERESTED_IN]->(m) "
                               "RETURN n.name AS name, collect(m.name) AS interests, size(collect(p)) AS paths, "
                               "[x IN collect(m) | x.name] AS nodes ORDER BY name",
                               {{"Adam", "[Bio, Cooking]", "2", "[Bio, Cooking]"},
                                {"Cyrus", "[Gym, Travel]", "2", "[Gym, Travel]"},
                                {"Doruk", "[Gym]", "1", "[Gym]"},
                                {"Luc", "[Animals, Computers]", "2", "[Animals, Computers]"},
                                {"Martina", "[Cooking]", "1", "[Cooking]"},
                                {"Maxime", "[Bio, Padel]", "2", "[Bio, Padel]"},
                                {"Remy", "[Ghosts, Computers, Eighties]", "3", "[Ghosts, Computers, Eighties]"},
                                {"Suhas", "[Gym, JiuJitsu]", "2", "[Gym, JiuJitsu]"}});
}
