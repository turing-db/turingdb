#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A body run once per row reads what the runs before it wrote: 30 rounds of relaxation over
// a 4 by 4 grid of unit costs leave every cell at its distance from the corner
class RelaxationPerRowBodyTest : public WriteQueryTest {
};

TEST_F(RelaxationPerRowBodyTest, distancesConvergeOverTheRounds) {
    for (const size_t chunkSize : {1, 7, 65'536}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(65'536);

        const std::string cell = "Cell" + std::to_string(chunkSize);
        applyWrite("UNWIND range(0, 3) AS x UNWIND range(0, 3) AS y CREATE (:" + cell + " {x: x, y: y, dist: 1000})");
        applyWrite("MATCH (a:" + cell + "), (b:" + cell + ") WHERE (a.x = b.x AND b.y = a.y + 1) OR (a.y = b.y AND b.x = a.x + 1) "
                   "CREATE (a)-[:ADJ {cost: 1}]->(b)");
        applyWrite("MATCH (c:" + cell + " {x: 0, y: 0}) SET c.dist = 0");

        _interpreter->setChunkSize(chunkSize);
        applyWrite("UNWIND range(1, 30) AS round "
                   "CALL { MATCH (a:" + cell + ")-[r:ADJ]-(b:" + cell + ") WITH b, min(a.dist + r.cost) AS nd WHERE nd < b.dist SET b.dist = nd }");

        expectRows("MATCH (c:" + cell + ") RETURN count(*) AS cells, sum(c.dist) AS total, max(c.dist) AS farthest", {{"16", "48", "6"}});
        expectRows("MATCH (c:" + cell + ") WHERE c.dist <> c.x + c.y RETURN count(*) AS wrong", {{"0"}});
    }
}
