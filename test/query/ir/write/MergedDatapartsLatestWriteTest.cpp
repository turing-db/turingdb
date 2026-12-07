#include <gtest/gtest.h>

#include <stddef.h>

#include <initializer_list>
#include <memory>
#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "Graph.h"
#include "Path.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "comparators/GraphComparator.h"
#include "dump/GraphDumper.h"
#include "dump/GraphLoader.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitHash.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// MERGE_DATAPARTS keeps, for each property of each node and edge, the last value written
// across the dataparts it merges: a later SET replaces an earlier one, and a later null or
// REMOVE leaves the entity without the property
class MergedDatapartsLatestWriteTest : public WriteQueryTest {
protected:
    void mergeDataparts() {
        NullSink sink;
        QueryStatus status;
        _interpreter->execute(status, "MERGE_DATAPARTS", _graphName, CommitHash::head(), ChangeID::head(), &sink);
        ASSERT_TRUE(status.isOk()) << "error: " << status.getError();
    }

    // Each write is its own change, so its own dataparts
    void applyWrites(std::initializer_list<std::string_view> queries) {
        for (const std::string_view query : queries) {
            applyWrite(query);
        }
    }

    // The rows of @param query are the same before the merge, after it, and after a second
    // merge with nothing new to merge
    void expectUnchangedByTheMerge(std::string_view query, const Rows& expected) {
        expectRows(query, expected);

        mergeDataparts();
        expectRows(query, expected);

        mergeDataparts();
        expectRows(query, expected);
    }
};

TEST_F(MergedDatapartsLatestWriteTest, keepsTheLastValueOfANodeProperty) {
    applyWrites({"UNWIND range(1, 40) AS i CREATE (:P {id: i, x: 'old', n: 0, l: ['old', i]})",
                 "MATCH (p:P) WHERE p.id % 2 = 0 SET p.x = 'new', p.n = 1, p.l = ['new', p.id]",
                 "MATCH (p:P) WHERE p.id % 5 = 0 SET p.x = null"});

    expectUnchangedByTheMerge("MATCH (p:P) RETURN p.x AS x, p.n AS n, p.l[0] AS l0, count(*) AS c",
                              {{"new", "1", "new", "16"}, {"old", "0", "old", "16"}, {"null", "0", "old", "4"}, {"null", "1", "new", "4"}});
}

TEST_F(MergedDatapartsLatestWriteTest, keepsTheLastValueOfAnEdgeProperty) {
    applyWrites({"UNWIND range(1, 20) AS i CREATE (:S {id: i})-[:R {id: i, w: 'old', n: 0}]->(:T {id: i})",
                 "MATCH (:S)-[r:R]->(:T) WHERE r.id % 2 = 0 SET r.w = 'new', r.n = 1",
                 "MATCH (:S)-[r:R]->(:T) WHERE r.id % 5 = 0 SET r.w = null"});

    expectUnchangedByTheMerge("MATCH (:S)-[r:R]->(:T) RETURN r.w AS w, r.n AS n, count(*) AS c",
                              {{"new", "1", "8"}, {"old", "0", "8"}, {"null", "0", "2"}, {"null", "1", "2"}});
}

TEST_F(MergedDatapartsLatestWriteTest, keepsTheLastValueOfEveryPropertyType) {
    applyWrites({"UNWIND range(1, 6) AS i CREATE (:K {id: i, i: 1, d: 1.5, b: false, s: 'old', t: datetime('2026-01-01T00:00:00Z'), "
                 "u: duration(1000000), p: point({x: 1.0, y: 1.0}), l: [1, 'old'], m: {k: 'old'}, e: (1.0, 0.0)})",
                 "MATCH (k:K) WHERE k.id % 2 = 0 SET k.i = 2, k.d = 2.5, k.b = true, k.s = 'new', k.t = datetime('2026-02-02T00:00:00Z'), "
                 "k.u = duration(2000000), k.p = point({x: 2.0, y: 2.0}), k.l = [2, 'new'], k.m = {k: 'new'}, k.e = (0.0, 1.0)",
                 "MATCH (k:K) WHERE k.id = 6 SET k.i = null, k.d = null, k.b = null, k.s = null, k.t = null, k.u = null, k.p = null, "
                 "k.l = null, k.m = null, k.e = null"});

    const Row untouched = {"1", "1.500000", "false", "old", "true", "true", "1.000000", "old", "old", "true"};
    const Row rewritten = {"2", "2.500000", "true", "new", "false", "false", "2.000000", "new", "new", "false"};
    const Row nulled = {"null", "null", "null", "null", "null", "null", "null", "null", "null", "null"};

    expectUnchangedByTheMerge("MATCH (k:K) RETURN k.i, k.d, k.b, k.s, k.t = datetime('2026-01-01T00:00:00Z'), k.u = duration(1000000), "
                              "k.p.x, k.l[1], k.m.k, euclidean_distance(k.e, (1.0, 0.0)) < 0.5",
                              {untouched, rewritten, untouched, rewritten, untouched, nulled});
}

TEST_F(MergedDatapartsLatestWriteTest, keepsTheLastValueOfEveryEdgePropertyType) {
    applyWrites({"UNWIND range(1, 6) AS i CREATE (:S {id: i})-[:Y {id: i, i: 1, d: 1.5, b: false, s: 'old', "
                 "t: datetime('2026-01-01T00:00:00Z'), u: duration(1000000), p: point({x: 1.0, y: 1.0}), l: [1, 'old'], m: {k: 'old'}, "
                 "e: (1.0, 0.0)}]->(:T {id: i})",
                 "MATCH (:S)-[y:Y]->(:T) WHERE y.id % 2 = 0 SET y.i = 2, y.d = 2.5, y.b = true, y.s = 'new', "
                 "y.t = datetime('2026-02-02T00:00:00Z'), y.u = duration(2000000), y.p = point({x: 2.0, y: 2.0}), y.l = [2, 'new'], "
                 "y.m = {k: 'new'}, y.e = (0.0, 1.0)",
                 "MATCH (:S)-[y:Y]->(:T) WHERE y.id = 6 SET y.i = null, y.d = null, y.b = null, y.s = null, y.t = null, y.u = null, "
                 "y.p = null, y.l = null, y.m = null, y.e = null"});

    const Row untouched = {"1", "1.500000", "false", "old", "true", "true", "1.000000", "old", "old", "true"};
    const Row rewritten = {"2", "2.500000", "true", "new", "false", "false", "2.000000", "new", "new", "false"};
    const Row nulled = {"null", "null", "null", "null", "null", "null", "null", "null", "null", "null"};

    expectUnchangedByTheMerge("MATCH (:S)-[y:Y]->(:T) RETURN y.i, y.d, y.b, y.s, y.t = datetime('2026-01-01T00:00:00Z'), "
                              "y.u = duration(1000000), y.p.x, y.l[1], y.m.k, euclidean_distance(y.e, (1.0, 0.0)) < 0.5",
                              {untouched, rewritten, untouched, rewritten, untouched, nulled});
}

TEST_F(MergedDatapartsLatestWriteTest, leavesARemovedPropertyOut) {
    applyWrites({"UNWIND range(1, 10) AS i CREATE (:Q {id: i, x: 'kept'})",
                 "MATCH (q:Q) WHERE q.id > 7 REMOVE q.x"});

    expectUnchangedByTheMerge("MATCH (q:Q) RETURN q.x AS x, count(*) AS c", {{"kept", "7"}, {"null", "3"}});
    expectRows("MATCH (q:Q) WHERE q.id > 7 RETURN DISTINCT 'x' IN keys(q) AS has", {{"false"}});
}

TEST_F(MergedDatapartsLatestWriteTest, keepsTheLastValueAcrossMergesAndAReload) {
    applyWrites({"UNWIND range(1, 10) AS i CREATE (:W {id: i, x: 'first'})",
                 "MATCH (w:W) WHERE w.id % 2 = 0 SET w.x = 'second'"});
    mergeDataparts();

    applyWrites({"MATCH (w:W) WHERE w.id % 3 = 0 SET w.x = 'third'",
                 "MATCH (w:W) WHERE w.id = 10 SET w.x = null",
                 "MATCH (w:W) WHERE w.id = 10 SET w.x = 'fourth'",
                 "MATCH (w:W) WHERE w.id = 9 SET w.x = null",
                 "MATCH (w:W) WHERE w.id = 8 DETACH DELETE w"});

    const Rows expected = {{"first", "3"}, {"fourth", "1"}, {"second", "2"}, {"third", "2"}, {"null", "1"}};
    expectUnchangedByTheMerge("MATCH (w:W) RETURN w.x AS x, count(*) AS c", expected);

    SystemAccessor system = _env->getSystemManager().accessUnique();
    Graph* const graph = system.getGraph(_graphName);
    ASSERT_NE(graph, nullptr);

    const fs::Path dumpPath = fs::Path {_outDir} / "dump";
    const auto dumped = GraphDumper::dump(graph, dumpPath);
    ASSERT_TRUE(dumped) << dumped.error().fmtMessage();

    const std::unique_ptr<Graph> loaded = Graph::create();
    const auto read = GraphLoader::load(loaded.get(), dumpPath);
    ASSERT_TRUE(read) << read.error().fmtMessage();

    EXPECT_TRUE(GraphComparator::same(*graph, *loaded));
}
