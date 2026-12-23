#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "Graph.h"
#include "SimpleGraph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitHash.h"

#include "StringRowSink.h"
#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

// The nl program a query lowers to is the same however the ops lowering creates and erases
// land on the heap. Each lowering runs behind padding of another size, which shifts the
// addresses of everything it allocates.
class LoweringDeterminismTest : public TuringTest {
public:
    void initialize() override {
        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");
        SystemManager& systemManager = _env->getSystemManager();

        SystemAccessor system = systemManager.accessUnique();
        Graph* graph = system.createGraph(_graphName);
        SimpleGraph::createSimpleGraph(graph);

        _interpreter = std::make_unique<QueryInterpreterV3>(&systemManager, &_env->getMem(), &_env->getCompilerContext());
    }

protected:
    static constexpr size_t LOWERING_COUNT = 256;
    static constexpr size_t PADDING_STEP = 24;

    void loweredDump(std::string_view query, std::string& dump) {
        const std::string explained = "EXPLAIN (nl) " + std::string(query);

        StringRowSink sink;
        QueryStatus status;
        _interpreter->execute(status,
                              explained,
                              _graphName,
                              CommitHash::head(),
                              ChangeID::head(),
                              &sink);

        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == "nl") {
                dump = row.back();
            }
        }

        ASSERT_FALSE(dump.empty()) << "query: " << query;
    }

    void expectOneProgram(std::string_view query) {
        std::string first;
        ASSERT_NO_FATAL_FAILURE(loweredDump(query, first));

        std::vector<std::unique_ptr<char[]>> padding;
        for (size_t lowering = 1; lowering < LOWERING_COUNT; lowering++) {
            padding.push_back(std::make_unique<char[]>(lowering * PADDING_STEP));

            std::string dump;
            ASSERT_NO_FATAL_FAILURE(loweredDump(query, dump));
            ASSERT_EQ(dump, first) << "query: " << query << "\nlowering " << lowering;
        }
    }

    const std::string _graphName = "simpledb";
    std::unique_ptr<TuringTestEnv> _env;
    std::unique_ptr<QueryInterpreterV3> _interpreter;
};

TEST_F(LoweringDeterminismTest, laysOutAConstantOfAReduceWhoseAccumulatorWidens) {
    expectOneProgram("MATCH (n:Person) "
                     "RETURN n.name, reduce(line = '', x IN range(0, 3) | "
                     "line + coalesce(head([t IN [[0, 'a'], [2, 'c']] WHERE t[0] = x | t[1]]), '#'))");
}

TEST_F(LoweringDeterminismTest, laysOutACaseConstantOfAReduceWhoseAccumulatorWidens) {
    expectOneProgram("MATCH (n:Person) "
                     "RETURN n.name, reduce(total = 0, x IN range(1, n.age % 5) | "
                     "total + CASE WHEN x > 2 THEN 0.5 ELSE 1 END)");
}

TEST_F(LoweringDeterminismTest, boundsTheMatchOfALimitedCountInAReduceWhoseAccumulatorWidens) {
    expectOneProgram("MATCH (n:Person) "
                     "RETURN n.name, reduce(acc = 0, x IN [1, 2] | acc + 0.5 * COUNT { MATCH (n)-->(m) RETURN m LIMIT 3 })");
}

TEST_F(LoweringDeterminismTest, boundsTheMatchOfALimitedCountInAnAllReduceWhoseAccumulatorWidens) {
    expectOneProgram("MATCH (n:Person) "
                     "RETURN n.name, allReduce(s = 0, x IN [1, 2] | s + 0.5 * COUNT { MATCH (n)-->(m) RETURN m LIMIT 3 }, s < 2.5)");
}

TEST_F(LoweringDeterminismTest, boundsACallRunPerRowInAReduceWhoseAccumulatorWidens) {
    expectOneProgram("MATCH (n:Person) "
                     "RETURN n.name, reduce(acc = 0, x IN [1, 2] | acc + 0.5 * COUNT { "
                     "MATCH (n)-->(m) WITH count(m) AS c "
                     "CALL (c) { UNWIND range(1, c) AS i RETURN i LIMIT 10 } "
                     "RETURN i LIMIT 3 })");
}

TEST_F(LoweringDeterminismTest, boundsAnOptionalCallRunPerRowInAReduceWhoseAccumulatorWidens) {
    expectOneProgram("MATCH (n:Person) "
                     "RETURN n.name, reduce(acc = 0, x IN [1, 2] | acc + 0.5 * COUNT { "
                     "MATCH (n)-->(m) WITH count(m) AS c "
                     "OPTIONAL CALL (c) { UNWIND range(2, c) AS i RETURN i LIMIT 10 } "
                     "RETURN i LIMIT 2 })");
}

TEST_F(LoweringDeterminismTest, boundsTheBodyOfACallInAReduceWhoseAccumulatorWidens) {
    expectOneProgram("MATCH (n:Person) "
                     "RETURN n.name, reduce(acc = 0, x IN [1, 2] | acc + 0.5 * COUNT { "
                     "CALL (n) { MATCH (n)-->(m)-->(k) RETURN k LIMIT 2 } RETURN k })");
}

TEST_F(LoweringDeterminismTest, boundsAnOptionalMatchInAReduceWhoseAccumulatorWidens) {
    expectOneProgram("MATCH (n:Person) "
                     "RETURN n.name, reduce(acc = 0, x IN [1, 2] | acc + 0.5 * COUNT { "
                     "OPTIONAL MATCH (n)-->(m)-->(k) RETURN k LIMIT 3 })");
}

TEST_F(LoweringDeterminismTest, feedsTheSinkAfterAWhenOverAColumnTypedByItsChunk) {
    expectOneProgram("UNWIND range(1, 10) AS i WITH collect({v: i}) AS rows UNWIND [x IN rows WHERE x.v > 0] AS x RETURN x.v AS v "
                     "NEXT WHEN v % 3 = 0 THEN { UNWIND [1, 2] AS u RETURN v * 10 + u AS j } WHEN v % 3 = 1 THEN { RETURN v AS j } "
                     "NEXT RETURN j % 3 AS g, min(j) AS best, collect(j) AS rows");
}

TEST_F(LoweringDeterminismTest, cutsTheTailAfterAWhenAtASinkItsChunkRefuses) {
    expectOneProgram("UNWIND range(1, 10) AS i WITH collect({v: CASE WHEN i % 2 = 0 THEN i ELSE toString(i) END}) AS rows "
                     "UNWIND [x IN rows WHERE x.v IS NOT NULL] AS x RETURN x.v AS v "
                     "NEXT WHEN v IN [3, '5', 6, '9'] THEN { UNWIND [1, 2] AS u RETURN v AS j } WHEN v IN [2, '1', 4, '7'] THEN { RETURN v AS j } "
                     "NEXT RETURN count(*) AS n, min(coalesce(j, 0)) AS lowest, max(coalesce(j, 0)) AS highest");
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
