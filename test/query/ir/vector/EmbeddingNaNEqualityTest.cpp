#include <gtest/gtest.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "Graph.h"
#include "ID.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "metadata/PropertyType.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitHash.h"
#include "writers/GraphWriter.h"

#include "JobSystem.h"

#include "IRTestRows.h"
#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

// DISTINCT and grouping key on equivalence, under which every NaN is one value, at any depth.
// Cypher's = follows IEEE, under which a NaN equals nothing, itself included, and a hash join
// standing in for = must answer the same. The two Odd nodes hold NaNs of opposite signs.
class EmbeddingNaNEqualityTest : public TuringTest {
protected:
    void initialize() override {
        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");
        SystemManager& systemManager = _env->getSystemManager();
        _interpreter = std::make_unique<QueryInterpreterV3>(&systemManager, &_env->getMem(), &_env->getCompilerContext());

        SystemAccessor system = systemManager.accessUnique();
        buildEmbeddingGraph(system.createGraph(_graphName));
    }

    void expectRows(std::string_view query, const Rows& expected) {
        RowSink sink;
        QueryStatus status;
        _interpreter->execute(status,
                              query,
                              _graphName,
                              CommitHash::head(),
                              ChangeID::head(),
                              &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        Rows actual;
        sink.sortedRows(actual);

        Rows sortedExpected = expected;
        std::sort(sortedExpected.begin(), sortedExpected.end());

        std::string actualText;
        describeRows(actual, actualText);

        EXPECT_EQ(actual, sortedExpected) << "query: " << query << "\ngot:\n" << actualText;
    }

    const std::string _graphName = "embeddings";
    std::unique_ptr<TuringTestEnv> _env;
    std::unique_ptr<QueryInterpreterV3> _interpreter;

private:
    void buildEmbeddingGraph(Graph* graph) {
        JobSystem jobSystem;
        jobSystem.init();

        GraphWriter writer(graph, &jobSystem);

        const auto vectorNode = [&](std::string_view label, std::string_view name, const std::vector<float>& vector) {
            const NodeID node = writer.addNode({label});
            writer.addNodeProperty<types::String>(node, "name", types::String::Primitive {name});
            writer.addNodeProperty<types::Embedding>(node, "vec", types::Embedding::Primitive {vector});
        };

        const float nan = std::numeric_limits<float>::quiet_NaN();
        vectorNode("Odd", "PositiveNaN", {nan, 1.0f});
        vectorNode("Odd", "NegativeNaN", {-nan, 1.0f});

        vectorNode("Doc", "Alpha", {1.0f, 0.0f});
        vectorNode("Doc", "Beta", {1.0f, 0.0f});

        writer.submit();

        jobSystem.terminate();
    }
};

TEST_F(EmbeddingNaNEqualityTest, removesDuplicateEmbeddingsHoldingNaN) {
    expectRows("MATCH (d:Odd) WITH DISTINCT d.vec AS v RETURN count(*)", {{"1"}});
}

TEST_F(EmbeddingNaNEqualityTest, removesDuplicateEmbeddingsHoldingNaNInsideAList) {
    expectRows("MATCH (d:Odd) UNWIND [[d.vec]] AS x WITH DISTINCT x RETURN count(*)", {{"1"}});
}

TEST_F(EmbeddingNaNEqualityTest, removesDuplicateEmbeddingsHoldingNaNInsideAMap) {
    expectRows("MATCH (d:Odd) UNWIND [{e: d.vec}] AS x WITH DISTINCT x RETURN count(*)", {{"1"}});
}

TEST_F(EmbeddingNaNEqualityTest, countsDistinctEmbeddingsHoldingNaNAtAnyDepth) {
    expectRows("MATCH (d:Odd) RETURN count(DISTINCT d.vec), count(DISTINCT [d.vec]), count(DISTINCT {e: d.vec})",
               {{"1", "1", "1"}});
}

TEST_F(EmbeddingNaNEqualityTest, groupsEmbeddingsHoldingNaNAsOneKey) {
    expectRows("MATCH (d:Odd) WITH d.vec AS v, count(*) AS c RETURN c", {{"2"}});
    expectRows("MATCH (d:Odd) WITH [d.vec] AS v, count(*) AS c RETURN c", {{"2"}});
    expectRows("MATCH (d:Odd) WITH {e: d.vec} AS v, count(*) AS c RETURN c", {{"2"}});
}

TEST_F(EmbeddingNaNEqualityTest, equalsAnswersFalseForEmbeddingsHoldingNaNAtAnyDepth) {
    expectRows("MATCH (a:Odd), (b:Odd) RETURN a.name, b.name, a.vec = b.vec, [a.vec] = [b.vec], {e: a.vec} = {e: b.vec}",
               {{"PositiveNaN", "PositiveNaN", "false", "false", "false"},
                {"PositiveNaN", "NegativeNaN", "false", "false", "false"},
                {"NegativeNaN", "PositiveNaN", "false", "false", "false"},
                {"NegativeNaN", "NegativeNaN", "false", "false", "false"}});
}

TEST_F(EmbeddingNaNEqualityTest, joinsNoEmbeddingHoldingNaN) {
    expectRows("MATCH (a:Odd), (b:Odd) WHERE a.vec = b.vec RETURN count(*)", {{"0"}});
    expectRows("MATCH (a:Odd), (b:Odd) WHERE [a.vec] = [b.vec] RETURN count(*)", {{"0"}});
    expectRows("MATCH (a:Odd), (b:Odd) WHERE {e: a.vec} = {e: b.vec} RETURN count(*)", {{"0"}});
}

TEST_F(EmbeddingNaNEqualityTest, joinsEqualEmbeddingsHoldingNoNaN) {
    expectRows("MATCH (a:Doc), (b:Doc) WHERE a.vec = b.vec RETURN count(*)", {{"4"}});
    expectRows("MATCH (a:Doc), (b:Doc) WHERE [a.vec] = [b.vec] RETURN count(*)", {{"4"}});
    expectRows("MATCH (a:Doc), (b:Doc) WHERE {e: a.vec} = {e: b.vec} RETURN count(*)", {{"4"}});
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
