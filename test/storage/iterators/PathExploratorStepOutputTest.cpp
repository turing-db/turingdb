#include <memory>
#include <set>
#include <vector>

#include "TuringTest.h"

#include "Graph.h"
#include "columns/ColumnIDs.h"
#include "columns/ColumnVector.h"
#include "iterators/ChunkConfig.h"
#include "iterators/PathExplorationDir.h"
#include "iterators/PathExplorator.h"
#include "iterators/ReversedPathExplorator.h"
#include "list/PathTrie.h"
#include "metadata/LabelSet.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/MetadataBuilder.h"
#include "JobSystem.h"

using namespace db;
using namespace turing::test;

namespace {

// A step of a walk may write up to a chunk of rows, but its outputs hold only the rows it
// wrote: a walk run once per row of a subquery writes a few rows per step, and sizing its
// outputs to the chunk zeroed 65,536 rows of each for every one of them.
class PathExploratorStepOutputTest : public TuringTest {
protected:
    static constexpr size_t nodeCount = 5;

    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();
        _graph = Graph::create();

        auto change = _graph->newChange();
        auto* commitBuilder = change->access().getTip();
        auto& builder = commitBuilder->newBuilder();
        auto& metadata = builder.getMetadata();

        const LabelSet labelset = LabelSet::fromList({metadata.getOrCreateLabel("N")});
        const EdgeTypeID type = metadata.getOrCreateEdgeType("A");

        for (size_t node = 0; node < nodeCount; node++) {
            builder.addNode(labelset);
        }

        for (size_t source = 0; source < nodeCount; source++) {
            for (size_t target = 0; target < nodeCount; target++) {
                if (source != target) {
                    builder.addEdge(type, source, target);
                }
            }
        }

        const auto submitted = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitted);
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    static void expectTargets(const ColumnNodeIDs& targets, const std::set<uint64_t>& expected) {
        std::set<uint64_t> found;
        for (const NodeID target : targets.getRaw()) {
            found.insert(target.getValue());
        }

        EXPECT_EQ(found, expected);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
};

}

TEST_F(PathExploratorStepOutputTest, walkHoldsOnlyTheRowsItWrote) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();

    ColumnNodeIDs input;
    input.push_back(NodeID(0));

    ColumnVector<size_t> indices;
    ColumnNodeIDs targets;
    ColumnVector<PathRef> paths;
    PathTrie trie;

    const PartDirectory parts(view);
    PathExplorator::Workspace workspace;
    PathExplorator explorator(view, &parts, &workspace, &input, 1, 1);
    explorator.addStep(PathStep {._direction = PathExplorationDir::FORWARD});
    explorator.setIndices(&indices);
    explorator.setTargets(&targets);
    explorator.setPaths(&paths, &trie);
    explorator.fill(ChunkConfig::CHUNK_SIZE);

    ASSERT_EQ(indices.size(), 4);
    expectTargets(targets, {1, 2, 3, 4});
    EXPECT_LT(indices.getRaw().capacity(), ChunkConfig::CHUNK_SIZE);
    EXPECT_LT(targets.getRaw().capacity(), ChunkConfig::CHUNK_SIZE);
    EXPECT_LT(paths.getRaw().capacity(), ChunkConfig::CHUNK_SIZE);
}

TEST_F(PathExploratorStepOutputTest, distinctWalkHoldsOnlyTheRowsItWrote) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();

    ColumnNodeIDs input;
    input.push_back(NodeID(0));

    ColumnVector<size_t> indices;
    ColumnNodeIDs targets;

    const PartDirectory parts(view);
    PathExplorator::Workspace workspace;
    PathExplorator explorator(view, &parts, &workspace, &input, 1, 2);
    explorator.addStep(PathStep {._direction = PathExplorationDir::FORWARD});
    explorator.setIndices(&indices);
    explorator.setTargets(&targets);
    explorator.setDistinctEnds(true);
    ASSERT_TRUE(explorator.searchesLevels());
    explorator.fill(ChunkConfig::CHUNK_SIZE);

    ASSERT_EQ(indices.size(), 5);
    expectTargets(targets, {0, 1, 2, 3, 4});
    EXPECT_LT(indices.getRaw().capacity(), ChunkConfig::CHUNK_SIZE);
    EXPECT_LT(targets.getRaw().capacity(), ChunkConfig::CHUNK_SIZE);
}

TEST_F(PathExploratorStepOutputTest, walkFromTheEndSetHoldsOnlyTheRowsItWrote) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();

    ColumnNodeIDs input;
    input.push_back(NodeID(0));
    input.push_back(NodeID(1));

    const std::vector<NodeID> endNodes {NodeID(2), NodeID(3)};
    const std::vector<PathStep> body {PathStep {._direction = PathExplorationDir::FORWARD}};

    ColumnVector<size_t> indices;
    ColumnNodeIDs targets;

    const PartDirectory parts(view);
    PathExplorator::Workspace workspace;
    ReversedPathExplorator explorator(view, &parts, &workspace, &input, endNodes, nullptr, body, 1, 1);
    explorator.setIndices(&indices);
    explorator.setTargets(&targets);
    explorator.fill(ChunkConfig::CHUNK_SIZE);

    ASSERT_EQ(indices.size(), 4);
    expectTargets(targets, {2, 3});
    EXPECT_LT(indices.getRaw().capacity(), ChunkConfig::CHUNK_SIZE);
    EXPECT_LT(targets.getRaw().capacity(), ChunkConfig::CHUNK_SIZE);
}
