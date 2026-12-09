#include <memory>
#include <set>
#include <utility>
#include <vector>

#include "PathExplorationReference.h"
#include "TuringTest.h"

#include "Graph.h"
#include "columns/ColumnIDs.h"
#include "columns/ColumnVector.h"
#include "iterators/PartDirectory.h"
#include "iterators/PathExplorationDir.h"
#include "iterators/PathExplorator.h"
#include "list/ListBuffer.h"
#include "CellView.h"
#include "list/ListView.h"
#include "list/PathTrie.h"
#include "metadata/LabelSet.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/CommitJournal.h"
#include "versioning/CommitWriteBuffer.h"
#include "versioning/PendingAdjacency.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/MetadataBuilder.h"
#include "JobSystem.h"

using namespace db;
using namespace turing::test;

namespace {

using EndPairs = std::set<std::pair<size_t, uint64_t>>;

// The explorators of the chunks of one walk are lent the same workspace, one after the other,
// so a chunk finds what a fresh explorator finds only if nothing an earlier chunk left is read:
// no memo entry, and no path or level search an earlier explorator stopped partway through.
// The inputs repeat seeds within a chunk and across chunks.
class PathExploratorLentWorkspaceTest : public TuringTest {
protected:
    static constexpr size_t nodeCount = 5;

    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();
        _graph = Graph::create();

        {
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

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        buildAdjacency(reader.getView(), nodeCount, _adjacency);
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void makeInputs(std::vector<ColumnNodeIDs>& inputs) const {
        const std::vector<std::vector<size_t>> seeds {{0, 1, 0, 1}, {1, 2, 1, 2}, {2, 0, 2, 0, 1}};

        for (const std::vector<size_t>& chunkSeeds : seeds) {
            ColumnNodeIDs& input = inputs.emplace_back();
            for (const size_t seed : chunkSeeds) {
                input.push_back(NodeID(seed));
            }
        }
    }

    void expectedEndPairs(const ColumnNodeIDs& input, uint64_t minHops, uint64_t maxHops, EndPairs& pairs) const {
        ReferenceEnumerator reference(_adjacency, PathExplorationDir::FORWARD, minHops, maxHops);
        std::vector<PathRow> rows;
        reference.enumerate(input, rows);

        for (const PathRow& row : rows) {
            pairs.emplace(row._index, row._target);
        }
    }

    void explore(const GraphView& view,
                 const ColumnNodeIDs& input,
                 PathExplorator::Workspace* workspace,
                 size_t maxCount,
                 std::vector<PathRow>& rows) {
        ColumnVector<size_t> indices;
        ColumnNodeIDs targets;
        ColumnVector<PathRef> paths;
        PathTrie trie;

        const PartDirectory parts(view);
        PathExplorator explorator(view, &parts, workspace, &input, 1, 3);
        explorator.addStep(PathStep {._direction = PathExplorationDir::FORWARD});
        explorator.setIndices(&indices);
        explorator.setTargets(&targets);
        explorator.setPaths(&paths, &trie);

        rows.clear();
        while (explorator.isValid()) {
            explorator.fill(maxCount);

            for (size_t row = 0; row < indices.size(); row++) {
                PathRow& emitted = rows.emplace_back();
                emitted._index = indices[row];
                emitted._target = targets[row].getValue();

                const ListView edges = trie.expandEdges(paths[row], _buffer, false);
                for (const CellView& element : edges) {
                    emitted._edges.push_back(element.getAs<EdgeID>().getValue());
                }
            }
        }
    }

    // Reads the pairs of a walk to distinct ends, at most @param maxFills fills of it
    void exploreDistinctEnds(const GraphView& view,
                             const ColumnNodeIDs& input,
                             PathExplorator::Workspace* workspace,
                             uint64_t minHops,
                             size_t maxCount,
                             size_t maxFills,
                             EndPairs& pairs) {
        ColumnVector<size_t> indices;
        ColumnNodeIDs targets;

        const PartDirectory parts(view);
        PathExplorator explorator(view, &parts, workspace, &input, minHops, 3);
        explorator.addStep(PathStep {._direction = PathExplorationDir::FORWARD});
        explorator.setIndices(&indices);
        explorator.setTargets(&targets);
        explorator.setDistinctEnds(true);
        ASSERT_EQ(explorator.searchesLevels(), minHops <= 1);

        pairs.clear();
        for (size_t fill = 0; fill < maxFills && explorator.isValid(); fill++) {
            explorator.fill(maxCount);

            for (size_t row = 0; row < indices.size(); row++) {
                const bool firstTime = pairs.emplace(indices[row], targets[row].getValue()).second;
                EXPECT_TRUE(firstTime) << "row " << indices[row] << " ends twice on " << targets[row].getValue();
            }
        }
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    Adjacency _adjacency;
    ListBuffer<> _buffer;
};

// A path 0 - 1 - 2 that a pending edge 2 -> 0 closes into a cycle. Undirected and unbounded, a
// walk back to its seed labels the whole component of a seed on no cycle.
class PathExploratorLentCycleLabelsTest : public TuringTest {
protected:
    static constexpr uint64_t unbounded = 100;

    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();
        _graph = Graph::create();

        auto change = _graph->newChange();
        auto* commitBuilder = change->access().getTip();
        auto& builder = commitBuilder->newBuilder();
        auto& metadata = builder.getMetadata();

        const LabelSet labelset = LabelSet::fromList({metadata.getOrCreateLabel("N")});
        _type = metadata.getOrCreateEdgeType("A");

        for (size_t node = 0; node < 3; node++) {
            builder.addNode(labelset);
        }

        builder.addEdge(_type, 0, 1);
        builder.addEdge(_type, 1, 2);

        const auto submitted = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitted);
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    // The pairs of the walk from the seed back to itself, over the pending edges indexed
    void closedWalkPairs(const GraphView& view,
                         const PendingAdjacency& adjacency,
                         PathExplorator::Workspace* workspace,
                         uint64_t seed,
                         EndPairs& pairs) {
        ColumnNodeIDs input;
        input.push_back(NodeID(seed));

        ColumnVector<size_t> indices;
        ColumnNodeIDs targets;

        const PartDirectory parts(view);
        PathExplorator explorator(view, &parts, workspace, &input, 1, unbounded);
        explorator.addStep(PathStep {._direction = PathExplorationDir::BOTH});
        explorator.setIndices(&indices);
        explorator.setTargets(&targets);
        explorator.setEndNodes(&input);
        explorator.setDistinctEnds(true);
        explorator.setPendingAdjacency(&adjacency, adjacency.getEdgeIDBound());
        ASSERT_TRUE(explorator.searchesLevels());

        pairs.clear();
        while (explorator.isValid()) {
            explorator.fill(64);

            for (size_t row = 0; row < indices.size(); row++) {
                pairs.emplace(indices[row], targets[row].getValue());
            }
        }
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    EdgeTypeID _type;
};

}

TEST_F(PathExploratorLentWorkspaceTest, replaysNoWalkOfAnEarlierChunk) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView& view = reader.getView();

    std::vector<ColumnNodeIDs> inputs;
    makeInputs(inputs);

    for (const size_t maxCount : {3, 64, 1000}) {
        SCOPED_TRACE(maxCount);
        PathExplorator::Workspace workspace;

        for (const ColumnNodeIDs& input : inputs) {
            ReferenceEnumerator reference(_adjacency, PathExplorationDir::FORWARD, 1, 3);
            std::vector<PathRow> expected;
            reference.enumerate(input, expected);

            std::vector<PathRow> rows;
            explore(view, input, &workspace, maxCount, rows);
            expectSameRows(expected, rows);
        }
    }
}

TEST_F(PathExploratorLentWorkspaceTest, prunesNoEndOfAnEarlierChunk) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView& view = reader.getView();

    std::vector<ColumnNodeIDs> inputs;
    makeInputs(inputs);

    for (const size_t maxCount : {3, 64}) {
        SCOPED_TRACE(maxCount);
        PathExplorator::Workspace workspace;

        for (const ColumnNodeIDs& input : inputs) {
            EndPairs expected;
            expectedEndPairs(input, 2, 3, expected);

            EndPairs pairs;
            exploreDistinctEnds(view, input, &workspace, 2, maxCount, SIZE_MAX, pairs);
            EXPECT_EQ(pairs, expected);
        }
    }
}

// A LIMIT can stop a chunk's walk partway down a path, its frames and candidates still on the
// workspace's stacks
TEST_F(PathExploratorLentWorkspaceTest, startsCleanAfterAWalkStoppedMidway) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView& view = reader.getView();

    std::vector<ColumnNodeIDs> inputs;
    makeInputs(inputs);

    PathExplorator::Workspace workspace;
    for (const ColumnNodeIDs& input : inputs) {
        {
            ColumnVector<size_t> indices;
            const PartDirectory parts(view);
            PathExplorator stopped(view, &parts, &workspace, &input, 1, 3);
            stopped.addStep(PathStep {._direction = PathExplorationDir::FORWARD});
            stopped.setIndices(&indices);
            stopped.fill(5);
            ASSERT_TRUE(stopped.isValid());
        }

        ReferenceEnumerator reference(_adjacency, PathExplorationDir::FORWARD, 1, 3);
        std::vector<PathRow> expected;
        reference.enumerate(input, expected);

        std::vector<PathRow> rows;
        explore(view, input, &workspace, 64, rows);
        expectSameRows(expected, rows);
    }
}

// The same for the level search of the distinct mode, stopped with a batch of seeds half
// expanded in the workspace's reach tables
TEST_F(PathExploratorLentWorkspaceTest, startsCleanAfterALevelSearchStoppedMidway) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView& view = reader.getView();

    std::vector<ColumnNodeIDs> inputs;
    makeInputs(inputs);

    PathExplorator::Workspace workspace;
    for (const ColumnNodeIDs& input : inputs) {
        EndPairs stoppedPairs;
        exploreDistinctEnds(view, input, &workspace, 1, 3, 1, stoppedPairs);
        ASSERT_EQ(stoppedPairs.size(), 3);

        EndPairs expected;
        expectedEndPairs(input, 1, 3, expected);

        EndPairs pairs;
        exploreDistinctEnds(view, input, &workspace, 1, 64, SIZE_MAX, pairs);
        EXPECT_EQ(pairs, expected);
    }
}

// A seed on no cycle labels its component, and the labels answer the later seeds of the
// component. A chunk walking an edge the change wrote since must search again.
TEST_F(PathExploratorLentCycleLabelsTest, searchesAgainOverEdgesWrittenSince) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView& view = reader.getView();

    CommitJournal journal {*CommitJournal::emptyJournal()};
    CommitWriteBuffer buffer {journal, view};
    PendingAdjacency adjacency;
    adjacency.index(buffer, 3, 2);

    PathExplorator::Workspace workspace;

    EndPairs pairs;
    closedWalkPairs(view, adjacency, &workspace, 0, pairs);
    EXPECT_TRUE(pairs.empty());

    CommitWriteBuffer::PendingEdge& edge = buffer.newPendingEdge(NodeID(2), NodeID(0));
    edge.edgeType = _type;
    adjacency.index(buffer, 3, 2);

    closedWalkPairs(view, adjacency, &workspace, 1, pairs);
    EXPECT_EQ(pairs, (EndPairs {{0, 1}}));
}
