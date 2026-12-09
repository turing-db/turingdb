#include <memory>
#include <set>
#include <utility>
#include <vector>

#include "PathExplorationReference.h"
#include "TuringTest.h"

#include "Graph.h"
#include "columns/ColumnIDs.h"
#include "columns/ColumnVector.h"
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
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/MetadataBuilder.h"
#include "JobSystem.h"

using namespace db;
using namespace turing::test;

namespace {

// The explorators of the steps of one walk are lent the same memos, one after the other, so a
// step finds what a fresh explorator finds only if no entry an earlier step left is read. The
// inputs repeat seeds within a step and across steps.
class PathExploratorLentMemosTest : public TuringTest {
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

        for (const std::vector<size_t>& stepSeeds : seeds) {
            ColumnNodeIDs& input = inputs.emplace_back();
            for (const size_t seed : stepSeeds) {
                input.push_back(NodeID(seed));
            }
        }
    }

    void explore(const GraphView& view,
                 const ColumnNodeIDs& input,
                 PathExplorator::Memos* memos,
                 size_t maxCount,
                 std::vector<PathRow>& rows) {
        ColumnVector<size_t> indices;
        ColumnNodeIDs targets;
        ColumnVector<PathRef> paths;
        PathTrie trie;

        PathExplorator explorator(view, &input, 1, 3);
        explorator.addStep(PathStep {._direction = PathExplorationDir::FORWARD});
        explorator.setIndices(&indices);
        explorator.setTargets(&targets);
        explorator.setPaths(&paths, &trie);
        explorator.setMemos(memos);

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

    void exploreDistinctEnds(const GraphView& view,
                             const ColumnNodeIDs& input,
                             PathExplorator::Memos* memos,
                             size_t maxCount,
                             std::set<std::pair<size_t, uint64_t>>& pairs) {
        ColumnVector<size_t> indices;
        ColumnNodeIDs targets;

        PathExplorator explorator(view, &input, 2, 3);
        explorator.addStep(PathStep {._direction = PathExplorationDir::FORWARD});
        explorator.setIndices(&indices);
        explorator.setTargets(&targets);
        explorator.setDistinctEnds(true);
        explorator.setMemos(memos);
        ASSERT_FALSE(explorator.searchesLevels());

        pairs.clear();
        while (explorator.isValid()) {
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

}

TEST_F(PathExploratorLentMemosTest, replaysNoWalkOfAnEarlierStep) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView& view = reader.getView();

    std::vector<ColumnNodeIDs> inputs;
    makeInputs(inputs);

    for (const size_t maxCount : {3, 64, 1000}) {
        SCOPED_TRACE(maxCount);
        PathExplorator::Memos memos;

        for (const ColumnNodeIDs& input : inputs) {
            ReferenceEnumerator reference(_adjacency, PathExplorationDir::FORWARD, 1, 3);
            std::vector<PathRow> expected;
            reference.enumerate(input, expected);

            std::vector<PathRow> rows;
            explore(view, input, &memos, maxCount, rows);
            expectSameRows(expected, rows);
        }
    }
}

TEST_F(PathExploratorLentMemosTest, prunesNoEndOfAnEarlierStep) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView& view = reader.getView();

    std::vector<ColumnNodeIDs> inputs;
    makeInputs(inputs);

    for (const size_t maxCount : {3, 64}) {
        SCOPED_TRACE(maxCount);
        PathExplorator::Memos memos;

        for (const ColumnNodeIDs& input : inputs) {
            ReferenceEnumerator reference(_adjacency, PathExplorationDir::FORWARD, 2, 3);
            std::vector<PathRow> expectedRows;
            reference.enumerate(input, expectedRows);

            std::set<std::pair<size_t, uint64_t>> expected;
            for (const PathRow& row : expectedRows) {
                expected.emplace(row._index, row._target);
            }

            std::set<std::pair<size_t, uint64_t>> pairs;
            exploreDistinctEnds(view, input, &memos, maxCount, pairs);
            EXPECT_EQ(pairs, expected);
        }
    }
}
