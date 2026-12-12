#include <algorithm>
#include <bit>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "PathExplorationReference.h"
#include "TuringTest.h"

#include "Graph.h"
#include "columns/ColumnIDs.h"
#include "iterators/PathExplorationDir.h"
#include "iterators/PathExplorator.h"
#include "iterators/PartDirectory.h"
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

struct GeneratedArc {
    size_t _source {0};
    size_t _target {0};
};

void randomArcs(size_t nodeCount, size_t outDegree, uint64_t seed, std::vector<GeneratedArc>& arcs) {
    std::mt19937_64 generator(seed);
    std::uniform_int_distribution<size_t> node(0, nodeCount - 1);

    arcs.clear();
    for (size_t source = 0; source < nodeCount; source++) {
        for (size_t edge = 0; edge < outDegree; edge++) {
            arcs.push_back(GeneratedArc {._source = source, ._target = node(generator)});
        }
    }
}

// A binary tree whose nodes above the leaves each close a cycle through their right leaf
void treeArcs(size_t nodeCount, std::vector<GeneratedArc>& arcs) {
    arcs.clear();
    for (size_t node = 0; 2 * node + 2 < nodeCount; node++) {
        const size_t left = 2 * node + 1;
        const size_t right = 2 * node + 2;

        arcs.push_back(GeneratedArc {._source = node, ._target = left});
        arcs.push_back(GeneratedArc {._source = node, ._target = right});

        const bool aboveLeaves = 2 * left + 1 >= nodeCount;
        if (aboveLeaves) {
            arcs.push_back(GeneratedArc {._source = left, ._target = right});
            arcs.push_back(GeneratedArc {._source = right, ._target = node});
        }
    }
}

void distinctPairs(const std::vector<PathRow>& rows, std::vector<PathRow>& pairs) {
    pairs.clear();
    for (const PathRow& row : rows) {
        pairs.push_back({row._index, row._target, {}});
    }

    std::sort(pairs.begin(), pairs.end());
    pairs.erase(std::unique(pairs.begin(), pairs.end()), pairs.end());
}

}

// Once a seed's memo fills its table, the expansions that depend on no held edge go to a bitmap,
// and the next seed starts in the table again
class PathExploratorOutgrownMemoTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void build(size_t nodeCount, std::span<const GeneratedArc> arcs) {
        _graph = Graph::create();

        {
            auto change = _graph->newChange();
            auto* commitBuilder = change->access().getTip();
            auto& builder = commitBuilder->newBuilder();
            auto& metadata = builder.getMetadata();

            const LabelSet labels = LabelSet::fromList({metadata.getOrCreateLabel("N")});
            for (size_t node = 0; node < nodeCount; node++) {
                builder.addNode(labels);
            }

            const auto submitted = change->access().submit(*_jobSystem);
            ASSERT_TRUE(submitted);
        }

        {
            auto change = _graph->newChange();
            auto* commitBuilder = change->access().getTip();
            auto& builder = commitBuilder->newBuilder();
            const EdgeTypeID type = builder.getMetadata().getOrCreateEdgeType("A");

            for (const GeneratedArc& arc : arcs) {
                builder.addEdge(type, NodeID(arc._source), NodeID(arc._target));
            }

            const auto submitted = change->access().submit(*_jobSystem);
            ASSERT_TRUE(submitted);
        }

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        buildAdjacency(reader.getView(), nodeCount, _adjacency);
    }

    void expectReferenceEnds(const ColumnNodeIDs& input,
                             PathExplorationDir direction,
                             uint64_t minHops,
                             uint64_t maxHops,
                             std::optional<size_t> maxMemoTableSlots) {
        SCOPED_TRACE("direction " + std::to_string(static_cast<int>(direction))
                     + " hops " + std::to_string(minHops) + " to " + std::to_string(maxHops)
                     + " table slots " + (maxMemoTableSlots ? std::to_string(*maxMemoTableSlots) : "default"));

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView& view = reader.getView();

        ReferenceEnumerator reference(_adjacency, direction, minHops, maxHops);
        std::vector<PathRow> trails;
        reference.enumerate(input, trails);

        std::vector<PathRow> expected;
        distinctPairs(trails, expected);

        ExplorationOptions options;
        options._distinctEnds = true;
        options._collectPaths = false;
        options._maxMemoTableSlots = maxMemoTableSlots;

        std::vector<PathRow> ends;
        collectPaths(view, input, direction, minHops, maxHops, options, ends);
        expectSameRows(expected, ends);
    }

    size_t memoTableSlotsAfterWalking(const ColumnNodeIDs& input, uint64_t hops, size_t maxMemoTableSlots) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView& view = reader.getView();
        const PartDirectory parts(view);

        ColumnVector<size_t> indices;
        ColumnNodeIDs targets;

        PathExplorator::Workspace workspace;
        PathExplorator explorator(view, &parts, &workspace, &input, hops, hops);
        explorator.addStep(PathStep {._direction = PathExplorationDir::BOTH});
        explorator.setIndices(&indices);
        explorator.setTargets(&targets);
        explorator.setDistinctEnds(true);
        explorator.setMaxMemoTableSlots(maxMemoTableSlots);

        while (explorator.isValid()) {
            explorator.fill(ChunkConfig::CHUNK_SIZE);
        }

        return explorator.getMemoTableSlotCount();
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    Adjacency _adjacency;
};

// A table of a few slots fills in every walk, often in the middle of one, around the cycles where
// expansions depend on held edges, and each seed walks after one whose memo filled
TEST_F(PathExploratorOutgrownMemoTest, agreesWithTheReferenceOnRandomCyclicGraphsWhenTheTableFills) {
    constexpr size_t nodeCount = 9;

    ColumnNodeIDs input;
    for (size_t node = 0; node < nodeCount; node++) {
        input.push_back(NodeID(node));
    }

    for (uint64_t seed = 1; seed <= 4; seed++) {
        SCOPED_TRACE("seed " + std::to_string(seed));

        std::vector<GeneratedArc> arcs;
        randomArcs(nodeCount, 2, seed, arcs);
        build(nodeCount, arcs);

        for (const size_t tableSlots : {size_t {1}, size_t {16}}) {
            for (const PathExplorationDir direction : {PathExplorationDir::FORWARD,
                                                       PathExplorationDir::BACKWARD,
                                                       PathExplorationDir::BOTH}) {
                for (const uint64_t hops : {uint64_t {5}, uint64_t {7}}) {
                    expectReferenceEnds(input, direction, hops, hops, tableSlots);
                    expectReferenceEnds(input, direction, 2, hops, tableSlots);
                }

                expectReferenceEnds(input, direction, 3, unbounded, tableSlots);
            }
        }
    }
}

// A tree of twice as many nodes as the table holds slots by default, so the walk from its root
// fills the table at its full size, between two seeds whose walks stay small
TEST_F(PathExploratorOutgrownMemoTest, agreesWithTheReferenceAroundASeedWhoseMemoFillsTheDefaultTable) {
    constexpr size_t nodeCount = 2 * PathExplorator::MAX_MEMO_TABLE_SLOTS - 1;

    std::vector<GeneratedArc> arcs;
    treeArcs(nodeCount, arcs);
    build(nodeCount, arcs);

    const size_t firstOfThirdLevelAboveLeaves = (nodeCount + 1) / 8 - 1;

    ColumnNodeIDs input;
    for (const size_t seed : {firstOfThirdLevelAboveLeaves, size_t {0}, firstOfThirdLevelAboveLeaves + 1}) {
        input.push_back(NodeID(seed));
    }

    const uint64_t treeDepth = std::bit_width(nodeCount) - 1;
    const std::pair<uint64_t, uint64_t> hopRanges[] = {{2, treeDepth + 2}, {2, unbounded}, {3, unbounded}};

    for (const auto& [minHops, maxHops] : hopRanges) {
        expectReferenceEnds(input, PathExplorationDir::FORWARD, minHops, maxHops, std::nullopt);
    }
}

// A seed whose dependent expansions grow the table past its cap hands the next seed a table back
// at the cap, so the next fills no more of it before moving to the bitmap
TEST_F(PathExploratorOutgrownMemoTest, startsEachSeedWithTheTableAtItsCap) {
    constexpr size_t NODE_COUNT = 9;
    constexpr size_t TABLE_SLOTS = 16;
    constexpr uint64_t HOPS = 7;

    std::vector<GeneratedArc> arcs;
    randomArcs(NODE_COUNT, 2, 3, arcs);
    build(NODE_COUNT + 1, arcs);

    const NodeID grower(3);
    const NodeID isolated(NODE_COUNT);

    ColumnNodeIDs growerAlone;
    growerAlone.push_back(grower);
    ASSERT_GT(memoTableSlotsAfterWalking(growerAlone, HOPS, TABLE_SLOTS), TABLE_SLOTS);

    ColumnNodeIDs growerThenIsolated;
    growerThenIsolated.push_back(grower);
    growerThenIsolated.push_back(isolated);
    EXPECT_EQ(memoTableSlotsAfterWalking(growerThenIsolated, HOPS, TABLE_SLOTS), TABLE_SLOTS);
}
