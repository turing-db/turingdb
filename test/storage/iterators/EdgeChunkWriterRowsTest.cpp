#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "Graph.h"
#include "JobSystem.h"
#include "columns/ColumnEdgeTypes.h"
#include "columns/ColumnIDs.h"
#include "columns/ColumnVector.h"
#include "iterators/ChunkConfig.h"
#include "iterators/GetEdgesIterator.h"
#include "iterators/GetInEdgesByLabelIterator.h"
#include "iterators/GetInEdgesByTypeAndLabelIterator.h"
#include "iterators/GetInEdgesByTypeIterator.h"
#include "iterators/GetInEdgesIterator.h"
#include "iterators/GetOutEdgesByLabelIterator.h"
#include "iterators/GetOutEdgesByTypeAndLabelIterator.h"
#include "iterators/GetOutEdgesByTypeIterator.h"
#include "iterators/GetOutEdgesIterator.h"
#include "metadata/LabelSet.h"
#include "metadata/LabelSetHandle.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "writers/GraphWriter.h"
#include "views/GraphView.h"

#include "SimpleGraph.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

struct EdgeRow {
    size_t _index {0};
    uint64_t _edgeID {0};
    uint64_t _neighbour {0};
    uint64_t _type {0};

    bool operator==(const EdgeRow&) const = default;
};

struct EdgeChunk {
    ColumnVector<size_t> _indices;
    ColumnEdgeIDs _edgeIDs;
    ColumnNodeIDs _neighbours;
    ColumnEdgeTypes _types;
};

enum class EdgeDirection {
    Out,
    In,
    Both,
};

struct EdgeFilter {
    EdgeDirection _direction {EdgeDirection::Out};
    std::vector<EdgeTypeID> _types;
    const LabelSet* _labels {nullptr};
};

void appendChunkRows(const EdgeChunk& chunk, size_t maxCount, std::vector<EdgeRow>& rows, std::vector<size_t>& chunkSizes) {
    const size_t size = chunk._indices.size();
    ASSERT_EQ(chunk._edgeIDs.size(), size);
    ASSERT_EQ(chunk._neighbours.size(), size);
    ASSERT_EQ(chunk._types.size(), size);
    ASSERT_LE(size, maxCount);

    chunkSizes.push_back(size);
    for (size_t row = 0; row < size; row++) {
        rows.push_back({chunk._indices[row],
                        chunk._edgeIDs[row].getValue(),
                        chunk._neighbours[row].getValue(),
                        chunk._types[row].getValue()});
    }
}

template <typename Writer>
void wireChunk(Writer& writer, EdgeChunk& chunk) {
    writer.setIndices(&chunk._indices);
    writer.setEdgeIDs(&chunk._edgeIDs);
    writer.setEdgeTypes(&chunk._types);

    if constexpr (requires { writer.setTgtIDs(&chunk._neighbours); }) {
        writer.setTgtIDs(&chunk._neighbours);
    } else if constexpr (requires { writer.setSrcIDs(&chunk._neighbours); }) {
        writer.setSrcIDs(&chunk._neighbours);
    } else {
        writer.setOtherIDs(&chunk._neighbours);
    }
}

template <typename Writer>
void fillUntilDone(Writer& writer, EdgeChunk& chunk, size_t maxCount, std::vector<EdgeRow>& rows, std::vector<size_t>& chunkSizes) {
    while (writer.isValid()) {
        writer.fill(maxCount);
        appendChunkRows(chunk, maxCount, rows, chunkSizes);
        if (::testing::Test::HasFatalFailure()) {
            return;
        }
    }
}

void collectWriterRows(const GraphView& view,
                       const ColumnNodeIDs* input,
                       const EdgeFilter& filter,
                       size_t maxCount,
                       EdgeChunk& chunk,
                       std::vector<EdgeRow>& rows,
                       std::vector<size_t>& chunkSizes) {
    const std::span<const EdgeTypeID> types = filter._types;
    const bool byType = !types.empty();
    const bool byLabel = filter._labels != nullptr;
    const LabelSetHandle labels = byLabel ? LabelSetHandle(*filter._labels) : LabelSetHandle();

    if (filter._direction == EdgeDirection::Both) {
        ASSERT_FALSE(byType || byLabel);
        GetEdgesChunkWriter writer(view, input);
        wireChunk(writer, chunk);
        fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
    } else if (filter._direction == EdgeDirection::Out) {
        if (byType && byLabel) {
            GetOutEdgesByTypeAndLabelChunkWriter writer(view, input, types, labels);
            wireChunk(writer, chunk);
            fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
        } else if (byType) {
            GetOutEdgesByTypeChunkWriter writer(view, input, types);
            wireChunk(writer, chunk);
            fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
        } else if (byLabel) {
            GetOutEdgesByLabelChunkWriter writer(view, input, labels);
            wireChunk(writer, chunk);
            fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
        } else {
            GetOutEdgesChunkWriter writer(view, input);
            wireChunk(writer, chunk);
            fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
        }
    } else {
        if (byType && byLabel) {
            GetInEdgesByTypeAndLabelChunkWriter writer(view, input, types, labels);
            wireChunk(writer, chunk);
            fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
        } else if (byType) {
            GetInEdgesByTypeChunkWriter writer(view, input, types);
            wireChunk(writer, chunk);
            fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
        } else if (byLabel) {
            GetInEdgesByLabelChunkWriter writer(view, input, labels);
            wireChunk(writer, chunk);
            fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
        } else {
            GetInEdgesChunkWriter writer(view, input);
            wireChunk(writer, chunk);
            fillUntilDone(writer, chunk, maxCount, rows, chunkSizes);
        }
    }
}

template <typename EdgeWalk>
void walkMatchingEdges(const GraphReader& reader, EdgeWalk& walk, const EdgeFilter& filter, std::vector<EdgeRow>& rows) {
    const std::vector<EdgeTypeID>& types = filter._types;

    for (; walk.isValid(); walk.next()) {
        const EdgeRecord& edge = walk.get();
        const bool typeMatches = types.empty() || std::ranges::find(types, edge._edgeTypeID) != types.end();
        if (!typeMatches) {
            continue;
        }

        if (filter._labels != nullptr) {
            const LabelSetHandle neighbourLabels = reader.getNodeLabelSet(edge._otherID);
            const bool labelsMatch = neighbourLabels.isValid() && neighbourLabels.hasAtLeastLabels(LabelSetHandle(*filter._labels));
            if (!labelsMatch) {
                continue;
            }
        }

        rows.push_back({edge._nodeID.getValue(), edge._edgeID.getValue(), edge._otherID.getValue(), edge._edgeTypeID.getValue()});
    }
}

// The rows the writers are checked against, from the per-edge walk the writers derive from. The
// input holds every node in order, so a row's index is its node's ID.
void collectWalkRows(const GraphReader& reader, const ColumnNodeIDs* input, const EdgeFilter& filter, std::vector<EdgeRow>& rows) {
    const GraphView view = reader.getView();

    if (filter._direction == EdgeDirection::Both) {
        GetEdgesIterator walk(view, input);
        walkMatchingEdges(reader, walk, filter, rows);
    } else if (filter._direction == EdgeDirection::Out) {
        GetOutEdgesIterator walk(view, input);
        walkMatchingEdges(reader, walk, filter, rows);
    } else {
        GetInEdgesIterator walk(view, input);
        walkMatchingEdges(reader, walk, filter, rows);
    }
}

}

class EdgeChunkWriterRowsTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void readFixture(const GraphReader& reader) {
        for (size_t id = 0; id < reader.getTotalNodesAllocated(); id++) {
            _input.push_back(NodeID {id});
        }

        const std::optional<EdgeTypeID> interestedIn = reader.getMetadata().edgeTypes().get("INTERESTED_IN");
        const std::optional<EdgeTypeID> knowsWell = reader.getMetadata().edgeTypes().get("KNOWS_WELL");
        const std::optional<LabelID> person = reader.getMetadata().labels().get("Person");
        const std::optional<LabelID> interest = reader.getMetadata().labels().get("Interest");
        ASSERT_TRUE(interestedIn && knowsWell && person && interest);

        _interestedIn = *interestedIn;
        _knowsWell = *knowsWell;
        _personLabel.set(*person);
        _interestLabel.set(*interest);
        _personAndInterestLabels.set(*person);
        _personAndInterestLabels.set(*interest);
    }

    void listFilters(std::vector<EdgeFilter>& filters) const {
        for (const EdgeDirection direction : {EdgeDirection::Out, EdgeDirection::In}) {
            filters.push_back({direction, {}, nullptr});
            filters.push_back({direction, {_interestedIn}, nullptr});
            filters.push_back({direction, {}, direction == EdgeDirection::Out ? &_interestLabel : &_personLabel});
            filters.push_back({direction, {_knowsWell}, &_personLabel});
        }

        filters.push_back({EdgeDirection::Both, {}, nullptr});
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    ColumnNodeIDs _input;
    EdgeTypeID _interestedIn;
    EdgeTypeID _knowsWell;
    LabelSet _personLabel;
    LabelSet _interestLabel;
    LabelSet _personAndInterestLabels;
};

TEST_F(EdgeChunkWriterRowsTest, rowsEqualTheEdgeWalkAtEveryBudget) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    readFixture(reader);
    ASSERT_FALSE(HasFatalFailure());

    std::vector<EdgeFilter> filters;
    listFilters(filters);

    for (const EdgeFilter& filter : filters) {
        std::vector<EdgeRow> expected;
        collectWalkRows(reader, &_input, filter, expected);
        ASSERT_FALSE(expected.empty());

        for (const size_t maxCount : {size_t {1}, size_t {2}, size_t {5}, ChunkConfig::CHUNK_SIZE}) {
            EdgeChunk chunk;
            std::vector<EdgeRow> rows;
            std::vector<size_t> chunkSizes;
            collectWriterRows(reader.getView(), &_input, filter, maxCount, chunk, rows, chunkSizes);
            ASSERT_FALSE(HasFatalFailure());

            EXPECT_EQ(rows, expected) << "budget " << maxCount;
            for (size_t chunkIndex = 0; chunkIndex + 1 < chunkSizes.size(); chunkIndex++) {
                EXPECT_EQ(chunkSizes[chunkIndex], maxCount) << "chunk " << chunkIndex << " of budget " << maxCount;
            }
        }
    }
}

TEST_F(EdgeChunkWriterRowsTest, aChunkTakesExactlyItsBudget) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    readFixture(reader);
    ASSERT_FALSE(HasFatalFailure());

    std::vector<EdgeFilter> filters;
    listFilters(filters);

    for (const EdgeFilter& filter : filters) {
        std::vector<EdgeRow> expected;
        collectWalkRows(reader, &_input, filter, expected);

        EdgeChunk chunk;
        std::vector<EdgeRow> rows;
        std::vector<size_t> chunkSizes;
        collectWriterRows(reader.getView(), &_input, filter, expected.size(), chunk, rows, chunkSizes);
        ASSERT_FALSE(HasFatalFailure());

        ASSERT_FALSE(chunkSizes.empty());
        EXPECT_EQ(chunkSizes.front(), expected.size());
        EXPECT_EQ(rows, expected);
    }
}

TEST_F(EdgeChunkWriterRowsTest, aBudgetOfZeroTakesNoRowsAndKeepsThePosition) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    readFixture(reader);
    ASSERT_FALSE(HasFatalFailure());

    const GraphView view = reader.getView();
    EdgeChunk chunk;
    chunk._indices.push_back(7);
    chunk._edgeIDs.push_back(EdgeID {7});
    chunk._neighbours.push_back(NodeID {7});
    chunk._types.push_back(EdgeTypeID {0});

    GetOutEdgesByTypeAndLabelChunkWriter writer(view, &_input, std::span<const EdgeTypeID> {&_knowsWell, 1}, LabelSetHandle(_personLabel));
    wireChunk(writer, chunk);

    writer.fill(0);
    EXPECT_EQ(chunk._indices.size(), 0u);
    EXPECT_EQ(chunk._edgeIDs.size(), 0u);
    EXPECT_EQ(chunk._neighbours.size(), 0u);
    EXPECT_EQ(chunk._types.size(), 0u);

    std::vector<EdgeRow> expected;
    collectWalkRows(reader, &_input, {EdgeDirection::Out, {_knowsWell}, &_personLabel}, expected);

    std::vector<EdgeRow> rows;
    std::vector<size_t> chunkSizes;
    fillUntilDone(writer, chunk, ChunkConfig::CHUNK_SIZE, rows, chunkSizes);
    EXPECT_EQ(rows, expected);

    GetInEdgesChunkWriter untypedWriter(view, &_input);
    wireChunk(untypedWriter, chunk);

    untypedWriter.fill(0);
    EXPECT_EQ(chunk._indices.size(), 0u);

    std::vector<EdgeRow> untypedExpected;
    collectWalkRows(reader, &_input, {EdgeDirection::In, {}, nullptr}, untypedExpected);

    std::vector<EdgeRow> untypedRows;
    std::vector<size_t> untypedChunkSizes;
    fillUntilDone(untypedWriter, chunk, ChunkConfig::CHUNK_SIZE, untypedRows, untypedChunkSizes);
    EXPECT_EQ(untypedRows, untypedExpected);
}

TEST_F(EdgeChunkWriterRowsTest, aLabelFilterRejectingEveryEdgeTakesNoRows) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    readFixture(reader);
    ASSERT_FALSE(HasFatalFailure());

    for (const EdgeDirection direction : {EdgeDirection::Out, EdgeDirection::In}) {
        for (const EdgeFilter& filter : {EdgeFilter {direction, {}, &_personAndInterestLabels},
                                         EdgeFilter {direction, {_interestedIn, _knowsWell}, &_personAndInterestLabels}}) {
            std::vector<EdgeRow> expected;
            collectWalkRows(reader, &_input, filter, expected);
            ASSERT_TRUE(expected.empty());

            EdgeChunk chunk;
            chunk._indices.push_back(3);
            chunk._edgeIDs.push_back(EdgeID {3});
            chunk._neighbours.push_back(NodeID {3});
            chunk._types.push_back(EdgeTypeID {0});

            std::vector<EdgeRow> rows;
            std::vector<size_t> chunkSizes;
            collectWriterRows(reader.getView(), &_input, filter, ChunkConfig::CHUNK_SIZE, chunk, rows, chunkSizes);
            ASSERT_FALSE(HasFatalFailure());

            EXPECT_TRUE(rows.empty());
            EXPECT_TRUE(std::ranges::all_of(chunkSizes, [](size_t size) { return size == 0; }));
        }
    }
}

TEST_F(EdgeChunkWriterRowsTest, writesOnlyTheColumnsWiredUp) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    readFixture(reader);
    ASSERT_FALSE(HasFatalFailure());

    std::vector<EdgeRow> expected;
    collectWalkRows(reader, &_input, {EdgeDirection::Out, {_interestedIn}, nullptr}, expected);

    ColumnVector<size_t> indices;
    GetOutEdgesByTypeChunkWriter writer(reader.getView(), &_input, std::span<const EdgeTypeID> {&_interestedIn, 1});
    writer.setIndices(&indices);

    std::vector<size_t> rowIndices;
    while (writer.isValid()) {
        writer.fill(4);
        ASSERT_LE(indices.size(), 4u);
        rowIndices.insert(rowIndices.end(), indices.begin(), indices.end());
    }

    std::vector<size_t> expectedIndices;
    for (const EdgeRow& row : expected) {
        expectedIndices.push_back(row._index);
    }

    EXPECT_EQ(rowIndices, expectedIndices);
}

TEST_F(EdgeChunkWriterRowsTest, takesAtMostAChunkOfRoomUnderABudgetBeyondTheEdges) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    readFixture(reader);
    ASSERT_FALSE(HasFatalFailure());

    std::vector<EdgeRow> allEdges;
    collectWalkRows(reader, &_input, {EdgeDirection::Both, {}, nullptr}, allEdges);
    const size_t largestRoom = std::max(ChunkConfig::CHUNK_SIZE, 2 * allEdges.size());

    std::vector<EdgeFilter> filters;
    listFilters(filters);

    for (const EdgeFilter& filter : filters) {
        std::vector<EdgeRow> expected;
        collectWalkRows(reader, &_input, filter, expected);

        for (const size_t maxCount : {std::numeric_limits<size_t>::max(), 1000 * allEdges.size()}) {
            EdgeChunk chunk;
            std::vector<EdgeRow> rows;
            std::vector<size_t> chunkSizes;
            collectWriterRows(reader.getView(), &_input, filter, maxCount, chunk, rows, chunkSizes);
            ASSERT_FALSE(HasFatalFailure());

            EXPECT_EQ(rows, expected) << "budget " << maxCount;
            EXPECT_LE(chunk._indices.capacity(), largestRoom) << "budget " << maxCount;
            EXPECT_LE(chunk._edgeIDs.capacity(), largestRoom) << "budget " << maxCount;
            EXPECT_LE(chunk._neighbours.capacity(), largestRoom) << "budget " << maxCount;
            EXPECT_LE(chunk._types.capacity(), largestRoom) << "budget " << maxCount;
        }
    }
}

TEST_F(EdgeChunkWriterRowsTest, growsTheRoomPastAChunkWhenTheBudgetAsks) {
    constexpr size_t TARGET_COUNT = 2 * ChunkConfig::CHUNK_SIZE;

    std::unique_ptr<Graph> graph = Graph::create();
    {
        GraphWriter writer(graph.get(), _jobSystem.get());
        const NodeID hub = writer.addNode({"Hub"});
        for (size_t target = 0; target < TARGET_COUNT; target++) {
            const NodeID node = target % 3 == 0 ? writer.addNode({"Other"}) : writer.addNode({"Leaf"});
            writer.addEdge(target % 5 == 0 ? "SKIPPED" : "KEPT", hub, node);
        }
        writer.submit();
    }

    const FrozenCommitTx transaction = graph->openTransaction();
    const GraphReader reader = transaction.readGraph();

    ColumnNodeIDs input;
    for (size_t id = 0; id < reader.getTotalNodesAllocated(); id++) {
        input.push_back(NodeID {id});
    }

    const std::optional<EdgeTypeID> kept = reader.getMetadata().edgeTypes().get("KEPT");
    const std::optional<LabelID> leaf = reader.getMetadata().labels().get("Leaf");
    const std::optional<LabelID> hub = reader.getMetadata().labels().get("Hub");
    ASSERT_TRUE(kept && leaf && hub);

    LabelSet leafLabels;
    leafLabels.set(*leaf);
    LabelSet hubLabels;
    hubLabels.set(*hub);

    const std::vector<EdgeFilter> filters {
        {EdgeDirection::Out, {*kept}, nullptr},
        {EdgeDirection::Out, {}, &leafLabels},
        {EdgeDirection::Out, {*kept}, &leafLabels},
        {EdgeDirection::In, {*kept}, nullptr},
        {EdgeDirection::In, {}, &hubLabels},
        {EdgeDirection::In, {*kept}, &hubLabels},
        {EdgeDirection::Out, {}, nullptr},
        {EdgeDirection::In, {}, nullptr},
        {EdgeDirection::Both, {}, nullptr},
    };

    for (const EdgeFilter& filter : filters) {
        std::vector<EdgeRow> expected;
        collectWalkRows(reader, &input, filter, expected);
        ASSERT_GT(expected.size(), ChunkConfig::CHUNK_SIZE);

        for (const size_t maxCount : {std::numeric_limits<size_t>::max(), ChunkConfig::CHUNK_SIZE + 1}) {
            EdgeChunk chunk;
            std::vector<EdgeRow> rows;
            std::vector<size_t> chunkSizes;
            collectWriterRows(reader.getView(), &input, filter, maxCount, chunk, rows, chunkSizes);
            ASSERT_FALSE(HasFatalFailure());

            EXPECT_EQ(rows, expected) << "budget " << maxCount;
            ASSERT_FALSE(chunkSizes.empty());
            EXPECT_GT(chunkSizes.front(), ChunkConfig::CHUNK_SIZE) << "budget " << maxCount;
            EXPECT_LE(chunk._indices.capacity(), std::max(ChunkConfig::CHUNK_SIZE, 2 * chunkSizes.front())) << "budget " << maxCount;
        }
    }
}
