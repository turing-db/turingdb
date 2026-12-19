#include "GetInEdgesByLabelIterator.h"

#include <algorithm>
#include <iterator>

#include "columns/ColumnIDs.h"
#include "reader/GraphReader.h"
#include "ChunkConfig.h"
#include "ChunkWriterColumns.h"
#include "IteratorUtils.h"

using namespace db;

GetInEdgesByLabelChunkWriter::GetInEdgesByLabelChunkWriter(const GraphView& view,
                                                           const ColumnNodeIDs* inputNodeIDs,
                                                           const LabelSetHandle& labelset)
    : GetInEdgesIterator(view, inputNodeIDs),
    _labelset(labelset),
    _filter(view)
{
}

void GetInEdgesByLabelChunkWriter::filterTombstones() {
    // Base column of this ChunkWriter is _edgeIDs
    _filter.populateRanges(_edgeIDs);

    _filter.filter(_indices);
    _filter.filter(_edgeIDs);

    if (_srcs) {
        _filter.filter(_srcs);
    }
    if (_types) {
        _filter.filter(_types);
    }

    _filter.reset();
}

static constexpr size_t NColumns = 3;
static constexpr size_t NCombinations = 1 << NColumns;

void GetInEdgesByLabelChunkWriter::fill(size_t maxCount) {
    size_t written = 0;
    static constexpr auto bools = generateArray<NColumns, NCombinations>();
    static constexpr auto masks = generateBitmasks<NColumns, NCombinations>();

    size_t room = std::min(maxCount, ChunkConfig::CHUNK_SIZE);
    size_t* indexValues = takeChunkRows(_indices, 0, room);
    EdgeID* edgeIDValues = takeChunkRows(_edgeIDs, 0, room);
    NodeID* sourceValues = takeChunkRows(_srcs, 0, room);
    EdgeTypeID* typeValues = takeChunkRows(_types, 0, room);

    const GraphReader reader(_view);

    // The mirror of GetOutEdgesByLabelChunkWriter::fill: for an in-edge the neighbour
    // (_otherID) is the source, so that is the end whose label set keeps the edge.
    const auto fill = [&]<std::array<bool, NColumns> conditions>() {
        while (isValid() && written < maxCount) {
            if (written == room) {
                room = std::min(maxCount, 2 * room);
                indexValues = takeChunkRows(_indices, written, room);
                edgeIDValues = takeChunkRows(_edgeIDs, written, room);
                sourceValues = takeChunkRows(_srcs, written, room);
                typeValues = takeChunkRows(_types, written, room);
            }

            const size_t index = std::distance(_inputNodeIDs->cbegin(), _nodeIt);

            std::span<const EdgeRecord>::iterator edge = _edgeIt;
            const std::span<const EdgeRecord>::iterator edgesEnd = _edges.end();

            while (edge != edgesEnd && written < room) {
                const LabelSetHandle sourceLabels = reader.getNodeLabelSet(edge->_otherID);

                if (sourceLabels.isValid() && sourceLabels.hasAtLeastLabels(_labelset)) {
                    indexValues[written] = index;

                    if constexpr (conditions[0]) {
                        edgeIDValues[written] = edge->_edgeID;
                    }
                    if constexpr (conditions[1]) {
                        sourceValues[written] = edge->_otherID;
                    }
                    if constexpr (conditions[2]) {
                        typeValues[written] = edge->_edgeTypeID;
                    }

                    written++;
                }

                edge++;
            }

            _edgeIt = edge;

            // Span exhausted: advance to the next node (or datapart) that has
            // edges. Otherwise we stopped mid-span on the row budget, so _edgeIt
            // stays put and the next fill() resumes from the same edge.
            if (_edgeIt == _edges.end()) {
                nextValid();
            }
        }
    };

    switch (bitmask::create(_edgeIDs, _srcs, _types)) {
        CASE(0);
        CASE(1);
        CASE(2);
        CASE(3);
        CASE(4);
        CASE(5);
        CASE(6);
        CASE(7);
    }

    keepChunkRows(_indices, written);
    keepChunkRows(_edgeIDs, written);
    keepChunkRows(_srcs, written);
    keepChunkRows(_types, written);

    if (_view.hasDeletedEdges()) {
        filterTombstones();
    }
}
