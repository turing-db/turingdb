#include "GetOutEdgesByLabelIterator.h"

#include <algorithm>
#include <iterator>

#include "columns/ColumnIDs.h"
#include "reader/GraphReader.h"
#include "ChunkConfig.h"
#include "ChunkWriterColumns.h"
#include "IteratorUtils.h"

using namespace db;

GetOutEdgesByLabelChunkWriter::GetOutEdgesByLabelChunkWriter(const GraphView& view,
                                                             const ColumnNodeIDs* inputNodeIDs,
                                                             const LabelSetHandle& labelset)
    : GetOutEdgesIterator(view, inputNodeIDs),
    _labelset(labelset),
    _filter(view)
{
}

void GetOutEdgesByLabelChunkWriter::filterTombstones() {
    // Base column of this ChunkWriter is _edgeIDs
    _filter.populateRanges(_edgeIDs);

    _filter.filter(_edgeIDs);
    _filter.filter(_indices);

    if (_tgts) {
        _filter.filter(_tgts);
    }
    if (_types) {
        _filter.filter(_types);
    }

    _filter.reset();
}

static constexpr size_t NColumns = 3;
static constexpr size_t NCombinations = 1 << NColumns;

void GetOutEdgesByLabelChunkWriter::fill(size_t maxCount) {
    size_t written = 0;
    static constexpr auto bools = generateArray<NColumns, NCombinations>();
    static constexpr auto masks = generateBitmasks<NColumns, NCombinations>();

    size_t room = std::min(maxCount, ChunkConfig::CHUNK_SIZE);
    size_t* indexValues = takeChunkRows(_indices, 0, room);
    EdgeID* edgeIDValues = takeChunkRows(_edgeIDs, 0, room);
    NodeID* targetValues = takeChunkRows(_tgts, 0, room);
    EdgeTypeID* typeValues = takeChunkRows(_types, 0, room);

    const GraphReader reader(_view);

    // The edges kept here are the ones arriving at a label set, and the edge index is
    // keyed by the source's, so there is no run to walk: each edge of the span is kept on
    // its own target's labels, as GetOutEdgesByTypeChunkWriter keeps it on its own type.
    const auto fill = [&]<std::array<bool, NColumns> conditions>() {
        while (isValid() && written < maxCount) {
            if (written == room) {
                room = std::min(maxCount, 2 * room);
                indexValues = takeChunkRows(_indices, written, room);
                edgeIDValues = takeChunkRows(_edgeIDs, written, room);
                targetValues = takeChunkRows(_tgts, written, room);
                typeValues = takeChunkRows(_types, written, room);
            }

            const size_t index = std::distance(_inputNodeIDs->cbegin(), _nodeIt);

            std::span<const EdgeRecord>::iterator edge = _edgeIt;
            const std::span<const EdgeRecord>::iterator edgesEnd = _edges.end();

            while (edge != edgesEnd && written < room) {
                const LabelSetHandle targetLabels = reader.getNodeLabelSet(edge->_otherID);

                if (targetLabels.isValid() && targetLabels.hasAtLeastLabels(_labelset)) {
                    indexValues[written] = index;

                    if constexpr (conditions[0]) {
                        edgeIDValues[written] = edge->_edgeID;
                    }
                    if constexpr (conditions[1]) {
                        targetValues[written] = edge->_otherID;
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

    switch (bitmask::create(_edgeIDs, _tgts, _types)) {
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
    keepChunkRows(_tgts, written);
    keepChunkRows(_types, written);

    // Base column is _edgeIDs: only need to check if there are edge tombstones
    if (_view.hasDeletedEdges()) {
        filterTombstones();
    }
}
