#include "GetOutEdgesByLabelIterator.h"

#include <iterator>

#include "columns/ColumnIDs.h"
#include "reader/GraphReader.h"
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
    size_t remainingToMax = maxCount;
    static constexpr auto bools = generateArray<NColumns, NCombinations>();
    static constexpr auto masks = generateBitmasks<NColumns, NCombinations>();

    // The filtered chunk is at most maxCount rows, so reserving once keeps the
    // per-edge push_back below from reallocating as it appends.
    _indices->clear();
    _indices->reserve(maxCount);

    if (_edgeIDs) {
        _edgeIDs->clear();
        _edgeIDs->reserve(maxCount);
    }
    if (_tgts) {
        _tgts->clear();
        _tgts->reserve(maxCount);
    }
    if (_types) {
        _types->clear();
        _types->reserve(maxCount);
    }

    const GraphReader reader(_view);

    // The edges kept here are the ones arriving at a label set, and the edge index is
    // keyed by the source's, so there is no run to walk: each edge of the span is kept on
    // its own target's labels, as GetOutEdgesByTypeChunkWriter keeps it on its own type.
    const auto fill = [&]<std::array<bool, NColumns> conditions>() {
        while (isValid() && remainingToMax > 0) {
            const size_t index = std::distance(_inputNodeIDs->cbegin(), _nodeIt);

            std::span<const EdgeRecord>::iterator edge = _edgeIt;
            const std::span<const EdgeRecord>::iterator edgesEnd = _edges.end();

            while (edge != edgesEnd && remainingToMax > 0) {
                const LabelSetHandle targetLabels = reader.getNodeLabelSet(edge->_otherID);

                if (targetLabels.isValid() && targetLabels.hasAtLeastLabels(_labelset)) {
                    _indices->push_back(index);

                    if constexpr (conditions[0]) {
                        _edgeIDs->push_back(edge->_edgeID);
                    }
                    if constexpr (conditions[1]) {
                        _tgts->push_back(edge->_otherID);
                    }
                    if constexpr (conditions[2]) {
                        _types->push_back(edge->_edgeTypeID);
                    }

                    remainingToMax--;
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

    // Base column is _edgeIDs: only need to check if there are edge tombstones
    if (_view.hasDeletedEdges()) {
        filterTombstones();
    }
}
