#include "GetInEdgesIterator.h"

#include <algorithm>

#include "indexers/EdgeIndexer.h"
#include "datapart/DataPart.h"
#include "ChunkConfig.h"
#include "ChunkWriterColumns.h"
#include "IteratorUtils.h"

namespace db {

GetInEdgesIterator::GetInEdgesIterator(const GraphView& view, const ColumnNodeIDs* inputNodeIDs)
    : Iterator(view),
    _inputNodeIDs(inputNodeIDs),
    _nodeIt(inputNodeIDs->cend())
{
    init();
}

GetInEdgesIterator::~GetInEdgesIterator() {
}

void GetInEdgesIterator::reset() {
    Iterator::reset();
    _nodeIt = _inputNodeIDs->cend();
    init();
}

void GetInEdgesIterator::init() {
    for (; _partIt.isNotEnd(); _partIt.next()) {
        _nodeIt = _inputNodeIDs->cbegin();

        const DataPart* part = _partIt.get();
        const EdgeIndexer& indexer = part->edgeIndexer();

        for (; _nodeIt != _inputNodeIDs->cend(); _nodeIt++) {
            const NodeID nodeID = *_nodeIt;
            _edges = indexer.getNodeInEdges(nodeID);

            if (!_edges.empty()) {
                _edgeIt = _edges.begin();
                return;
            }
        }
    }
}

void GetInEdgesIterator::next() {
    _edgeIt++;
    nextValid();
}

void GetInEdgesIterator::goToPart(size_t partIdx) {
    Iterator::reset();
    advancePartIterator(partIdx);
}

void GetInEdgesIterator::advancePartIterator(size_t n) {
    // Advance n dataparts forward
    for (size_t i = 0; i < n && _partIt.isNotEnd(); i++) {
        _partIt.next();
    }
    // If we have not reached the end, update the _node members
    if (_partIt.isNotEnd()) {
        _nodeIt = _inputNodeIDs->cbegin();
        const DataPart* part = _partIt.get();
        const NodeID nodeID = *_nodeIt;
        const EdgeIndexer& indexer = part->edgeIndexer();

        _edges = indexer.getNodeInEdges(nodeID);
        _edgeIt = _edges.begin();

        // This datapart might have no in edges for this NodeID. Advance again until we
        // are at a valid part.
        nextValid();
    }
}

void GetInEdgesIterator::nextValid() {
    while (_edgeIt == _edges.end()) {
        // No more edges for the current node -> next node
        _nodeIt++;

        while (_nodeIt == _inputNodeIDs->cend()) {
            // No more requested node in the current datapart.
            // -> Next datapart
            _nodeIt = _inputNodeIDs->cbegin();
            _partIt.next();
        }

        if (!_partIt.isNotEnd()) {
            return;
        }

        const DataPart* part = _partIt.get();
        const NodeID nodeID = *_nodeIt;
        const EdgeIndexer& indexer = part->edgeIndexer();

        _edges = indexer.getNodeInEdges(nodeID);
        _edgeIt = _edges.begin();
    }
}

GetInEdgesChunkWriter::GetInEdgesChunkWriter(const GraphView& view,
                                             const ColumnNodeIDs* inputNodeIDs)
    : GetInEdgesIterator(view, inputNodeIDs),
    _filter(view)
{
}

void GetInEdgesChunkWriter::filterTombstones() {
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

void GetInEdgesChunkWriter::fill(size_t maxCount) {
    size_t written = 0;
    static constexpr auto bools = generateArray<NColumns, NCombinations>();
    static constexpr auto masks = generateBitmasks<NColumns, NCombinations>();

    size_t room = std::min(maxCount, ChunkConfig::CHUNK_SIZE);
    size_t* indexValues = takeChunkRows(_indices, 0, room);
    EdgeID* edgeIDValues = takeChunkRows(_edgeIDs, 0, room);
    NodeID* sourceValues = takeChunkRows(_srcs, 0, room);
    EdgeTypeID* typeValues = takeChunkRows(_types, 0, room);

    const auto fill = [&]<std::array<bool, NColumns> conditions>() {
        while (isValid() && written < maxCount) {
            if (written == room) {
                room = std::min(maxCount, 2 * room);
                indexValues = takeChunkRows(_indices, written, room);
                edgeIDValues = takeChunkRows(_edgeIDs, written, room);
                sourceValues = takeChunkRows(_srcs, written, room);
                typeValues = takeChunkRows(_types, written, room);
            }

            const size_t avail = std::distance(_edgeIt, _edges.end());
            const size_t rangeSize = std::min(room - written, avail);

            const size_t index = std::distance(_inputNodeIDs->cbegin(), _nodeIt);
            std::fill_n(indexValues + written, rangeSize, index);

            if constexpr (conditions[0]) {
                std::generate(edgeIDValues + written,
                              edgeIDValues + written + rangeSize,
                              [edgeIt = this->_edgeIt]() mutable {
                                  const EdgeID id = edgeIt->_edgeID;
                                  ++edgeIt;
                                  return id;
                              });
            }
            if constexpr (conditions[1]) {
                std::generate(sourceValues + written,
                              sourceValues + written + rangeSize,
                              [edgeIt = this->_edgeIt]() mutable {
                                  const NodeID id = edgeIt->_otherID;
                                  ++edgeIt;
                                  return id;
                              });
            }
            if constexpr (conditions[2]) {
                std::generate(typeValues + written,
                              typeValues + written + rangeSize,
                              [edgeIt = this->_edgeIt]() mutable {
                                  const EdgeTypeID id = edgeIt->_edgeTypeID;
                                  ++edgeIt;
                                  return id;
                              });
            }

            written += rangeSize;
            _edgeIt += rangeSize;
            nextValid();
        };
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

}
