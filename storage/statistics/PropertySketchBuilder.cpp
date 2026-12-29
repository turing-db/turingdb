#include "PropertySketchBuilder.h"

#include <algorithm>
#include <functional>

#include "datapart/DataPart.h"
#include "datapart/EdgeContainer.h"
#include "datapart/EdgeRecord.h"
#include "properties/PropertyContainer.h"
#include "statistics/DistinctValueHash.h"

#include "BioAssert.h"

using namespace db;

namespace {

const EdgeRecord& findEarlierEdge(DataPartSpan earlierParts, EdgeID edgeID) {
    const auto firstEdgeOf = [](const WeakArc<DataPart>& part) {
        return part->getFirstEdgeID();
    };

    const auto after = std::ranges::upper_bound(earlierParts, edgeID, std::less<EdgeID> {}, firstEdgeOf);
    bioassert(after != earlierParts.begin(), "A part holds a property of an edge that precedes every earlier part");

    const DataPart& owner = **(after - 1);
    bioassert(owner.hasEdge(edgeID), "A part holds a property of an edge that no earlier part holds");

    return owner.edges().get(edgeID);
}

}

void PropertySketchBuilder::sketchNodeProperty(const PropertyContainer& container,
                                               const LabelSetPropertyIndexer& indexer,
                                               LabelSetSketches& sketches) {
    for (const auto& [labelset, ranges] : indexer) {
        PropertySketch& sketch = sketches[labelset];

        for (const PropertyRange& range : ranges) {
            for (size_t offset = range._offset; offset < range._offset + range._count; offset++) {
                sketch.insertHash(hashDistinctValueAt(container, offset));
            }
        }

        sketch.keepMostCommonValues();
    }
}

void PropertySketchBuilder::sketchEdgeProperty(const PropertyContainer& container,
                                               const EdgeContainer& edges,
                                               DataPartSpan earlierParts,
                                               EdgeTypeSketches& sketches) {
    const EdgeID firstEdgeID = edges.getFirstEdgeID();
    const PropertyContainer::IDs& edgeIDs = container.ids();

    for (size_t offset = 0; offset < edgeIDs.size(); offset++) {
        const EdgeID edgeID {edgeIDs[offset].getValue()};
        const EdgeRecord& edge = edgeID >= firstEdgeID
                               ? edges.get(edgeID)
                               : findEarlierEdge(earlierParts, edgeID);

        sketches[edge._edgeTypeID].insertHash(hashDistinctValueAt(container, offset));
    }

    for (auto& [edgeType, sketch] : sketches) {
        sketch.keepMostCommonValues();
    }
}
