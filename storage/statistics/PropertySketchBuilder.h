#pragma once

#include "datapart/DataPartSpan.h"
#include "indexers/PropertyIndexer.h"
#include "statistics/PropertySketches.h"

namespace db {

class EdgeContainer;
class PropertyContainer;

class PropertySketchBuilder {
public:
    static void sketchNodeProperty(const PropertyContainer& container,
                                   const LabelSetPropertyIndexer& indexer,
                                   LabelSetSketches& sketches);

    static void sketchEdgeProperty(const PropertyContainer& container,
                                   const EdgeContainer& edges,
                                   DataPartSpan earlierParts,
                                   EdgeTypeSketches& sketches);
};

}
