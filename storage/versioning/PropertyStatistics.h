#pragma once

#include "datapart/DataPartSpan.h"
#include "versioning/PropertyCounts.h"

namespace db {

class PropertyStatistics {
public:
    PropertyStatistics();
    ~PropertyStatistics();

    void sum(DataPartSpan parts,
             const PropertyCounts& staleNodeProperties,
             const PropertyCounts& staleEdgeProperties);

    size_t countNodeValues(PropertyTypeID ptID) const { return _nodeValues.getCount(ptID); }
    size_t countEdgeValues(PropertyTypeID ptID) const { return _edgeValues.getCount(ptID); }

private:
    PropertyCounts _nodeValues;
    PropertyCounts _edgeValues;
};

}
