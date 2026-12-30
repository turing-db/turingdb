#pragma once

#include <stdint.h>

#include "datapart/DataPartSpan.h"
#include "metadata/LabelSetHandle.h"
#include "statistics/PropertySketches.h"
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
    size_t countNodeValues(const LabelSetHandle& labels, PropertyTypeID ptID) const;

    size_t estimateDistinctNodeValues(const LabelSetHandle& labels, PropertyTypeID ptID) const;
    size_t estimateDistinctEdgeValues(EdgeTypeID edgeType, PropertyTypeID ptID) const;
    size_t estimateDistinctEdgeValues(PropertyTypeID ptID) const;

    void getMostCommonNodeValues(const LabelSetHandle& labels, PropertyTypeID ptID, MostCommonValues& values) const;
    void getMostCommonEdgeValues(EdgeTypeID edgeType, PropertyTypeID ptID, MostCommonValues& values) const;
    void getMostCommonEdgeValues(PropertyTypeID ptID, MostCommonValues& values) const;

    size_t estimateNodesWithValue(const LabelSetHandle& labels, PropertyTypeID ptID, uint64_t valueHash) const;
    size_t estimateEdgesWithValue(EdgeTypeID edgeType, PropertyTypeID ptID, uint64_t valueHash) const;
    size_t estimateEdgesWithValue(PropertyTypeID ptID, uint64_t valueHash) const;

private:
    PropertyCounts _nodeValues;
    PropertyCounts _edgeValues;
    NodePropertySketches _nodeSketches;
    EdgePropertySketches _edgeSketches;
};

}
