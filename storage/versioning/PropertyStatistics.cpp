#include "PropertyStatistics.h"

#include <algorithm>

#include "datapart/DataPart.h"
#include "properties/PropertyManager.h"

#include "HyperLogLog.h"

using namespace db;

namespace {

void addContainerSizes(const PropertyManager& properties, PropertyCounts& counts) {
    for (const auto& [ptID, container] : properties) {
        counts.add(ptID, container->size());
    }
}

void mergeNodeSketches(const NodePropertySketches& partSketches, NodePropertySketches& sketches) {
    for (const auto& [ptID, labelSetSketches] : partSketches) {
        LabelSetSketches& merged = sketches[ptID];
        for (const auto& [labelSet, sketch] : labelSetSketches) {
            merged[labelSet].merge(sketch);
        }
    }
}

void mergeEdgeSketches(const EdgePropertySketches& partSketches, EdgePropertySketches& sketches) {
    for (const auto& [ptID, edgeTypeSketches] : partSketches) {
        EdgeTypeSketches& merged = sketches[ptID];
        for (const auto& [edgeType, sketch] : edgeTypeSketches) {
            merged[edgeType].merge(sketch);
        }
    }
}

}

PropertyStatistics::PropertyStatistics()
{
}

PropertyStatistics::~PropertyStatistics() {
}

void PropertyStatistics::sum(DataPartSpan parts,
                             const PropertyCounts& staleNodeProperties,
                             const PropertyCounts& staleEdgeProperties) {
    _nodeValues.clear();
    _edgeValues.clear();
    _nodeSketches.clear();
    _edgeSketches.clear();

    for (const WeakArc<DataPart>& part : parts) {
        addContainerSizes(part->nodeProperties(), _nodeValues);
        addContainerSizes(part->edgeProperties(), _edgeValues);
        mergeNodeSketches(part->nodePropertySketches(), _nodeSketches);
        mergeEdgeSketches(part->edgePropertySketches(), _edgeSketches);
    }

    _nodeValues.subtract(staleNodeProperties);
    _edgeValues.subtract(staleEdgeProperties);
}

size_t PropertyStatistics::estimateDistinctNodeValues(const LabelSetHandle& labels, PropertyTypeID ptID) const {
    const auto propertyIt = _nodeSketches.find(ptID);
    if (propertyIt == _nodeSketches.end()) {
        return 0;
    }

    HyperLogLog values;
    const LabelSetSketches& labelSetSketches = propertyIt->second;
    for (auto labelSetIt = labelSetSketches.matchIterate(labels); labelSetIt.isValid(); labelSetIt.next()) {
        values.merge(labelSetIt.getValue());
    }

    return std::min(values.getDistinct(), _nodeValues.getCount(ptID));
}

size_t PropertyStatistics::estimateDistinctEdgeValues(EdgeTypeID edgeType, PropertyTypeID ptID) const {
    const auto propertyIt = _edgeSketches.find(ptID);
    if (propertyIt == _edgeSketches.end()) {
        return 0;
    }

    const EdgeTypeSketches& edgeTypeSketches = propertyIt->second;
    const auto edgeTypeIt = edgeTypeSketches.find(edgeType);
    if (edgeTypeIt == edgeTypeSketches.end()) {
        return 0;
    }

    return std::min(edgeTypeIt->second.getDistinct(), _edgeValues.getCount(ptID));
}

size_t PropertyStatistics::estimateDistinctEdgeValues(PropertyTypeID ptID) const {
    const auto propertyIt = _edgeSketches.find(ptID);
    if (propertyIt == _edgeSketches.end()) {
        return 0;
    }

    HyperLogLog values;
    for (const auto& [edgeType, sketch] : propertyIt->second) {
        values.merge(sketch);
    }

    return std::min(values.getDistinct(), _edgeValues.getCount(ptID));
}
