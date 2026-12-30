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

void mergeSketch(const PropertySketch& sketch, PropertySketch& merged) {
    merged._distinctValues.merge(sketch._distinctValues);
    merged._mostCommonValues.merge(sketch._mostCommonValues);
}

void mergeNodeSketches(const NodePropertySketches& partSketches, NodePropertySketches& sketches) {
    for (const auto& [ptID, labelSetSketches] : partSketches) {
        LabelSetSketches& merged = sketches[ptID];
        for (const auto& [labelSet, sketch] : labelSetSketches) {
            mergeSketch(sketch, merged[labelSet]);
        }
    }
}

void mergeEdgeSketches(const EdgePropertySketches& partSketches, EdgePropertySketches& sketches) {
    for (const auto& [ptID, edgeTypeSketches] : partSketches) {
        EdgeTypeSketches& merged = sketches[ptID];
        for (const auto& [edgeType, sketch] : edgeTypeSketches) {
            mergeSketch(sketch, merged[edgeType]);
        }
    }
}

void keepMostCommonNodeValues(NodePropertySketches& sketches) {
    for (auto& [ptID, labelSetSketches] : sketches) {
        for (auto& [labelSet, sketch] : labelSetSketches) {
            sketch._mostCommonValues.keepMostCommon(MostCommonValues::KEPT_COUNT, 1);
        }
    }
}

void keepMostCommonEdgeValues(EdgePropertySketches& sketches) {
    for (auto& [ptID, edgeTypeSketches] : sketches) {
        for (auto& [edgeType, sketch] : edgeTypeSketches) {
            sketch._mostCommonValues.keepMostCommon(MostCommonValues::KEPT_COUNT, 1);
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

    keepMostCommonNodeValues(_nodeSketches);
    keepMostCommonEdgeValues(_edgeSketches);

    _nodeValues.subtract(staleNodeProperties);
    _edgeValues.subtract(staleEdgeProperties);
}

size_t PropertyStatistics::countNodeValues(const LabelSetHandle& labels, PropertyTypeID ptID) const {
    const auto propertyIt = _nodeSketches.find(ptID);
    if (propertyIt == _nodeSketches.end()) {
        return 0;
    }

    size_t values = 0;
    const LabelSetSketches& labelSetSketches = propertyIt->second;
    for (auto labelSetIt = labelSetSketches.matchIterate(labels); labelSetIt.isValid(); labelSetIt.next()) {
        values += labelSetIt.getValue()._mostCommonValues.getTotal();
    }

    return std::min(values, _nodeValues.getCount(ptID));
}

size_t PropertyStatistics::estimateDistinctNodeValues(const LabelSetHandle& labels, PropertyTypeID ptID) const {
    const auto propertyIt = _nodeSketches.find(ptID);
    if (propertyIt == _nodeSketches.end()) {
        return 0;
    }

    HyperLogLog values;
    const LabelSetSketches& labelSetSketches = propertyIt->second;
    for (auto labelSetIt = labelSetSketches.matchIterate(labels); labelSetIt.isValid(); labelSetIt.next()) {
        values.merge(labelSetIt.getValue()._distinctValues);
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

    return std::min(edgeTypeIt->second._distinctValues.getDistinct(), _edgeValues.getCount(ptID));
}

size_t PropertyStatistics::estimateDistinctEdgeValues(PropertyTypeID ptID) const {
    const auto propertyIt = _edgeSketches.find(ptID);
    if (propertyIt == _edgeSketches.end()) {
        return 0;
    }

    HyperLogLog values;
    for (const auto& [edgeType, sketch] : propertyIt->second) {
        values.merge(sketch._distinctValues);
    }

    return std::min(values.getDistinct(), _edgeValues.getCount(ptID));
}

void PropertyStatistics::getMostCommonNodeValues(const LabelSetHandle& labels,
                                                 PropertyTypeID ptID,
                                                 MostCommonValues& values) const {
    values.clear();

    const auto propertyIt = _nodeSketches.find(ptID);
    if (propertyIt == _nodeSketches.end()) {
        return;
    }

    const LabelSetSketches& labelSetSketches = propertyIt->second;
    for (auto labelSetIt = labelSetSketches.matchIterate(labels); labelSetIt.isValid(); labelSetIt.next()) {
        values.merge(labelSetIt.getValue()._mostCommonValues);
    }

    values.keepMostCommon(MostCommonValues::KEPT_COUNT, 1);
}

void PropertyStatistics::getMostCommonEdgeValues(EdgeTypeID edgeType,
                                                 PropertyTypeID ptID,
                                                 MostCommonValues& values) const {
    values.clear();

    const auto propertyIt = _edgeSketches.find(ptID);
    if (propertyIt == _edgeSketches.end()) {
        return;
    }

    const EdgeTypeSketches& edgeTypeSketches = propertyIt->second;
    const auto edgeTypeIt = edgeTypeSketches.find(edgeType);
    if (edgeTypeIt != edgeTypeSketches.end()) {
        values.merge(edgeTypeIt->second._mostCommonValues);
    }
}

void PropertyStatistics::getMostCommonEdgeValues(PropertyTypeID ptID, MostCommonValues& values) const {
    values.clear();

    const auto propertyIt = _edgeSketches.find(ptID);
    if (propertyIt == _edgeSketches.end()) {
        return;
    }

    for (const auto& [edgeType, sketch] : propertyIt->second) {
        values.merge(sketch._mostCommonValues);
    }

    values.keepMostCommon(MostCommonValues::KEPT_COUNT, 1);
}

size_t PropertyStatistics::estimateNodesWithValue(const LabelSetHandle& labels,
                                                  PropertyTypeID ptID,
                                                  uint64_t valueHash) const {
    const auto propertyIt = _nodeSketches.find(ptID);
    if (propertyIt == _nodeSketches.end()) {
        return 0;
    }

    PropertySketch sketch;
    const LabelSetSketches& labelSetSketches = propertyIt->second;
    for (auto labelSetIt = labelSetSketches.matchIterate(labels); labelSetIt.isValid(); labelSetIt.next()) {
        mergeSketch(labelSetIt.getValue(), sketch);
    }

    return std::min(sketch.estimateCount(valueHash), _nodeValues.getCount(ptID));
}

size_t PropertyStatistics::estimateEdgesWithValue(EdgeTypeID edgeType,
                                                  PropertyTypeID ptID,
                                                  uint64_t valueHash) const {
    const auto propertyIt = _edgeSketches.find(ptID);
    if (propertyIt == _edgeSketches.end()) {
        return 0;
    }

    const EdgeTypeSketches& edgeTypeSketches = propertyIt->second;
    const auto edgeTypeIt = edgeTypeSketches.find(edgeType);
    if (edgeTypeIt == edgeTypeSketches.end()) {
        return 0;
    }

    return std::min(edgeTypeIt->second.estimateCount(valueHash), _edgeValues.getCount(ptID));
}

size_t PropertyStatistics::estimateEdgesWithValue(PropertyTypeID ptID, uint64_t valueHash) const {
    const auto propertyIt = _edgeSketches.find(ptID);
    if (propertyIt == _edgeSketches.end()) {
        return 0;
    }

    PropertySketch sketch;
    for (const auto& [edgeType, edgeTypeSketch] : propertyIt->second) {
        mergeSketch(edgeTypeSketch, sketch);
    }

    return std::min(sketch.estimateCount(valueHash), _edgeValues.getCount(ptID));
}
