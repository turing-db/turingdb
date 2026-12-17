#include "DistinctPropertyValues.h"

#include "datapart/DataPart.h"
#include "statistics/PropertySketches.h"

#include "HyperLogLog.h"

using namespace db;

size_t db::estimateDistinctNodeValues(DataPartSpan parts, const LabelSetHandle& labels, PropertyTypeID ptID) {
    HyperLogLog values;
    for (const WeakArc<DataPart>& part : parts) {
        const NodePropertySketches& sketches = part->nodePropertySketches();
        const auto propertyIt = sketches.find(ptID);
        if (propertyIt == sketches.end()) {
            continue;
        }

        const LabelSetSketches& labelSetSketches = propertyIt->second;
        for (auto labelSetIt = labelSetSketches.matchIterate(labels); labelSetIt.isValid(); labelSetIt.next()) {
            values.merge(labelSetIt.getValue());
        }
    }

    return values.getDistinct();
}

size_t db::estimateDistinctEdgeValues(DataPartSpan parts, EdgeTypeID edgeType, PropertyTypeID ptID) {
    HyperLogLog values;
    for (const WeakArc<DataPart>& part : parts) {
        const EdgePropertySketches& sketches = part->edgePropertySketches();
        const auto propertyIt = sketches.find(ptID);
        if (propertyIt == sketches.end()) {
            continue;
        }

        const EdgeTypeSketches& edgeTypeSketches = propertyIt->second;
        const auto edgeTypeIt = edgeTypeSketches.find(edgeType);
        if (edgeTypeIt != edgeTypeSketches.end()) {
            values.merge(edgeTypeIt->second);
        }
    }

    return values.getDistinct();
}

size_t db::estimateDistinctEdgeValues(DataPartSpan parts, PropertyTypeID ptID) {
    HyperLogLog values;
    for (const WeakArc<DataPart>& part : parts) {
        const EdgePropertySketches& sketches = part->edgePropertySketches();
        const auto propertyIt = sketches.find(ptID);
        if (propertyIt == sketches.end()) {
            continue;
        }

        for (const auto& [edgeType, sketch] : propertyIt->second) {
            values.merge(sketch);
        }
    }

    return values.getDistinct();
}
