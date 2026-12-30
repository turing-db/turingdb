#include "CommitStatistics.h"

#include <algorithm>
#include <vector>

#include "datapart/DataPart.h"
#include "datapart/EdgeContainer.h"
#include "datapart/NodeContainer.h"
#include "versioning/Tombstones.h"

#include "BioAssert.h"

using namespace db;

namespace {

const DataPart& findPartHoldingEdge(DataPartSpan parts, EdgeID edgeID) {
    const auto firstEdgeOf = [](const WeakArc<DataPart>& part) {
        return part->getFirstEdgeID();
    };

    const auto after = std::ranges::upper_bound(parts, edgeID, std::less<EdgeID> {}, firstEdgeOf);
    bioassert(after != parts.begin(), "A deleted edge precedes every part");

    const DataPart& part = **std::prev(after);
    bioassert(part.hasEdge(edgeID), "No part holds a deleted edge");

    return part;
}

LabelSetHandle findNodeLabelSet(DataPartSpan parts, NodeID nodeID) {
    const auto firstNodeOf = [](const WeakArc<DataPart>& part) {
        return part->getFirstNodeID();
    };

    const auto after = std::ranges::upper_bound(parts, nodeID, std::less<NodeID> {}, firstNodeOf);
    bioassert(after != parts.begin(), "A node precedes every part");

    const DataPart& part = **std::prev(after);
    bioassert(part.hasNode(nodeID), "No part holds a node");

    return part.nodes().getNodeLabelSet(nodeID);
}

size_t sumMatchingCounts(const LabelSetIndexer<size_t>& counts, const LabelSetHandle& labels) {
    size_t sum = 0;
    for (auto labelSetIt = counts.matchIterate(labels); labelSetIt.isValid(); labelSetIt.next()) {
        sum += labelSetIt.getValue();
    }

    return sum;
}

}

CommitStatistics::CommitStatistics()
{
}

CommitStatistics::~CommitStatistics() {
}

size_t CommitStatistics::countNodes(DataPartSpan parts, const Tombstones& tombstones, const LabelSetHandle& labels) {
    std::scoped_lock lock(_mutex);
    sumNodeCountsIfStale(parts, tombstones);

    if (labels.empty()) {
        return _nodeTotal;
    }

    return sumMatchingCounts(_nodeCounts, labels);
}

size_t CommitStatistics::countOutEdges(DataPartSpan parts, const Tombstones& tombstones, const LabelSetHandle& labels) {
    std::scoped_lock lock(_mutex);
    sumEdgeStatisticsIfStale(parts, tombstones);

    return sumMatchingCounts(_outEdgeCounts, labels);
}

size_t CommitStatistics::countInEdges(DataPartSpan parts, const Tombstones& tombstones, const LabelSetHandle& labels) {
    std::scoped_lock lock(_mutex);
    sumEdgeStatisticsIfStale(parts, tombstones);

    return sumMatchingCounts(_inEdgeCounts, labels);
}

size_t CommitStatistics::countEdges(DataPartSpan parts,
                                   const Tombstones& tombstones,
                                   const LabelSetHandle& source,
                                   const LabelSetHandle& target) {
    std::scoped_lock lock(_mutex);
    sumEdgeStatisticsIfStale(parts, tombstones);

    return _edgeCounts.countEdges(source, target);
}

size_t CommitStatistics::countEdges(DataPartSpan parts,
                                   const Tombstones& tombstones,
                                   const LabelSetHandle& source,
                                   EdgeTypeID edgeType,
                                   const LabelSetHandle& target) {
    std::scoped_lock lock(_mutex);
    sumEdgeStatisticsIfStale(parts, tombstones);

    return _edgeCounts.countEdges(source, edgeType, target);
}

size_t CommitStatistics::sumDegreeProducts(DataPartSpan parts,
                                           const Tombstones& tombstones,
                                           const LabelSetHandle& labels,
                                           const DegreeSelection& first,
                                           const DegreeSelection& second) {
    std::scoped_lock lock(_mutex);
    sumEdgeStatisticsIfStale(parts, tombstones);

    return _degreeProducts.sumProducts(labels, first, second);
}

size_t CommitStatistics::countNodeProperties(DataPartSpan parts,
                                             const PropertyCounts& staleNodeProperties,
                                             const PropertyCounts& staleEdgeProperties,
                                             PropertyTypeID ptID) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.countNodeValues(ptID);
}

size_t CommitStatistics::countNodeProperties(DataPartSpan parts,
                                             const PropertyCounts& staleNodeProperties,
                                             const PropertyCounts& staleEdgeProperties,
                                             const LabelSetHandle& labels,
                                             PropertyTypeID ptID) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.countNodeValues(labels, ptID);
}

size_t CommitStatistics::countEdgeProperties(DataPartSpan parts,
                                             const PropertyCounts& staleNodeProperties,
                                             const PropertyCounts& staleEdgeProperties,
                                             PropertyTypeID ptID) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.countEdgeValues(ptID);
}

size_t CommitStatistics::estimateDistinctNodeValues(DataPartSpan parts,
                                                    const PropertyCounts& staleNodeProperties,
                                                    const PropertyCounts& staleEdgeProperties,
                                                    const LabelSetHandle& labels,
                                                    PropertyTypeID ptID) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.estimateDistinctNodeValues(labels, ptID);
}

size_t CommitStatistics::estimateDistinctEdgeValues(DataPartSpan parts,
                                                    const PropertyCounts& staleNodeProperties,
                                                    const PropertyCounts& staleEdgeProperties,
                                                    EdgeTypeID edgeType,
                                                    PropertyTypeID ptID) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.estimateDistinctEdgeValues(edgeType, ptID);
}

size_t CommitStatistics::estimateDistinctEdgeValues(DataPartSpan parts,
                                                    const PropertyCounts& staleNodeProperties,
                                                    const PropertyCounts& staleEdgeProperties,
                                                    PropertyTypeID ptID) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.estimateDistinctEdgeValues(ptID);
}

void CommitStatistics::getMostCommonNodeValues(DataPartSpan parts,
                                               const PropertyCounts& staleNodeProperties,
                                               const PropertyCounts& staleEdgeProperties,
                                               const LabelSetHandle& labels,
                                               PropertyTypeID ptID,
                                               MostCommonValues& values) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    _propertyStatistics.getMostCommonNodeValues(labels, ptID, values);
}

void CommitStatistics::getMostCommonEdgeValues(DataPartSpan parts,
                                               const PropertyCounts& staleNodeProperties,
                                               const PropertyCounts& staleEdgeProperties,
                                               EdgeTypeID edgeType,
                                               PropertyTypeID ptID,
                                               MostCommonValues& values) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    _propertyStatistics.getMostCommonEdgeValues(edgeType, ptID, values);
}

void CommitStatistics::getMostCommonEdgeValues(DataPartSpan parts,
                                               const PropertyCounts& staleNodeProperties,
                                               const PropertyCounts& staleEdgeProperties,
                                               PropertyTypeID ptID,
                                               MostCommonValues& values) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    _propertyStatistics.getMostCommonEdgeValues(ptID, values);
}

size_t CommitStatistics::estimateNodesWithValue(DataPartSpan parts,
                                                const PropertyCounts& staleNodeProperties,
                                                const PropertyCounts& staleEdgeProperties,
                                                const LabelSetHandle& labels,
                                                PropertyTypeID ptID,
                                                uint64_t valueHash) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.estimateNodesWithValue(labels, ptID, valueHash);
}

size_t CommitStatistics::estimateEdgesWithValue(DataPartSpan parts,
                                                const PropertyCounts& staleNodeProperties,
                                                const PropertyCounts& staleEdgeProperties,
                                                EdgeTypeID edgeType,
                                                PropertyTypeID ptID,
                                                uint64_t valueHash) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.estimateEdgesWithValue(edgeType, ptID, valueHash);
}

size_t CommitStatistics::estimateEdgesWithValue(DataPartSpan parts,
                                                const PropertyCounts& staleNodeProperties,
                                                const PropertyCounts& staleEdgeProperties,
                                                PropertyTypeID ptID,
                                                uint64_t valueHash) {
    std::scoped_lock lock(_mutex);
    sumPropertyStatisticsIfStale(parts, staleNodeProperties, staleEdgeProperties);

    return _propertyStatistics.estimateEdgesWithValue(ptID, valueHash);
}

void CommitStatistics::getCounts(DataPartSpan parts, const Tombstones& tombstones, CommitStatisticsCounts& counts) {
    std::scoped_lock lock(_mutex);
    sumNodeCountsIfStale(parts, tombstones);
    sumEdgeStatisticsIfStale(parts, tombstones);

    counts._nodeCounts.clear();
    for (const auto& [labelSet, count] : _nodeCounts) {
        if (count != 0) {
            counts._nodeCounts.push_back(LabelSetCount {._labelSet = labelSet, ._count = count});
        }
    }

    const std::span<const EdgeCount> edgeCounts = _edgeCounts.getCounts();
    counts._edgeCounts.assign(edgeCounts.begin(), edgeCounts.end());

    _degreeProducts.getProducts(counts._degreeProducts);
}

void CommitStatistics::load(const CommitStatisticsCounts& counts) {
    std::scoped_lock lock(_mutex);

    _nodeCounts.clear();
    for (const LabelSetCount& count : counts._nodeCounts) {
        _nodeCounts[count._labelSet] += count._count;
    }

    _edgeCounts.assign(counts._edgeCounts);
    DegreeProducts summedProducts;
    summedProducts.assign(counts._degreeProducts);
    _degreeProducts.build(summedProducts.getProducts());

    sumEndpointCounts();
    sumNodeTotal();

    _nodeCountsDatapartCount = 0;
    _deletedNodeCount = 0;
    _areNodeCountsSummed = true;
    _edgeStatisticsDatapartCount = 0;
    _deletedEdgeCount = 0;
    _areEdgeStatisticsSummed = true;
}

void CommitStatistics::reset() {
    std::scoped_lock lock(_mutex);

    _areNodeCountsSummed = false;
    _areEdgeStatisticsSummed = false;
    _arePropertyStatisticsSummed = false;
}

void CommitStatistics::resetPropertyStatistics() {
    std::scoped_lock lock(_mutex);

    _arePropertyStatisticsSummed = false;
}

void CommitStatistics::sumNodeCountsIfStale(DataPartSpan parts, const Tombstones& tombstones) {
    const size_t deletedNodeCount = tombstones.numNodes();
    const bool isCurrent = _areNodeCountsSummed
                        && _nodeCountsDatapartCount == parts.size()
                        && _deletedNodeCount == deletedNodeCount;
    if (isCurrent) {
        return;
    }

    _nodeCounts.clear();
    for (const WeakArc<DataPart>& part : parts) {
        const NodeContainer& nodes = part->nodes();
        for (const auto& [labelSet, range] : nodes.getLabelSetIndexer()) {
            _nodeCounts[labelSet] += range._count;
        }
    }

    for (const NodeID nodeID : tombstones.nodeTombstones()) {
        size_t& count = _nodeCounts[findNodeLabelSet(parts, nodeID)];
        bioassert(count != 0, "Subtracting a node the counts do not hold");

        count--;
    }

    sumNodeTotal();

    _nodeCountsDatapartCount = parts.size();
    _deletedNodeCount = deletedNodeCount;
    _areNodeCountsSummed = true;
}

void CommitStatistics::sumEdgeStatisticsIfStale(DataPartSpan parts, const Tombstones& tombstones) {
    const size_t deletedEdgeCount = tombstones.numEdges();
    const bool isCurrent = _areEdgeStatisticsSummed
                        && _edgeStatisticsDatapartCount == parts.size()
                        && _deletedEdgeCount == deletedEdgeCount;
    if (isCurrent) {
        return;
    }

    std::vector<EdgeCount> counts;
    std::vector<DegreeProduct> products;
    for (const WeakArc<DataPart>& part : parts) {
        const std::span<const EdgeCount> partCounts = part->edgeCounts().getCounts();
        const std::span<const DegreeProduct> partProducts = part->degreeProducts().getProducts();
        counts.insert(counts.end(), partCounts.begin(), partCounts.end());
        products.insert(products.end(), partProducts.begin(), partProducts.end());
    }

    _edgeCounts.assign(counts);

    DegreeProducts summedProducts;
    summedProducts.assign(products);
    _degreeProducts.build(summedProducts.getProducts());

    std::vector<EdgeCount> deleted;
    for (const EdgeID edgeID : tombstones.edgeTombstones()) {
        const DataPart& part = findPartHoldingEdge(parts, edgeID);
        const EdgeRecord& edge = part.edges().get(edgeID);

        deleted.push_back(EdgeCount {._edgeTypeID = edge._edgeTypeID,
                                     ._sourceLabelSet = findNodeLabelSet(parts, edge._nodeID),
                                     ._targetLabelSet = findNodeLabelSet(parts, edge._otherID),
                                     ._count = 1});
    }

    _edgeCounts.subtract(deleted);

    sumEndpointCounts();

    _edgeStatisticsDatapartCount = parts.size();
    _deletedEdgeCount = deletedEdgeCount;
    _areEdgeStatisticsSummed = true;
}

void CommitStatistics::sumNodeTotal() {
    _nodeTotal = 0;
    for (const auto& [labelSet, count] : _nodeCounts) {
        _nodeTotal += count;
    }
}

void CommitStatistics::sumEndpointCounts() {
    _outEdgeCounts.clear();
    _inEdgeCounts.clear();
    for (const EdgeCount& count : _edgeCounts.getCounts()) {
        _outEdgeCounts[count._sourceLabelSet] += count._count;
        _inEdgeCounts[count._targetLabelSet] += count._count;
    }
}

void CommitStatistics::sumPropertyStatisticsIfStale(DataPartSpan parts,
                                                    const PropertyCounts& staleNodeProperties,
                                                    const PropertyCounts& staleEdgeProperties) {
    const bool isCurrent = _arePropertyStatisticsSummed
                        && _propertyStatisticsDatapartCount == parts.size();
    if (isCurrent) {
        return;
    }

    _propertyStatistics.sum(parts, staleNodeProperties, staleEdgeProperties);

    _propertyStatisticsDatapartCount = parts.size();
    _arePropertyStatisticsSummed = true;
}
