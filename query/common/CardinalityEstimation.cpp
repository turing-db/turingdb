#include "CardinalityEstimation.h"

#include "versioning/CommitStatistics.h"

using namespace db;

CardinalityEstimation::CardinalityEstimation(GraphView graphView)
    : _graphView(graphView)
{
}

CardinalityEstimation::CardinalityEstimation(GraphView graphView, const CardinalityOverrides& overrides)
    : _graphView(graphView),
    _overrides(&overrides)
{
}

bool CardinalityEstimation::findNodeOverride(const LabelSet& labels, size_t& count) const {
    if (!_overrides) {
        return false;
    }

    return _overrides->findNodeCount(labels, count);
}

bool CardinalityEstimation::findEdgeOverride(const LabelSet& source,
                                             std::optional<EdgeTypeID> edgeType,
                                             const LabelSet& target,
                                             size_t& count) const {
    if (!_overrides) {
        return false;
    }

    return _overrides->findEdgeCount({source, edgeType, target}, count);
}

bool CardinalityEstimation::findDegreeProductsOverride(const LabelSet& labels,
                                                       const DegreeSelection& first,
                                                       const DegreeSelection& second,
                                                       size_t& sum) const {
    if (!_overrides) {
        return false;
    }

    return _overrides->findDegreeProducts(labels, first, second, sum);
}

size_t CardinalityEstimation::estimateNodeCount(const LabelSet& labelset) const {
    size_t count = 0;
    if (findNodeOverride(labelset, count)) {
        return count;
    }

    CommitStatistics& statistics = _graphView.statistics();

    return statistics.countNodes(_graphView.dataparts(), _graphView.tombstones(), labelset.handle());
}

size_t CardinalityEstimation::estimateEdgeCount() const {
    return estimateEdgeCount(LabelSet {}, LabelSet {});
}

size_t CardinalityEstimation::estimateEdgeCount(const LabelSet& source, const LabelSet& target) const {
    size_t count = 0;
    if (findEdgeOverride(source, std::nullopt, target, count)) {
        return count;
    }

    CommitStatistics& statistics = _graphView.statistics();

    return statistics.countEdges(_graphView.dataparts(), _graphView.tombstones(), source.handle(), target.handle());
}

size_t CardinalityEstimation::estimateEdgeCount(const LabelSet& source, EdgeTypeID edgeType, const LabelSet& target) const {
    size_t count = 0;
    if (findEdgeOverride(source, edgeType, target, count)) {
        return count;
    }

    CommitStatistics& statistics = _graphView.statistics();

    return statistics.countEdges(_graphView.dataparts(), _graphView.tombstones(), source.handle(), edgeType, target.handle());
}

size_t CardinalityEstimation::estimateDegreeProducts(const LabelSet& labels,
                                                     const DegreeSelection& first,
                                                     const DegreeSelection& second) const {
    size_t sum = 0;
    if (findDegreeProductsOverride(labels, first, second, sum)) {
        return sum;
    }

    CommitStatistics& statistics = _graphView.statistics();

    return statistics.sumDegreeProducts(_graphView.dataparts(), _graphView.tombstones(), labels.handle(), first, second);
}

size_t CardinalityEstimation::estimateOutEdgeCount(const LabelSet& labelset) const {
    size_t count = 0;
    if (_overrides && _overrides->findOutIndexedEdgeCount(labelset, count)) {
        return count;
    }

    CommitStatistics& statistics = _graphView.statistics();

    return statistics.countOutEdges(_graphView.dataparts(), _graphView.tombstones(), labelset.handle());
}

size_t CardinalityEstimation::estimateInEdgeCount(const LabelSet& labelset) const {
    size_t count = 0;
    if (_overrides && _overrides->findInIndexedEdgeCount(labelset, count)) {
        return count;
    }

    CommitStatistics& statistics = _graphView.statistics();

    return statistics.countInEdges(_graphView.dataparts(), _graphView.tombstones(), labelset.handle());
}

bool CardinalityEstimation::isOverridden(const LabelSet& labels) const {
    return _overrides && _overrides->namesLabelSet(labels);
}

bool CardinalityEstimation::isDegreeProductsOverridden(const LabelSet& labels,
                                                       const DegreeSelection& first,
                                                       const DegreeSelection& second) const {
    size_t sum = 0;

    return findDegreeProductsOverride(labels, first, second, sum);
}

size_t CardinalityEstimation::estimateDistinctNodeValues(const LabelSet& labelset, PropertyTypeID ptID) const {
    CommitStatistics& statistics = _graphView.statistics();

    return statistics.estimateDistinctNodeValues(_graphView.dataparts(),
                                                 _graphView.staleNodeProperties(),
                                                 _graphView.staleEdgeProperties(),
                                                 labelset.handle(),
                                                 ptID);
}

size_t CardinalityEstimation::estimateNodesWithProperty(const LabelSet& labelset, PropertyTypeID ptID) const {
    CommitStatistics& statistics = _graphView.statistics();

    return statistics.countNodeProperties(_graphView.dataparts(),
                                          _graphView.staleNodeProperties(),
                                          _graphView.staleEdgeProperties(),
                                          labelset.handle(),
                                          ptID);
}

size_t CardinalityEstimation::estimateNodesWithPropertyValue(const LabelSet& labelset, PropertyTypeID ptID, uint64_t valueHash) const {
    CommitStatistics& statistics = _graphView.statistics();

    return statistics.estimateNodesWithValue(_graphView.dataparts(),
                                             _graphView.staleNodeProperties(),
                                             _graphView.staleEdgeProperties(),
                                             labelset.handle(),
                                             ptID,
                                             valueHash);
}
