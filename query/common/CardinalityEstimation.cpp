#include "CardinalityEstimation.h"

#include "reader/GraphReader.h"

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

size_t CardinalityEstimation::estimateNodeCount(const LabelSet& labelset) const {
    size_t count = 0;
    if (findNodeOverride(labelset, count)) {
        return count;
    }

    GraphReader reader(_graphView);
    if (labelset.empty()) {
        return reader.getNodeCount();
    }
    return reader.getNodeCountMatchingLabelset(labelset.handle());
}

size_t CardinalityEstimation::estimateEdgeCount() const {
    size_t count = 0;
    if (findEdgeOverride(LabelSet {}, std::nullopt, LabelSet {}, count)) {
        return count;
    }

    GraphReader reader(_graphView);

    return reader.getEdgeCount();
}

size_t CardinalityEstimation::estimateEdgeCount(const LabelSet& source, const LabelSet& target) const {
    size_t count = 0;
    if (findEdgeOverride(source, std::nullopt, target, count)) {
        return count;
    }

    GraphReader reader(_graphView);

    return reader.getEdgeCount(source.handle(), target.handle());
}

size_t CardinalityEstimation::estimateEdgeCount(const LabelSet& source, EdgeTypeID edgeType, const LabelSet& target) const {
    size_t count = 0;
    if (findEdgeOverride(source, edgeType, target, count)) {
        return count;
    }

    GraphReader reader(_graphView);

    return reader.getEdgeCount(source.handle(), edgeType, target.handle());
}

size_t CardinalityEstimation::estimateDegreeProducts(const LabelSet& labels,
                                                     const DegreeSelection& first,
                                                     const DegreeSelection& second) const {
    GraphReader reader(_graphView);

    return reader.sumDegreeProducts(labels.handle(), first, second);
}

size_t CardinalityEstimation::estimateOutEdgeCount(const LabelSet& labelset) const {
    size_t count = 0;
    if (_overrides && _overrides->findOutIndexedEdgeCount(labelset, count)) {
        return count;
    }

    GraphReader reader(_graphView);

    return reader.getOutEdgeCountMatchingLabelset(labelset.handle());
}

size_t CardinalityEstimation::estimateInEdgeCount(const LabelSet& labelset) const {
    size_t count = 0;
    if (_overrides && _overrides->findInIndexedEdgeCount(labelset, count)) {
        return count;
    }

    GraphReader reader(_graphView);

    return reader.getInEdgeCountMatchingLabelset(labelset.handle());
}

bool CardinalityEstimation::isOverridden(const LabelSet& labels) const {
    return _overrides && _overrides->namesLabelSet(labels);
}
