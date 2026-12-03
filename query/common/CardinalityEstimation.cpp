#include "CardinalityEstimation.h"

#include "reader/GraphReader.h"

using namespace db;

CardinalityEstimation::CardinalityEstimation(GraphView graphView)
    : _graphView(graphView)
{
}

size_t CardinalityEstimation::estimateNodeCount(const LabelSet& labelset) const {
    GraphReader reader(_graphView);
    if (labelset.empty()) {
        return reader.getNodeCount();
    }
    return reader.getNodeCountMatchingLabelset(labelset.handle());
}

size_t CardinalityEstimation::estimateEdgeCount() const {
    GraphReader reader(_graphView);

    return reader.getEdgeCount();
}

size_t CardinalityEstimation::estimateEdgeCount(const LabelSet& source, const LabelSet& target) const {
    GraphReader reader(_graphView);

    return reader.getEdgeCount(source.handle(), target.handle());
}

size_t CardinalityEstimation::estimateEdgeCount(const LabelSet& source, EdgeTypeID edgeType, const LabelSet& target) const {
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
    GraphReader reader(_graphView);

    return reader.getOutEdgeCountMatchingLabelset(labelset.handle());
}

size_t CardinalityEstimation::estimateInEdgeCount(const LabelSet& labelset) const {
    GraphReader reader(_graphView);

    return reader.getInEdgeCountMatchingLabelset(labelset.handle());
}
