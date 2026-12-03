#include "CardinalityEstimation.h"

#include <algorithm>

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
    CommitStatistics& statistics = _graphView.statistics();

    return statistics.sumDegreeProducts(_graphView.dataparts(), _graphView.tombstones(), labels.handle(), first, second);
}

size_t CardinalityEstimation::estimateOutEdgeCount(const LabelSet& labelset) const {
    size_t count = 0;
    if (findEdgeOverride(labelset, std::nullopt, LabelSet {}, count)) {
        return count;
    }

    CommitStatistics& statistics = _graphView.statistics();

    return statistics.countOutEdges(_graphView.dataparts(), _graphView.tombstones(), labelset.handle());
}

size_t CardinalityEstimation::estimateInEdgeCount(const LabelSet& labelset) const {
    size_t count = 0;
    if (findEdgeOverride(LabelSet {}, std::nullopt, labelset, count)) {
        return count;
    }

    CommitStatistics& statistics = _graphView.statistics();

    return statistics.countInEdges(_graphView.dataparts(), _graphView.tombstones(), labelset.handle());
}

bool CardinalityEstimation::shouldPreferCartesian(const LabelSet& left, const LabelSet& right, std::optional<size_t> queryLimit) const {
    const size_t leftCount = estimateNodeCount(left);
    const size_t rightCount = estimateNodeCount(right);

    // Small cartesian product is cheap enough without a hash join.
    // Ceiling division avoids overflow: leftCount * rightCount < T iff leftCount < ceil(T / rightCount).
    if (rightCount == 0 || leftCount < (SMALL_CARTESIAN_THRESHOLD + rightCount - 1) / rightCount) {
        return true;
    }

    // With a small LIMIT, cartesian can terminate early while VHJ
    // must process full chunks from both sides
    const bool hasSmallLimit = queryLimit.has_value() && *queryLimit <= MAX_LIMIT_FOR_VHJ_HEURISTIC;
    if (hasSmallLimit) {
        const size_t largerSide = std::max(leftCount, rightCount);
        if (largerSide > *queryLimit * VHJ_LIMIT_RATIO) {
            return true;
        }
    }

    return false;
}
